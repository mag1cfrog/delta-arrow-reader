//! Bind Spark functions that must evaluate computed arguments from left
//! to right. Keep their operands visible until DataFusion assigns slots.

mod physical;
#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{
    Transformed, TreeNode,
    TreeNodeRecursion::{Continue, Jump, Stop},
};
use datafusion::common::{Column, DFSchemaRef, Result, internal_err, plan_err};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Expr, LogicalPlan, Projection, expr_rewriter::NamePreserver};
use datafusion::logical_expr::{ScalarUDF, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use sail_logical_plan::{
    repartition::RequiredDistributionNode,
    sort::{RequiredSortNode, SortWithinPartitionsNode},
};
use sail_plan::expression_errors::SparkSqlExpressionSemantics;
use sail_plan::function::SparkConcat;
use sail_plan::physical_plan::SparkQueryPlanner;

use self::physical::BindOrderedCalls;
pub(super) use self::physical::validate_physical_plan;

// Logical preparation, physical binding and validation must agree on which
// calls can skip operands. Opt in by resolved type, so a native or user UDF
// with the same name keeps its own evaluation rules. A new kernel must accept
// NULLs at the skipped row positions and support left-to-right evaluation.
fn short_circuits_on_any_null(udf: &ScalarUDF) -> bool {
    udf.inner().is::<SparkConcat>()
}

#[derive(Debug)]
pub(super) struct SparkExpressionPlanner;

#[async_trait]
impl QueryPlanner for SparkExpressionPlanner {
    async fn create_physical_plan(
        &self,
        plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if session
            .config_options()
            .extensions
            .get::<SparkSqlExpressionSemantics>()
            .is_none()
        {
            return SparkQueryPlanner.create_physical_plan(plan, session).await;
        }
        let Some(input) = plan_for_binding(plan)? else {
            return SparkQueryPlanner.create_physical_plan(plan, session).await;
        };

        // The host can replace its rules after configure_spark_sql. Prepend
        // ours to its current list without modifying the shared session.
        let Some(state) = session.as_any().downcast_ref::<SessionState>() else {
            return internal_err!("Spark expression planning requires a DataFusion SessionState");
        };
        let mut builder = SessionStateBuilder::new_from_existing(state.clone())
            .with_session_id(state.session_id().to_owned());
        builder
            .physical_optimizers()
            .get_or_insert_with(Default::default)
            .rules
            .insert(0, Arc::new(BindOrderedCalls));
        let state = builder.build();

        SparkQueryPlanner.create_physical_plan(&input, &state).await
    }
}

// Return None for an ordinary query. Borrow the plan when only the physical
// rule is needed. Clone it only to prepare scan filters or operator inputs.
fn plan_for_binding(plan: &LogicalPlan) -> Result<Option<Cow<'_, LogicalPlan>>> {
    let mut bind = false;
    let mut prepare = false;
    plan.apply_with_subqueries(|node| {
        let found = node.apply_expressions(|expr| {
            Ok(if contains_ordered_call(expr)? {
                Stop
            } else {
                Continue
            })
        })?;
        if found != Stop {
            return Ok(Continue);
        }
        bind = true;
        if needs_projection(node) || matches!(node, LogicalPlan::TableScan(_)) {
            prepare = true;
        } else if !matches!(
            node,
            LogicalPlan::Projection(_)
                | LogicalPlan::Filter(_)
                | LogicalPlan::Join(_)
                | LogicalPlan::Aggregate(_)
        ) {
            // A distribution key can disappear during physical planning
            // when the input has a single partition.
            return plan_err!("unsupported ordered Spark call in {}", node.display());
        }
        Ok(Continue)
    })?;
    if !bind {
        return Ok(None);
    }
    if !prepare {
        return Ok(Some(Cow::Borrowed(plan)));
    }
    let prepared = plan
        .clone()
        .transform_down_up_with_subqueries(prepare_scan_filters, project_inputs)?;
    Ok(Some(Cow::Owned(prepared.data)))
}

// PushDownFilter copies inexact predicates into the scan and keeps a filter
// above it. Remove only a duplicate whose full predicate still runs there.
// Walk top down so an unprotected scan is rejected before the provider sees it.
fn prepare_scan_filters(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    if let LogicalPlan::TableScan(scan) = &node {
        for predicate in &scan.filters {
            if contains_ordered_call(predicate)? {
                return plan_err!("unsupported ordered Spark call in {}", node.display());
            }
        }
    }
    let LogicalPlan::Filter(mut filter) = node else {
        return Ok(Transformed::no(node));
    };
    let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    };
    if scan.filters.is_empty() || scan.fetch.is_some() || scan.skip.is_some() {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    }
    let residuals = split_conjunction(&filter.predicate);
    let mut retained = Vec::with_capacity(scan.filters.len());
    for predicate in &scan.filters {
        if contains_ordered_call(predicate)?
            && !predicate.is_volatile()
            && residuals.contains(&predicate)
            && scan.source.supports_filters_pushdown(&[predicate])?
                == [TableProviderFilterPushDown::Inexact]
        {
            continue;
        }
        retained.push(predicate.clone());
    }
    if retained.len() == scan.filters.len() {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    }
    let mut scan = scan.clone();
    scan.filters = retained;
    filter.input = Arc::new(LogicalPlan::TableScan(scan));
    Ok(Transformed::yes(LogicalPlan::Filter(filter)))
}

fn contains_ordered_call(root: &Expr) -> Result<bool> {
    root.exists(|expr| {
        let Expr::ScalarFunction(call) = expr else {
            return Ok(false);
        };
        Ok(short_circuits_on_any_null(&call.func)
            && call
                .args
                .iter()
                .any(|arg| !matches!(arg, Expr::Column(_) | Expr::Literal(..))))
    })
}

fn needs_projection(node: &LogicalPlan) -> bool {
    match node {
        LogicalPlan::Window(_) | LogicalPlan::Sort(_) | LogicalPlan::Repartition(_) => true,
        LogicalPlan::Extension(extension) => {
            let node = extension.node.as_any();
            node.is::<RequiredDistributionNode>()
                || node.is::<RequiredSortNode>()
                || node.is::<SortWithinPartitionsNode>()
        }
        _ => false,
    }
}

// These unary operators use scalar inputs as window arguments or sort and
// partition keys. Put the entire input in a projection so a surrounding
// CASE still controls which rows evaluate the call.
fn project_inputs(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    if !needs_projection(&node) {
        return Ok(Transformed::no(node));
    }
    let children = node.inputs();
    let [input] = children.as_slice() else {
        return internal_err!("Expected one input for ordered input projection");
    };
    let mut projected = ProjectedInputs {
        input: input.schema().clone(),
        output: node.schema().clone(),
        columns: vec![],
        next_id: 0,
    };
    let names = NamePreserver::new(&node);
    let rewritten = node.map_expressions(|root| {
        let saved = names.save(&root);
        let result = root.transform_down(|expr| projected.replace_input(expr))?;
        Ok(result.update_data(|expr| saved.restore(expr)))
    })?;
    if projected.columns.is_empty() {
        return Ok(rewritten);
    }
    let operator = rewritten
        .data
        .map_children(|child| {
            let mut inputs: Vec<_> = projected
                .input
                .columns()
                .into_iter()
                .map(Expr::Column)
                .collect();
            inputs.extend(
                projected
                    .columns
                    .drain(..)
                    .map(|(value, name)| value.alias(name)),
            );
            let projection = Projection::try_new(inputs, Arc::new(child))?;
            Ok(Transformed::yes(LogicalPlan::Projection(projection)))
        })?
        .data
        .recompute_schema()?;

    // Drop the temporary columns and restore the original output metadata.
    let output = Projection::new_from_schema(Arc::new(operator), projected.output);
    Ok(Transformed::yes(LogicalPlan::Projection(output)))
}

struct ProjectedInputs {
    input: DFSchemaRef,
    output: DFSchemaRef,
    columns: Vec<(Expr, String)>,
    next_id: usize,
}

impl ProjectedInputs {
    fn replace_input(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        // Walk through aliases and the window function itself, then stop at
        // each complete scalar input. Never lift a lambda body on its own.
        if matches!(expr, Expr::Alias(_) | Expr::WindowFunction(_)) {
            return Ok(Transformed::no(expr));
        }
        if !contains_ordered_call(&expr)? {
            return Ok(Transformed::new(expr, false, Jump));
        }
        let name = self.project(expr);
        Ok(Transformed::new(
            Expr::Column(Column::new_unqualified(name)),
            true,
            Jump,
        ))
    }

    fn project(&mut self, expr: Expr) -> String {
        // Windows sharing a partition key must use the same projected column.
        if !expr.is_volatile()
            && let Some((_, name)) = self.columns.iter().find(|(value, _)| *value == expr)
        {
            return name.clone();
        }
        loop {
            self.next_id += 1;
            let name = format!("__spark_input_{}", self.next_id);
            if !self
                .input
                .fields()
                .iter()
                .chain(self.output.fields())
                .any(|f| f.name() == &name)
            {
                self.columns.push((expr, name.clone()));
                return name;
            }
        }
    }
}

//! Bind Spark functions that must evaluate computed arguments from left
//! to right. Keep their operands visible until DataFusion assigns slots.

mod physical;
mod prefix;
mod scan;
#[cfg(test)]
mod tests;

use std::any::Any;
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
use datafusion::logical_expr::ScalarUDF;
use datafusion::logical_expr::{Expr, LogicalPlan, Projection, expr_rewriter::NamePreserver};
use datafusion::physical_optimizer::projection_pushdown::ProjectionPushdown;
use datafusion::physical_plan::ExecutionPlan;
use sail_logical_plan::{
    repartition::RequiredDistributionNode,
    sort::{RequiredSortNode, SortWithinPartitionsNode},
};
use sail_plan::expression_errors::SparkSqlExpressionSemantics;
use sail_plan::function::SparkConcat;
use sail_plan::physical_plan::SparkQueryPlanner;

use prefix::SparkOrderedExpr;
use scan::GuardedSource;
pub(super) use scan::protect_scan_filters;

use self::physical::BindOrderedCalls;
pub(super) use self::physical::validate_physical_plan;

// This selects the host rewrite. DataFusion's short_circuits_on_any_null_argument
// selects a separate evaluator for SLICE.
// A call must have only one owner.
// Match the resolved type so a host UDF with the same name keeps its own
// evaluation rules. The kernel runs only on rows with all arguments present.
fn needs_ordered_binding(udf: &ScalarUDF) -> bool {
    udf.inner()
        .downcast_ref::<SparkConcat>()
        .is_some_and(SparkConcat::has_ordered_evaluation)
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
        let rules = &mut builder
            .physical_optimizers()
            .get_or_insert_with(Default::default)
            .rules;
        // ProjectionPushdown can turn concat(s, x) over a CTE into
        // concat(s, 1/z). Bind the new operand before another rule moves it.
        // Walk backwards so inserting a rule never shifts the next match.
        for i in (0..rules.len()).rev() {
            if (rules[i].as_ref() as &dyn Any).is::<ProjectionPushdown>() {
                rules.insert(i + 1, Arc::new(BindOrderedCalls));
            }
        }
        rules.insert(0, Arc::new(BindOrderedCalls));
        let state = builder.build();

        SparkQueryPlanner.create_physical_plan(&input, &state).await
    }
}

// Borrow the optimized plan when only physical binding is needed. Clone it
// only to restore guarded sources or project operator inputs.
fn plan_for_binding(plan: &LogicalPlan) -> Result<Option<Cow<'_, LogicalPlan>>> {
    let mut bind = false;
    let mut prepare = false;
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            prepare |= scan.source.is::<GuardedSource>();
        }
        let found = node.apply_expressions(|expr| {
            let operands = match node {
                LogicalPlan::TableScan(_) => OrderedOperands::ConditionalComputation,
                LogicalPlan::Projection(_) => OrderedOperands::Any,
                _ => OrderedOperands::Computed,
            };
            Ok(if operands.found_in(expr)? {
                Stop
            } else {
                Continue
            })
        })?;
        if found != Stop {
            return Ok(Continue);
        }
        bind = true;
        if needs_projection(node) {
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
    if !bind && !prepare {
        return Ok(None);
    }
    if !prepare {
        return Ok(Some(Cow::Borrowed(plan)));
    }
    let prepared = plan.clone().transform_up_with_subqueries(|mut node| {
        if let LogicalPlan::TableScan(scan) = &mut node
            && let Some(source) = scan.source.downcast_ref::<GuardedSource>()
        {
            scan.source = source.0.clone();
            return Ok(Transformed::yes(node));
        }
        project_inputs(node)
    })?;
    Ok(Some(Cow::Owned(prepared.data)))
}

// Which operands matter depends on what the optimizer can still change.
enum OrderedOperands {
    // Projection pushdown can replace even a bare column with an expression.
    Any,
    // At binding time, columns and literals are already values.
    Computed,
    // A scan must leave computations that depend on an earlier NULL to the host.
    ConditionalComputation,
}

impl OrderedOperands {
    fn found_in(&self, root: &Expr) -> Result<bool> {
        root.exists(|expr| {
            let Expr::ScalarFunction(call) = expr else {
                return Ok(false);
            };
            if !needs_ordered_binding(&call.func) {
                return Ok(false);
            }
            Ok(match self {
                Self::Any => true,
                Self::Computed => call.args.iter().any(is_computed),
                Self::ConditionalComputation => scan::needs_row_selection(&call.args),
            })
        })
    }
}

fn is_computed(arg: &Expr) -> bool {
    !matches!(arg, Expr::Column(_) | Expr::Literal(..))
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
        if !OrderedOperands::Computed.found_in(&expr)? {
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

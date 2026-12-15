//! Bind ordered Spark calls after DataFusion has resolved input columns.

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{
    Transformed, TreeNode,
    TreeNodeRecursion::{Continue, Stop},
};
use datafusion::common::{Result, plan_err};
use datafusion::physical_expr::{
    PhysicalExpr, ScalarFunctionExpr,
    expressions::{Column, Literal},
};
use datafusion::physical_optimizer::{
    PhysicalOptimizerRule, output_requirements::OutputRequirementExec,
};
use datafusion::physical_plan::{
    ExecutionPlan, Partitioning,
    aggregates::{AggregateExec, PhysicalGroupBy},
    filter::{FilterExec, FilterExecBuilder},
    joins::{HashJoinExec, NestedLoopJoinExec, NestedLoopJoinExecBuilder, utils::JoinFilter},
    projection::ProjectionExec,
};
use spark_expressions::ShortCircuitOnNullExpr;

use super::{SparkOrderedExpr, needs_ordered_binding};

type PhysicalInput = Arc<dyn PhysicalExpr>;
type Plan = Arc<dyn ExecutionPlan>;

#[derive(Debug)]
pub(super) struct BindOrderedCalls;

impl PhysicalOptimizerRule for BindOrderedCalls {
    fn name(&self) -> &str {
        "plan_ordered_calls"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        Ok(plan
            .transform_up(|node| {
                if !has_unbound_call(&node)? {
                    return Ok(Transformed::no(node));
                }
                let bound = bind_node(node)?;
                ensure_bound(&bound, "after binding")?;
                Ok(Transformed::yes(bound))
            })?
            .data)
    }
}

// A bare column or literal is already a value, so there is no work to skip.
fn unbound_short_circuit_call(expr: &PhysicalInput) -> Option<&ScalarFunctionExpr> {
    let call = expr.downcast_ref::<ScalarFunctionExpr>()?;
    if !needs_ordered_binding(call.fun()) {
        return None;
    }
    call.args()
        .iter()
        .any(|e| !e.is::<Column>() && !e.is::<Literal>())
        .then_some(call)
}

fn has_unbound_call(node: &Plan) -> Result<bool> {
    let contains =
        |expr: &PhysicalInput| expr.exists(|e| Ok(unbound_short_circuit_call(e).is_some()));
    if node.apply_expressions(&mut |root| Ok(if contains(root)? { Stop } else { Continue }))?
        == Stop
    {
        return Ok(true);
    }
    // OutputRequirementExec exposes no roots. Its requirements can become
    // executable hash and sort keys during distribution enforcement.
    if node.downcast_ref::<OutputRequirementExec>().is_some() {
        for dist in node.input_distribution_requirements().into_per_child() {
            // Only the keys matter. A single partition works for both
            // DataFusion 56 names for a keyed distribution.
            if let Partitioning::Hash(keys, _) = dist.create_partitioning(1) {
                for key in keys {
                    if contains(&key)? {
                        return Ok(true);
                    }
                }
            }
        }
        for order in node.required_input_ordering().into_iter().flatten() {
            for key in order.iter().flat_map(|alt| alt.iter()) {
                if contains(&key.expr)? {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

fn ensure_bound(node: &Plan, phase: &str) -> Result<()> {
    if has_unbound_call(node)? {
        return plan_err!("unbound ordered Spark call in {} {phase}", node.name());
    }
    Ok(())
}

// A host may move expressions after our rule or install its own planner.
pub(crate) fn validate_physical_plan(plan: &Plan) -> Result<()> {
    plan.apply(|node| {
        ensure_bound(node, "after host optimization")?;
        Ok(Continue)
    })?;
    Ok(())
}

fn bind_expression(expr: &PhysicalInput, schema: &Schema) -> Result<PhysicalInput> {
    Ok(expr
        .clone()
        .transform_up(|e| {
            let Some(call) = unbound_short_circuit_call(&e) else {
                return Ok(Transformed::no(e));
            };
            let bound = ShortCircuitOnNullExpr::from_call(call, schema)?;
            Ok(Transformed::yes(
                Arc::new(SparkOrderedExpr(bound)) as PhysicalInput
            ))
        })?
        .data)
}

fn bind_join_filter(filter: &JoinFilter) -> Result<JoinFilter> {
    Ok(JoinFilter::new(
        bind_expression(filter.expression(), filter.schema())?,
        filter.column_indices().to_vec(),
        filter.schema().clone(),
    ))
}

// DataFusion exposes physical expression roots generically, but replacing
// them requires the specific operator's builder.
fn bind_node(node: Plan) -> Result<Plan> {
    if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
        let mut items = projection.expr().to_vec();
        for item in &mut items {
            item.expr = bind_expression(&item.expr, &projection.input().schema())?;
        }
        let rebuilt = ProjectionExec::try_new_with_schema_metadata(
            items,
            projection.input().clone(),
            &projection.schema(),
        )?;
        // Sail may already have marked this projection to deliver successful
        // rows before a later failure. Rebuilding it must preserve that flag.
        return Ok(Arc::new(
            rebuilt.with_row_error_prefix(projection.preserves_row_error_prefix()),
        ));
    }
    if let Some(filter) = node.downcast_ref::<FilterExec>() {
        let predicate = bind_expression(filter.predicate(), &filter.input().schema())?;
        return Ok(Arc::new(
            FilterExecBuilder::from(filter)
                .with_predicate(predicate)
                .build()?,
        ));
    }
    if let Some(join) = node.downcast_ref::<HashJoinExec>()
        && let Some(filter) = join.filter()
    {
        return Ok(Arc::new(
            join.builder()
                .with_filter(Some(bind_join_filter(filter)?))
                .build()?,
        ));
    }
    if let Some(join) = node.downcast_ref::<NestedLoopJoinExec>()
        && let Some(filter) = join.filter()
    {
        return Ok(Arc::new(
            NestedLoopJoinExecBuilder::from(join)
                .with_filter(Some(bind_join_filter(filter)?))
                .build()?,
        ));
    }
    if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
        return bind_aggregate(aggregate);
    }
    plan_err!("unbound ordered Spark call in unsupported {}", node.name())
}

// Aggregate FILTER can suppress failures in argument expressions. Projecting
// those arguments below the aggregate would evaluate them on excluded rows.
fn bind_aggregate(aggregate: &AggregateExec) -> Result<Plan> {
    if aggregate.limit_options().is_some() {
        return plan_err!("unexpected optimized aggregate before binding ordered calls");
    }
    let grouping = aggregate.group_expr();
    let mut keys = grouping.expr().to_vec();
    let mut filters = aggregate.filter_expr().to_vec();
    for expr in keys
        .iter_mut()
        .map(|(expr, _)| expr)
        .chain(filters.iter_mut().flatten())
    {
        *expr = bind_expression(expr, &aggregate.input().schema())?;
    }
    let groups = PhysicalGroupBy::new(
        keys,
        grouping.null_expr().to_vec(),
        grouping.groups().to_vec(),
        grouping.has_grouping_set(),
    );
    let mut aggregates = aggregate.aggr_expr().to_vec();
    for function in &mut aggregates {
        let mut inputs = function.all_expressions();
        for expr in inputs.args.iter_mut().chain(&mut inputs.order_by_exprs) {
            *expr = bind_expression(expr, &aggregate.input_schema())?;
        }
        let Some(updated) = function.with_new_expressions(inputs.args, inputs.order_by_exprs)
        else {
            return plan_err!("cannot bind ordered Spark call in {}", function.name());
        };
        *function = Arc::new(updated);
    }
    Ok(Arc::new(AggregateExec::try_new(
        *aggregate.mode(),
        groups,
        aggregates,
        filters,
        aggregate.input().clone(),
        aggregate.input_schema(),
    )?))
}

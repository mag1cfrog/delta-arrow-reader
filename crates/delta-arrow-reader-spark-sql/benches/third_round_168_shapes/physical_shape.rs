//! Inspect the physical plan handed to each optimizer rule in a trace build.

use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_plan::{ExecutionPlan, filter::FilterExec, projection::ProjectionExec};

fn expression_size(expr: &dyn PhysicalExpr) -> usize {
    1 + expr
        .children()
        .into_iter()
        .map(|child| expression_size(child.as_ref()))
        .sum::<usize>()
}

/// Report all widths and explicitly identify operators whose expressions are opaque.
pub fn record(stage: &str, root: &dyn ExecutionPlan) {
    if !datafusion_optimizer::third_round_shape::active() {
        return;
    }
    let mut stack = vec![root];
    let mut widths = Vec::new();
    let mut opaque = Vec::new();
    let mut roots = 0;
    let mut expressions = 0;
    while let Some(plan) = stack.pop() {
        widths.push(plan.schema().fields().len());
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            for item in projection.expr() {
                roots += 1;
                expressions += expression_size(item.expr.as_ref());
            }
        } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
            roots += 1;
            expressions += expression_size(filter.predicate().as_ref());
        } else {
            opaque.push(plan.name());
        }
        stack.extend(
            plan.children()
                .into_iter()
                .rev()
                .map(|child| child.as_ref()),
        );
    }
    println!("PHYSICAL\t{stage}\t{roots}\t{expressions}\t{widths:?}\t{opaque:?}");
}

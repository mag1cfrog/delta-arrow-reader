//! Structural observations used only by the disposable planning trace build.

use datafusion_common::Result;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::LogicalPlan;
use std::sync::atomic::{AtomicBool, Ordering};

static ENABLED: AtomicBool = AtomicBool::new(false);

/// Enable capture after the driver has set up the fixture for one statement.
pub fn begin() {
    ENABLED.store(true, Ordering::Relaxed);
}

/// Whether the selected statement is being planned.
pub fn active() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// Record input sizes, including subplans and the descendants of each expression.
pub fn record(stage: &str, plan: &LogicalPlan) -> Result<()> {
    if !active() {
        return Ok(());
    }
    let mut widths = Vec::new();
    let mut roots = 0;
    let mut expressions = 0;
    plan.apply_with_subqueries(|node| {
        widths.push(node.schema().fields().len());
        node.apply_expressions(|expr| {
            roots += 1;
            expr.apply(|_| {
                expressions += 1;
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    println!("SHAPE\t{stage}\t{roots}\t{expressions}\t{widths:?}");
    Ok(())
}

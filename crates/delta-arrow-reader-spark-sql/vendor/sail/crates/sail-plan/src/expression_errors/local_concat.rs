//! Spark checks local VALUES before pruning unused columns. Array CONCAT
//! skips later operands after a NULL even during the early check.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::Result;
use datafusion_common::tree_node::{Transformed, TreeNode};
use spark_expressions::ShortCircuitOnNullExpr;

use crate::function::SparkConcat;

// These checks run before the host planner. Use its evaluator only for
// arrays here. Spark's local string CONCAT can still raise on a later input.
pub(super) fn bind(
    physical: Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>> {
    let bound = physical.transform_up(|expr| {
        if let Some(call) = expr.downcast_ref::<ScalarFunctionExpr>()
            && call.fun().inner().is::<SparkConcat>()
            && matches!(call.return_type(), DataType::List(_))
        {
            let ordered = ShortCircuitOnNullExpr::from_call(call, schema)?;
            return Ok(Transformed::yes(Arc::new(ordered) as Arc<dyn PhysicalExpr>));
        }
        Ok(Transformed::no(expr))
    })?;
    Ok(bound.data)
}

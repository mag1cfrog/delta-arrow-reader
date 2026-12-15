//! Spark checks local VALUES before pruning unused columns. Array CONCAT
//! skips later operands after a NULL even here. Both the early check and
//! subsequent constant folding must respect that choice.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result};
use datafusion_expr::{Expr, ExprSchemable, ScalarUDF};
use spark_expressions::ShortCircuitOnNullExpr;

use crate::function::SparkConcat;
use crate::function::scalar::ArrayElementAt;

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

// Once the local check succeeds, keep a skipped index from failing in
// isolation when a column prevents the whole CONCAT from folding.
pub(super) fn defer_lookups(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    expr.transform_up(|mut expr| {
        let mut changed = false;
        if let Expr::ScalarFunction(call) = &mut expr
            && call.func.inner().is::<SparkConcat>()
            && let [first, later @ ..] = call.args.as_mut_slice()
            && matches!(first.get_type(schema)?, DataType::List(_))
        {
            for operand in later {
                let prepared = std::mem::take(operand).transform_up(defer_lookup)?;
                changed |= prepared.transformed;
                *operand = prepared.data;
            }
        }
        Ok(Transformed::new_transformed(expr, changed))
    })
}

fn defer_lookup(mut expr: Expr) -> Result<Transformed<Expr>> {
    if let Expr::ScalarFunction(call) = &mut expr
        && let Some(lookup) = call.func.inner().downcast_ref::<ArrayElementAt>()
        && lookup.foldable
    {
        let mut deferred = lookup.clone();
        deferred.foldable = false;
        call.func = Arc::new(ScalarUDF::from(deferred));
        return Ok(Transformed::yes(expr));
    }
    Ok(Transformed::no(expr))
}

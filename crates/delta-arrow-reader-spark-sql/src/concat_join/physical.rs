//! Replace markers after DataFusion has resolved column positions.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanArray, new_null_array};
use datafusion::arrow::compute::and;
use datafusion::arrow::datatypes::{FieldRef, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;

use super::ConcatJoinKeyMarker;

#[derive(Debug)]
pub(super) struct ReplaceConcatJoinKeyMarkers;

impl PhysicalOptimizerRule for ReplaceConcatJoinKeyMarkers {
    fn name(&self) -> &str {
        "replace_concat_join_key_markers"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(plan.transform_up(rewrite_projection)?.data)
    }
}

fn rewrite_projection(plan: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
        return Ok(Transformed::no(plan));
    };
    let input_schema = projection.input().schema();
    let mut rewritten = None;
    for (index, item) in projection.expr().iter().enumerate() {
        // Replace inner calls first so an outer CONCAT keeps their new children.
        let result =
            Arc::clone(&item.expr).transform_up(|expr| replace_marker(expr, &input_schema))?;
        if result.transformed {
            let expressions = rewritten.get_or_insert_with(|| projection.expr().to_vec());
            expressions[index].expr = result.data;
        }
    }
    let Some(expressions) = rewritten else {
        return Ok(Transformed::no(plan));
    };
    let projection = ProjectionExec::try_new_with_schema_metadata(
        expressions,
        Arc::clone(projection.input()),
        &projection.schema(),
    )?;
    Ok(Transformed::yes(Arc::new(projection)))
}

fn replace_marker(
    expr: Arc<dyn PhysicalExpr>,
    input_schema: &Schema,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    let Some(call) = expr.downcast_ref::<ScalarFunctionExpr>() else {
        return Ok(Transformed::no(expr));
    };
    let Some(marker) = call.fun().inner().downcast_ref::<ConcatJoinKeyMarker>() else {
        return Ok(Transformed::no(expr));
    };
    Ok(Transformed::yes(Arc::new(ShortCircuitConcatExpr {
        concat_udf: Arc::clone(&marker.original_udf),
        inputs: call.args().to_vec(),
        output: call.return_field(input_schema)?,
        options: Arc::new(call.config_options().clone()),
    })))
}

/// Evaluate operands from left to right. The original CONCAT UDF assembles
/// the result after we have decided which rows need each operand.
#[derive(Debug)]
pub(super) struct ShortCircuitConcatExpr {
    concat_udf: Arc<ScalarUDF>,
    inputs: Vec<Arc<dyn PhysicalExpr>>,
    output: FieldRef,
    options: Arc<ConfigOptions>,
}

impl PartialEq for ShortCircuitConcatExpr {
    fn eq(&self, other: &Self) -> bool {
        self.concat_udf == other.concat_udf
            && self.inputs == other.inputs
            && self.output == other.output
    }
}

impl Eq for ShortCircuitConcatExpr {}

impl Hash for ShortCircuitConcatExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.concat_udf.hash(state);
        self.inputs.hash(state);
        self.output.hash(state);
    }
}

impl fmt::Display for ShortCircuitConcatExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ShortCircuitConcatExpr(")?;
        for (index, input) in self.inputs.iter().enumerate() {
            if index > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{input}")?;
        }
        write!(f, ")")
    }
}

impl PhysicalExpr for ShortCircuitConcatExpr {
    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }

    fn return_field(&self, _: &Schema) -> Result<FieldRef> {
        Ok(self.output.clone())
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.inputs.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        inputs: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self {
            inputs,
            concat_udf: self.concat_udf.clone(),
            output: self.output.clone(),
            options: self.options.clone(),
        }))
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let rows = batch.num_rows();
        // None means all rows still need the next operand. Allocate a mask
        // only after the first NULL, then intersect it with each new validity.
        let mut active_rows: Option<BooleanArray> = None;
        let mut args = Vec::with_capacity(self.inputs.len());
        let mut arg_fields = Vec::with_capacity(self.inputs.len());
        for input in &self.inputs {
            if rows == 0 || active_rows.as_ref().is_some_and(|mask| !mask.has_true()) {
                return Ok(ColumnarValue::Array(new_null_array(
                    self.output.data_type(),
                    rows,
                )));
            }
            // evaluate_selection restores the original row positions. Save
            // the result so a volatile operand is never evaluated twice.
            let value = match &active_rows {
                None => input.evaluate(batch)?,
                Some(mask) => input.evaluate_selection(batch, mask)?,
            }
            .into_array(rows)?;
            if let Some(nulls) = value.logical_nulls().filter(|n| n.null_count() > 0) {
                let valid = BooleanArray::new(nulls.inner().clone(), None);
                active_rows = Some(match active_rows {
                    None => valid,
                    Some(mask) => and(&mask, &valid)?,
                });
            }
            args.push(ColumnarValue::Array(value));
            arg_fields.push(input.return_field(batch.schema_ref())?);
        }
        self.concat_udf.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows: rows,
            return_field: self.output.clone(),
            config_options: self.options.clone(),
        })
    }
}

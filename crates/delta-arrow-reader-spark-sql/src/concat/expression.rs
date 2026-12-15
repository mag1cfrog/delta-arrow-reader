//! Runtime row selection for one physical Spark CONCAT call.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanArray, new_null_array};
use datafusion::arrow::compute::and;
use datafusion::arrow::datatypes::{FieldRef, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};

/// Evaluate operands from left to right. The original CONCAT UDF assembles
/// the result after we have decided which rows need each operand.
#[derive(Debug)]
pub(super) struct ShortCircuitConcatExpr {
    concat_udf: Arc<ScalarUDF>,
    inputs: Vec<Arc<dyn PhysicalExpr>>,
    output: FieldRef,
    options: Arc<ConfigOptions>,
}

impl ShortCircuitConcatExpr {
    pub(super) fn from_call(call: &ScalarFunctionExpr, schema: &Schema) -> Result<Self> {
        Ok(Self {
            concat_udf: Arc::new(call.fun().clone()),
            inputs: call.args().to_vec(),
            output: call.return_field(schema)?,
            options: Arc::new(call.config_options().clone()),
        })
    }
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

//! Left-to-right evaluation for scalar calls that return NULL on any NULL operand.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanArray, new_null_array};
use datafusion::arrow::compute::and;
use datafusion::arrow::datatypes::{FieldRef, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, Volatility};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};

/// Evaluate operands from left to right. The original UDF assembles
/// the result after we have decided which rows need each operand.
#[derive(Debug)]
pub struct ShortCircuitOnNullExpr {
    udf: Arc<ScalarUDF>,
    inputs: Vec<Arc<dyn PhysicalExpr>>,
    output: FieldRef,
    options: Arc<ConfigOptions>,
}

impl ShortCircuitOnNullExpr {
    /// Bind a call whose kernel returns NULL on any NULL input. Each input
    /// becomes a full-length array with NULLs where evaluation was skipped.
    /// The caller must check that the kernel accepts this representation.
    pub fn from_call(call: &ScalarFunctionExpr, schema: &Schema) -> Result<Self> {
        Ok(Self {
            udf: Arc::new(call.fun().clone()),
            inputs: call.args().to_vec(),
            output: call.return_field(schema)?,
            options: Arc::new(call.config_options().clone()),
        })
    }
}

impl PartialEq for ShortCircuitOnNullExpr {
    fn eq(&self, other: &Self) -> bool {
        self.udf == other.udf && self.inputs == other.inputs && self.output == other.output
    }
}

impl Eq for ShortCircuitOnNullExpr {}

impl Hash for ShortCircuitOnNullExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.udf.hash(state);
        self.inputs.hash(state);
        self.output.hash(state);
    }
}

impl fmt::Display for ShortCircuitOnNullExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ShortCircuitOnNullExpr[{}](", self.udf.name())?;
        for (index, input) in self.inputs.iter().enumerate() {
            if index > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{input}")?;
        }
        write!(f, ")")
    }
}

impl PhysicalExpr for ShortCircuitOnNullExpr {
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
            udf: self.udf.clone(),
            output: self.output.clone(),
            options: self.options.clone(),
        }))
    }

    fn is_volatile_node(&self) -> bool {
        self.udf.signature().volatility == Volatility::Volatile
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
        self.udf.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows: rows,
            return_field: self.output.clone(),
            config_options: self.options.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int32Array, StringArray};
    use datafusion::arrow::compute::kernels::numeric::mul;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::logical_expr::create_udf;
    use datafusion::physical_expr::expressions::{CastExpr, Column};

    #[test]
    fn a_different_kernel_receives_only_the_required_casts() -> Result<()> {
        let batch = RecordBatch::try_from_iter([
            (
                "factor",
                Arc::new(Int32Array::from(vec![None, Some(3)])) as ArrayRef,
            ),
            (
                "value",
                Arc::new(StringArray::from(vec!["bad", "7"])) as ArrayRef,
            ),
        ])?;
        let product = create_udf(
            "product",
            vec![DataType::Int32, DataType::Int32],
            DataType::Int32,
            Volatility::Immutable,
            Arc::new(|args| {
                let values = ColumnarValue::values_to_arrays(args)?;
                Ok(ColumnarValue::Array(mul(&values[0], &values[1])?))
            }),
        );
        let inputs: Vec<Arc<dyn PhysicalExpr>> = vec![
            Arc::new(Column::new("factor", 0)),
            Arc::new(CastExpr::new(
                Arc::new(Column::new("value", 1)),
                DataType::Int32,
                None,
            )),
        ];
        let call = ScalarFunctionExpr::try_new(
            Arc::new(product),
            inputs,
            batch.schema_ref(),
            Default::default(),
        )?;
        // Ordinary eager evaluation tries to parse "bad" on the first row.
        assert!(call.evaluate(&batch).is_err());
        let bound = ShortCircuitOnNullExpr::from_call(&call, batch.schema_ref())?;
        let result = bound.evaluate(&batch)?.into_array(batch.num_rows())?;
        let expected = Int32Array::from(vec![None, Some(21)]);
        assert_eq!(result.as_ref(), &expected as &dyn Array);
        Ok(())
    }
}

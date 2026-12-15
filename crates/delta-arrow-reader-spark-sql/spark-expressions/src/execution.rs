//! Left-to-right evaluation for scalar calls that return NULL on any NULL operand.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, new_null_array};
use datafusion::arrow::compute::{filter_record_batch, kernels::nullif::nullif, not};
use datafusion::arrow::datatypes::{FieldRef, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::{Result, ScalarValue, exec_err, internal_datafusion_err};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, Volatility};
use datafusion::physical_expr::{
    PhysicalExpr, ScalarFunctionExpr,
    expressions::{Column, Literal},
};
use datafusion::physical_expr_common::utils::scatter;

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

// The selection only shrinks. Rows that have already produced a NULL stay
// NULL when we scatter a computed value or mask a column. The selected
// batch can therefore be reused until the number of active rows changes.
#[derive(Default)]
struct Selection {
    mask: Option<BooleanArray>,
    compact: Option<RecordBatch>,
}

impl Selection {
    fn update(&mut self, values: &ArrayRef) {
        let mask = values
            .logical_nulls()
            .filter(|nulls| nulls.null_count() > 0)
            .map(|nulls| BooleanArray::new(nulls.inner().clone(), None));
        if let Some(batch) = &self.compact
            && mask.as_ref().map(BooleanArray::true_count) != Some(batch.num_rows())
        {
            self.compact = None;
        }
        self.mask = mask;
    }

    fn evaluate(
        &mut self,
        input: &dyn PhysicalExpr,
        batch: &RecordBatch,
        evaluate: &mut impl FnMut(&dyn PhysicalExpr, &RecordBatch) -> Result<(ColumnarValue, usize)>,
    ) -> Result<ArrayRef> {
        let Some(mask) = &self.mask else {
            let (value, rows) = evaluate(input, batch)?;
            if rows > batch.num_rows() {
                return Err(internal_datafusion_err!(
                    "Operand prefix exceeds the input batch"
                ));
            }
            return expand(value, rows);
        };
        if let Some(literal) = input.downcast_ref::<Literal>() {
            let selected = expand(
                ColumnarValue::Scalar(literal.value().clone()),
                mask.true_count(),
            )?;
            return scatter(mask, selected.as_ref());
        }
        if let Some(column) = input.downcast_ref::<Column>() {
            let values = column
                .evaluate(batch)?
                .into_array_of_size(batch.num_rows())?;
            return Ok(nullif(values.as_ref(), &not(mask)?)?);
        }
        let compact = match &self.compact {
            Some(selected) => selected,
            None => self.compact.insert(filter_record_batch(batch, mask)?),
        };
        let (value, rows) = evaluate(input, compact)?;
        if rows == compact.num_rows() {
            return scatter(mask, expand(value, rows)?.as_ref());
        }
        // The first failed row in the compact batch is the next set bit
        // after all successful rows. Include skipped rows before that bit.
        let end =
            mask.values().set_indices().nth(rows).ok_or_else(|| {
                internal_datafusion_err!("Operand prefix exceeds the selected rows")
            })?;
        scatter(&mask.slice(0, end), expand(value, rows)?.as_ref())
    }
}

// Expand scalars only on live rows. In particular, skipped boolean literals
// must become NULL rather than false.
fn expand(value: ColumnarValue, rows: usize) -> Result<ArrayRef> {
    // Arrow's new_repeated panics when the last 32-bit offset overflows.
    let width = match &value {
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(s))) => s.len(),
        ColumnarValue::Scalar(ScalarValue::Binary(Some(b))) => b.len(),
        _ => 0,
    };
    if width.saturating_mul(rows) > i32::MAX as usize {
        return exec_err!(
            "Repeating a {} operand for {rows} rows exceeds the 32-bit offset limit",
            value.data_type()
        );
    }
    value.into_array_of_size(rows)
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
        Ok(Arc::new(self.with_inputs(inputs)))
    }

    fn is_volatile_node(&self) -> bool {
        self.udf.signature().volatility == Volatility::Volatile
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        self.evaluate_prefix_with(batch, |expr, input| {
            Ok((expr.evaluate(input)?, input.num_rows()))
        })
        .map(ColumnarValue::Array)
    }
}

impl ShortCircuitOnNullExpr {
    /// Rebuild the bound call after an optimizer has rewritten its children.
    pub fn with_inputs(&self, inputs: Vec<Arc<dyn PhysicalExpr>>) -> Self {
        Self {
            inputs,
            udf: self.udf.clone(),
            output: self.output.clone(),
            options: self.options.clone(),
        }
    }

    /// Evaluate each operand once. The callback supplies its value and the
    /// number of successful rows in the supplied batch. A shorter prefix
    /// excludes the failing row. The caller keeps its error and can locate
    /// that row in the original batch by the length of the returned array.
    pub fn evaluate_prefix_with(
        &self,
        batch: &RecordBatch,
        mut evaluate: impl FnMut(&dyn PhysicalExpr, &RecordBatch) -> Result<(ColumnarValue, usize)>,
    ) -> Result<ArrayRef> {
        let mut selection = Selection::default();
        let mut rows = batch.num_rows();
        let mut args: Vec<ColumnarValue> = Vec::with_capacity(self.inputs.len());
        let mut arg_fields = Vec::with_capacity(self.inputs.len());
        for input in &self.inputs {
            if rows == 0 || selection.mask.as_ref().is_some_and(|mask| !mask.has_true()) {
                return Ok(new_null_array(self.output.data_type(), rows));
            }
            let prefix;
            let batch = if rows == batch.num_rows() {
                batch
            } else {
                prefix = batch.slice(0, rows);
                &prefix
            };
            let value = selection.evaluate(input.as_ref(), batch, &mut evaluate)?;
            if value.len() < rows {
                // A later operand may fail on an earlier row. Only that
                // shorter prefix can be passed to the kernel.
                rows = value.len();
                if rows == 0 {
                    return Ok(new_null_array(self.output.data_type(), 0));
                }
                for arg in &mut args {
                    if let ColumnarValue::Array(array) = arg {
                        *array = array.slice(0, rows);
                    }
                }
            }
            selection.update(&value);
            args.push(ColumnarValue::Array(value));
            arg_fields.push(input.return_field(batch.schema_ref())?);
        }
        self.udf
            .invoke_with_args(ScalarFunctionArgs {
                args,
                arg_fields,
                number_rows: rows,
                return_field: self.output.clone(),
                config_options: self.options.clone(),
            })?
            .into_array_of_size(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::compute::kernels::numeric::mul;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::internal_err;
    use datafusion::logical_expr::create_udf;
    use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};

    #[test]
    fn masked_literals_have_nulls_at_skipped_positions() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "s",
            Arc::new(Int32Array::from(vec![0, 1])) as ArrayRef,
        )])?;
        let mask = BooleanArray::from(vec![false, true]);
        for scalar in [
            ScalarValue::from("suffix"),
            ScalarValue::from(true),
            ScalarValue::from(false),
            ScalarValue::Boolean(None),
        ] {
            let input = Literal::new(scalar.clone());
            let mut selection = Selection {
                mask: Some(mask.clone()),
                compact: None,
            };
            let output = selection.evaluate(&input, &batch, &mut |_, _| {
                internal_err!("a literal should not filter the batch")
            })?;
            assert!(output.is_null(0), "{scalar:?}");
            assert_eq!(ScalarValue::try_from_array(&output, 1)?, scalar);
        }
        Ok(())
    }

    #[test]
    fn masked_inputs_reuse_only_the_current_selection() -> Result<()> {
        let batch = RecordBatch::try_from_iter([
            (
                "n",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
            ),
            (
                "s",
                Arc::new(StringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
            ),
        ])?;
        let mut selection = Selection::default();
        selection
            .update(&(Arc::new(Int32Array::from(vec![None, Some(1), None, Some(2)])) as ArrayRef));
        let column = Column::new("n", 0);
        let masked = selection.evaluate(&column, &batch, &mut |_, _| {
            internal_err!("unexpected callback")
        })?;
        assert_eq!(
            masked.as_ref(),
            &Int32Array::from(vec![None, Some(2), None, Some(4)]) as &dyn Array
        );
        assert!(selection.compact.is_none());
        let computed = CastExpr::new(Arc::new(column), DataType::Int64, None);
        let mut calls = 0;
        let mut previous = None;
        let mut evaluate = |expr: &dyn PhysicalExpr, input: &RecordBatch| {
            calls += 1;
            if let Some(previous) = &previous {
                assert!(Arc::ptr_eq(previous, input.column(1)));
            }
            previous = Some(input.column(1).clone());
            Ok((expr.evaluate(input)?, input.num_rows()))
        };
        for _ in 0..2 {
            let values = selection.evaluate(&computed, &batch, &mut evaluate)?;
            selection.update(&values);
        }
        assert_eq!(calls, 2);
        // A failure on compact row 1 corresponds to input row 3. Earlier
        // skipped positions remain NULL in the successful prefix.
        let values = selection.evaluate(&computed, &batch, &mut |_, _| {
            Ok((ColumnarValue::Scalar(ScalarValue::Int64(Some(2))), 1))
        })?;
        assert_eq!(
            values.as_ref(),
            &datafusion::arrow::array::Int64Array::from(vec![None, Some(2), None]) as &dyn Array
        );
        selection.update(&values);
        assert!(selection.compact.is_none());
        Ok(())
    }

    #[test]
    fn oversized_live_literal_returns_an_error() -> Result<()> {
        let literal = ScalarValue::Utf8(Some("x".repeat(262_144)));
        let result = expand(ColumnarValue::Scalar(literal), 8192);
        assert!(result.is_err_and(|err| err.to_string().contains("32-bit offset")));
        Ok(())
    }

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

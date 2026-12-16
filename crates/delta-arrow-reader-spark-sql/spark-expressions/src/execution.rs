//! Left-to-right evaluation for scalar calls that return NULL on any NULL operand.

use std::borrow::Cow;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, new_null_array};
use datafusion::arrow::compute::{
    FilterBuilder, filter_record_batch, kernels::nullif::nullif, not,
};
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
    /// Bind a row-wise function that returns NULL on any NULL input.
    /// The caller must ensure that later operands can be skipped and that
    /// the function can run on just the rows with all arguments present.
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
    fn is_empty(&self) -> bool {
        self.mask.as_ref().is_some_and(|mask| !mask.has_true())
    }

    fn exclude_nulls(&mut self, values: &ArrayRef) {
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
        let (value, successful_selected_rows) = evaluate(input, compact)?;
        restore_original_row_positions(mask, value, successful_selected_rows)
    }
}

// Fill skipped rows with NULL. If evaluation fails, stop just before the
// failed row so the result length gives its index in the original batch.
//
// Suppose the mask selects rows [0, 2, 3, 4]. If rows 0 and 2 produce
// ["1", "2"] and row 3 fails, we return ["1", NULL, "2"]. Restoring
// the skipped row 1 makes the length 3, the index of the failed row.
fn restore_original_row_positions(
    mask: &BooleanArray,
    value: ColumnarValue,
    successful_selected_rows: usize,
) -> Result<ArrayRef> {
    if successful_selected_rows == mask.true_count() {
        return scatter(mask, expand(value, successful_selected_rows)?.as_ref());
    }
    let failed_row_index = mask
        .values()
        .set_indices()
        .nth(successful_selected_rows)
        .ok_or_else(|| internal_datafusion_err!("Operand prefix exceeds the selected rows"))?;
    scatter(
        &mask.slice(0, failed_row_index),
        expand(value, successful_selected_rows)?.as_ref(),
    )
}

// Later arguments can fail earlier. Keep previously evaluated arguments
// aligned with the shortened input without evaluating them again.
fn retain_successful_prefix(
    prefix: &mut Cow<'_, RecordBatch>,
    previous_args: &mut [ArrayRef],
    prefix_len: usize,
) {
    *prefix = Cow::Owned(prefix.slice(0, prefix_len));
    for arg in previous_args {
        *arg = arg.slice(0, prefix_len);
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

    /// Evaluate arguments from left to right. The callback returns values
    /// and the number of successful rows in the batch it received. For a
    /// partial selection, columns and literals bypass the callback.
    ///
    /// An `Err` stops evaluation immediately. To deliver rows before a known
    /// failure, the callback saves the error and returns just those rows.
    /// Each new failure occurs on an earlier row and replaces the saved error.
    /// When a failure was saved, the result length gives its original row index.
    pub fn evaluate_prefix_with(
        &self,
        batch: &RecordBatch,
        mut evaluate: impl FnMut(&dyn PhysicalExpr, &RecordBatch) -> Result<(ColumnarValue, usize)>,
    ) -> Result<ArrayRef> {
        if batch.num_rows() == 0 {
            return Ok(new_null_array(self.output.data_type(), 0));
        }
        let mut prefix = Cow::Borrowed(batch);
        let mut selection = Selection::default();
        let mut args = Vec::with_capacity(self.inputs.len());
        let mut arg_fields = Vec::with_capacity(self.inputs.len());

        for input in &self.inputs {
            let value = selection.evaluate(input.as_ref(), &prefix, &mut evaluate)?;
            if value.len() < prefix.num_rows() {
                retain_successful_prefix(&mut prefix, &mut args, value.len());
            }
            selection.exclude_nulls(&value);
            if value.is_empty() || selection.is_empty() {
                return Ok(new_null_array(self.output.data_type(), prefix.num_rows()));
            }
            args.push(value);
            arg_fields.push(input.return_field(batch.schema_ref())?);
        }
        self.invoke_selected(args, arg_fields, prefix.num_rows(), selection.mask.as_ref())
    }

    // Even the last argument can discard rows. Filter once before the kernel
    // materializes earlier inputs such as repeated UTF-8 views.
    fn invoke_selected(
        &self,
        args: Vec<ArrayRef>,
        arg_fields: Vec<FieldRef>,
        prefix_len: usize,
        mask: Option<&BooleanArray>,
    ) -> Result<ArrayRef> {
        let (args, number_rows) = if let Some(mask) = mask {
            let filter = FilterBuilder::new(mask).optimize().build();
            let selected = args
                .iter()
                .map(|arg| filter.filter(arg.as_ref()).map(ColumnarValue::Array))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            (selected, mask.true_count())
        } else {
            (
                args.into_iter().map(ColumnarValue::Array).collect(),
                prefix_len,
            )
        };
        let result = self.udf.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows,
            return_field: self.output.clone(),
            config_options: self.options.clone(),
        })?;
        let values = expand(result, number_rows)?;
        match mask {
            Some(mask) => scatter(mask, values.as_ref()),
            None => Ok(values),
        }
    }
}

#[cfg(test)]
mod tests;

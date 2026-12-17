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

/// Evaluates each argument for the rows that still need it.
///
/// If an argument returns NULL for a row, later arguments skip that row.
/// The evaluator reuses the filtered batch until the selected rows change.
struct ArgumentEvaluator<F> {
    /// Runs an argument on the supplied rows and returns its values and
    /// the number of rows that succeeded before the first error.
    evaluate_argument: F,
    /// A true bit selects the corresponding input row. `None` selects all rows.
    selected_row_mask: Option<BooleanArray>,
    /// The filtered batch, built only when a computed argument needs it.
    selected_batch: Option<RecordBatch>,
}

impl<F> ArgumentEvaluator<F>
where
    F: FnMut(&dyn PhysicalExpr, &RecordBatch) -> Result<(ColumnarValue, usize)>,
{
    /// Start with all rows selected and use the same callback for this batch.
    fn new(evaluate_argument: F) -> Self {
        Self {
            evaluate_argument,
            selected_row_mask: None,
            selected_batch: None,
        }
    }

    /// Returns true when the mask rules out every row.
    fn is_empty(&self) -> bool {
        self.selected_row_mask
            .as_ref()
            .is_some_and(|selected_row_mask| !selected_row_mask.has_true())
    }

    /// Skip rows where this argument returned NULL. Previously skipped
    /// rows are already NULL in `values`, so they stay excluded.
    fn exclude_null_rows(&mut self, values: &ArrayRef) {
        let selected_row_mask = values
            .logical_nulls()
            .filter(|nulls| nulls.null_count() > 0)
            .map(|nulls| BooleanArray::new(nulls.inner().clone(), None));
        if let Some(batch) = &self.selected_batch
            && selected_row_mask.as_ref().map(BooleanArray::true_count) != Some(batch.num_rows())
        {
            self.selected_batch = None;
        }
        self.selected_row_mask = selected_row_mask;
    }

    /// Evaluate one argument and return its values in input row order.
    /// Skipped rows get NULL. If the callback reports a failure at a
    /// known row, the array ends just before that row.
    fn evaluate(&mut self, argument: &dyn PhysicalExpr, batch: &RecordBatch) -> Result<ArrayRef> {
        let Some(selected_row_mask) = &self.selected_row_mask else {
            let (argument_values, rows) = (self.evaluate_argument)(argument, batch)?;
            if rows > batch.num_rows() {
                return Err(internal_datafusion_err!(
                    "Operand prefix exceeds the input batch"
                ));
            }
            return expand(argument_values, rows);
        };
        if let Some(literal) = argument.downcast_ref::<Literal>() {
            let selected = expand(
                ColumnarValue::Scalar(literal.value().clone()),
                selected_row_mask.true_count(),
            )?;
            return scatter(selected_row_mask, selected.as_ref());
        }
        if let Some(column) = argument.downcast_ref::<Column>() {
            let values = column
                .evaluate(batch)?
                .into_array_of_size(batch.num_rows())?;
            return Ok(nullif(values.as_ref(), &not(selected_row_mask)?)?);
        }
        let selected_batch = match &self.selected_batch {
            Some(selected) => selected,
            None => self
                .selected_batch
                .insert(filter_record_batch(batch, selected_row_mask)?),
        };
        let (selected_row_values, successful_selected_row_count) =
            (self.evaluate_argument)(argument, selected_batch)?;
        restore_original_row_positions(
            selected_row_mask,
            selected_row_values,
            successful_selected_row_count,
        )
    }
}

/// Put each value back in its original row and fill skipped rows with NULL.
/// If every selected row succeeded, the result has the full input length.
///
/// On error, stop just before the failed row. For example, if the mask
/// selects `[0, 2, 3, 4]` and two rows succeed, the next selected row is 3.
/// Restoring row 1 turns `["1", "2"]` into `["1", NULL, "2"]`. The length
/// is now 3, the index of the failed row in the original batch.
fn restore_original_row_positions(
    selected_row_mask: &BooleanArray,
    selected_row_values: ColumnarValue,
    successful_selected_row_count: usize,
) -> Result<ArrayRef> {
    if successful_selected_row_count == selected_row_mask.true_count() {
        return scatter(
            selected_row_mask,
            expand(selected_row_values, successful_selected_row_count)?.as_ref(),
        );
    }
    let failed_row_index = selected_row_mask
        .values()
        .set_indices()
        .nth(successful_selected_row_count)
        .ok_or_else(|| internal_datafusion_err!("Operand prefix exceeds the selected rows"))?;
    scatter(
        &selected_row_mask.slice(0, failed_row_index),
        expand(selected_row_values, successful_selected_row_count)?.as_ref(),
    )
}

/// Trim the input batch and all previous arguments to the rows before
/// the error. If one argument fails at row 4 and the next fails at row 2,
/// keep rows 0 and 1 without evaluating them again.
fn retain_successful_prefix_rows(
    prefix_rows: &mut Cow<'_, RecordBatch>,
    previous_args: &mut [ArrayRef],
    prefix_row_count: usize,
) {
    *prefix_rows = Cow::Owned(prefix_rows.slice(0, prefix_row_count));
    for arg in previous_args {
        *arg = arg.slice(0, prefix_row_count);
    }
}

/// Repeat a scalar once per requested row, or check that an existing array
/// already has that length. For example, `expand` turns `90` into `[90, 90]`
/// for two rows. The caller fills skipped positions with NULL afterward,
/// even when the scalar is `false`.
///
/// Returns an error if repeating a string or binary value would overflow
/// Arrow's 32-bit offsets.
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

/// Evaluate operands from left to right. The original UDF assembles
/// the result after we have decided which rows need each operand.
#[derive(Debug)]
pub struct ShortCircuitOnNullExpr {
    /// The function to call on rows where every argument has a value.
    udf: Arc<ScalarUDF>,
    /// Argument expressions in the order Spark evaluates them.
    arguments: Vec<Arc<dyn PhysicalExpr>>,
    /// The result type and nullability, even when every row is skipped.
    output: FieldRef,
    /// DataFusion settings from the original function call.
    options: Arc<ConfigOptions>,
}

impl ShortCircuitOnNullExpr {
    /// Bind a row-wise function that returns NULL on any NULL input.
    /// The caller must ensure that later operands can be skipped and that
    /// the function can run on just the rows with all arguments present.
    pub fn from_call(call: &ScalarFunctionExpr, schema: &Schema) -> Result<Self> {
        Ok(Self {
            udf: Arc::new(call.fun().clone()),
            arguments: call.args().to_vec(),
            output: call.return_field(schema)?,
            options: Arc::new(call.config_options().clone()),
        })
    }

    /// Rebuild the bound call after an optimizer has rewritten its children.
    pub fn with_arguments(&self, arguments: Vec<Arc<dyn PhysicalExpr>>) -> Self {
        Self {
            arguments,
            udf: self.udf.clone(),
            output: self.output.clone(),
            options: self.options.clone(),
        }
    }

    /// Evaluate arguments from left to right, keeping the rows before the
    /// earliest failing input row. If one argument fails at row 4, the next
    /// can still fail at row 2. In that case, only rows 0 and 1 remain.
    ///
    /// `evaluate_argument` returns the values and the number of successful
    /// rows in the batch it received. For a partial selection, columns and
    /// literals bypass the callback.
    ///
    /// Returning `Err` stops evaluation immediately. To keep earlier rows,
    /// the callback saves the error and returns just those rows. If a later
    /// argument fails on an earlier row, the callback replaces the saved
    /// error. The result length gives that error's original row index.
    pub fn evaluate_left_to_right_up_to_first_error(
        &self,
        batch: &RecordBatch,
        evaluate_argument: impl FnMut(&dyn PhysicalExpr, &RecordBatch) -> Result<(ColumnarValue, usize)>,
    ) -> Result<ArrayRef> {
        if batch.num_rows() == 0 {
            return Ok(new_null_array(self.output.data_type(), 0));
        }
        let mut prefix_rows = Cow::Borrowed(batch);
        let mut evaluator = ArgumentEvaluator::new(evaluate_argument);
        let mut args = Vec::with_capacity(self.arguments.len());
        let mut arg_fields = Vec::with_capacity(self.arguments.len());

        for argument in &self.arguments {
            let argument_values = evaluator.evaluate(argument.as_ref(), &prefix_rows)?;
            if argument_values.len() < prefix_rows.num_rows() {
                retain_successful_prefix_rows(&mut prefix_rows, &mut args, argument_values.len());
            }
            evaluator.exclude_null_rows(&argument_values);
            if argument_values.is_empty() || evaluator.is_empty() {
                return Ok(new_null_array(
                    self.output.data_type(),
                    prefix_rows.num_rows(),
                ));
            }
            args.push(argument_values);
            arg_fields.push(argument.return_field(batch.schema_ref())?);
        }
        self.invoke_selected(
            args,
            arg_fields,
            prefix_rows.num_rows(),
            evaluator.selected_row_mask.as_ref(),
        )
    }

    /// Call the function only on rows where every argument has a value,
    /// then put the results back in input order. Even the last argument
    /// can rule out rows, so filter before the function copies large strings.
    fn invoke_selected(
        &self,
        args: Vec<ArrayRef>,
        arg_fields: Vec<FieldRef>,
        prefix_row_count: usize,
        selected_row_mask: Option<&BooleanArray>,
    ) -> Result<ArrayRef> {
        let (args, number_rows) = if let Some(selected_row_mask) = selected_row_mask {
            let filter = FilterBuilder::new(selected_row_mask).optimize().build();
            let selected = args
                .iter()
                .map(|arg| filter.filter(arg.as_ref()).map(ColumnarValue::Array))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            (selected, selected_row_mask.true_count())
        } else {
            (
                args.into_iter().map(ColumnarValue::Array).collect(),
                prefix_row_count,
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
        match selected_row_mask {
            Some(selected_row_mask) => scatter(selected_row_mask, values.as_ref()),
            None => Ok(values),
        }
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
        self.arguments.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        arguments: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(self.with_arguments(arguments)))
    }

    fn is_volatile_node(&self) -> bool {
        self.udf.signature().volatility == Volatility::Volatile
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        self.evaluate_left_to_right_up_to_first_error(batch, |expr, input| {
            Ok((expr.evaluate(input)?, input.num_rows()))
        })
        .map(ColumnarValue::Array)
    }
}

impl PartialEq for ShortCircuitOnNullExpr {
    fn eq(&self, other: &Self) -> bool {
        self.udf == other.udf && self.arguments == other.arguments && self.output == other.output
    }
}

impl Eq for ShortCircuitOnNullExpr {}

impl Hash for ShortCircuitOnNullExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.udf.hash(state);
        self.arguments.hash(state);
        self.output.hash(state);
    }
}

impl fmt::Display for ShortCircuitOnNullExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ShortCircuitOnNullExpr[{}](", self.udf.name())?;
        for (index, argument) in self.arguments.iter().enumerate() {
            if index > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{argument}")?;
        }
        write!(f, ")")
    }
}

#[cfg(test)]
mod tests;

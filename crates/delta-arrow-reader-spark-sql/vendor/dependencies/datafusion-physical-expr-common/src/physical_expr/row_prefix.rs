// Modified for the DAR Spark SQL runtime. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md.
// Spark SQL adaptation for DAR. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md.

use std::sync::Arc;

use arrow::array::{Array, BooleanArray, new_null_array};
use arrow::compute::filter_record_batch;
use arrow::record_batch::RecordBatch;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_err, internal_datafusion_err, internal_err,
};
use datafusion_expr_common::columnar_value::ColumnarValue;

use super::PhysicalExpr;
use crate::utils::scatter;

/// A failure at a zero-based row of the caller's input batch.
#[derive(Debug)]
pub struct RowEvaluationFailure {
    /// Input row where evaluation stopped, excluding any Arrow storage offset.
    pub row_index: usize,
    /// The original owned error, including its context and source chain.
    pub error: DataFusionError,
}

/// Successful rows preceding a localized failure, or the complete input domain.
///
/// With a failure at row r, arrays contain exactly [0, r), including NULLs.
/// Scalars describe that same domain without broadcasting. Row 0 failures must
/// have an empty typed array prefix. An outer Err represents an opaque failure
/// whose row and preceding values are unavailable; it must never be replayed.
#[derive(Debug)]
pub struct EvaluatedRowPrefix {
    /// Evaluated values, excluding the failing row and every later row.
    pub values: ColumnarValue,
    /// The first localized failure, if evaluation stopped before the end.
    pub failure: Option<RowEvaluationFailure>,
}

impl EvaluatedRowPrefix {
    /// Wrap a successful evaluation covering the complete supplied domain.
    pub fn complete(values: ColumnarValue) -> Self {
        Self {
            values,
            failure: None,
        }
    }

    /// Return the ordinary value or move out the original deferred error.
    pub fn into_result(self) -> Result<ColumnarValue> {
        match self.failure {
            Some(failure) => Err(failure.error),
            None => Ok(self.values),
        }
    }

    /// Check row bounds and prefix shape against the supplied input domain.
    pub fn validate(&self, input_rows: usize) -> Result<()> {
        let rows = match &self.failure {
            Some(failure) => {
                if failure.row_index >= input_rows {
                    return internal_err!(
                        "Row evaluation failure index {} is outside {input_rows} input rows",
                        failure.row_index
                    );
                }
                if failure.row_index == 0
                    && matches!(&self.values, ColumnarValue::Scalar(_))
                {
                    return internal_err!(
                        "A row-0 failure requires an empty typed array prefix"
                    );
                }
                failure.row_index
            }
            None => input_rows,
        };
        if let ColumnarValue::Array(array) = &self.values
            && array.len() != rows
        {
            return internal_err!(
                "Row evaluation prefix has {} rows, expected {rows}",
                array.len()
            );
        }
        Ok(())
    }
}

/// Evaluate only the selected rows, mapping a failure back to the input batch.
/// Expressions opt in by delegating their prefix evaluation to this function.
pub fn evaluate_selected_rows_until_error(
    expr: &dyn PhysicalExpr,
    batch: &RecordBatch,
    selection: &BooleanArray,
) -> Result<EvaluatedRowPrefix> {
    let rows = batch.num_rows();
    if rows != selection.len() {
        return exec_err!(
            "Selection array length does not match batch row count: {} != {rows}",
            selection.len()
        );
    }
    if !selection.has_true() {
        // Even an empty batch can trigger a fallible scalar callback.
        let data_type = expr.data_type(batch.schema_ref().as_ref())?;
        return Ok(EvaluatedRowPrefix::complete(ColumnarValue::Array(
            new_null_array(&data_type, rows),
        )));
    }
    if selection.null_count() == 0 && !selection.has_false() {
        let output = expr.evaluate_rows_until_error(batch)?;
        output.validate(rows)?;
        return Ok(output);
    }

    let filtered = filter_record_batch(batch, selection)?;
    let mut output = expr.evaluate_rows_until_error(&filtered)?;
    output.validate(filtered.num_rows())?;
    let prefix_len = if let Some(failure) = &mut output.failure {
        failure.row_index = selection
            .iter()
            .enumerate()
            .filter_map(|(row, selected)| (selected == Some(true)).then_some(row))
            .nth(failure.row_index)
            .ok_or_else(|| {
                internal_datafusion_err!(
                    "Row evaluation failure is outside selected rows"
                )
            })?;
        failure.row_index
    } else {
        rows
    };
    // Use the same scalar conventions as PhysicalExpr::evaluate_selection.
    let mask = selection.slice(0, prefix_len);
    output.values = match output.values {
        ColumnarValue::Array(array) => {
            ColumnarValue::Array(scatter(&mask, array.as_ref())?)
        }
        ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => {
            ColumnarValue::Array(Arc::new(mask))
        }
        ColumnarValue::Scalar(ScalarValue::Boolean(None)) => {
            ColumnarValue::Array(Arc::new(BooleanArray::new_null(prefix_len)))
        }
        other => other,
    };
    output.validate(rows)?;
    Ok(output)
}

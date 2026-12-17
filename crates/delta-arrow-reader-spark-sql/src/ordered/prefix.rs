//! Adapt the staging row-error API to the stock DataFusion expression.

use std::{fmt, sync::Arc};

use datafusion::arrow::array::{Array, BooleanArray};
use datafusion::arrow::datatypes::{FieldRef, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_common::physical_expr::{
    EvaluatedRowPrefix, RowEvaluationFailure, evaluate_selected_rows_until_error,
};
use spark_expressions::ShortCircuitOnNullExpr;

/// A bound call that can supply earlier rows to a consumer such as SLICE
/// before propagating a later operand failure.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkOrderedExpr(pub(super) ShortCircuitOnNullExpr);

impl fmt::Display for SparkOrderedExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl PhysicalExpr for SparkOrderedExpr {
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        self.0.evaluate(batch)
    }

    fn evaluate_rows_until_error(&self, batch: &RecordBatch) -> Result<EvaluatedRowPrefix> {
        let mut pending = None;
        let values = self
            .0
            .evaluate_left_to_right_up_to_first_error(batch, |expr, input| {
                let prefix = expr.evaluate_rows_until_error(input)?;
                prefix.validate(input.num_rows())?;
                let rows = match prefix.failure {
                    Some(failure) => {
                        // Subsequent operands only see successful rows, so
                        // any new failure necessarily precedes this one.
                        pending = Some(failure.error);
                        failure.row_index
                    }
                    None => input.num_rows(),
                };
                Ok((prefix.values, rows))
            })?;
        let failure = pending.map(|error| RowEvaluationFailure {
            row_index: values.len(),
            error,
        });
        Ok(EvaluatedRowPrefix {
            values: ColumnarValue::Array(values),
            failure,
        })
    }

    fn evaluate_selected_rows_until_error(
        &self,
        batch: &RecordBatch,
        selection: &BooleanArray,
    ) -> Result<EvaluatedRowPrefix> {
        evaluate_selected_rows_until_error(self, batch, selection)
    }

    fn return_field(&self, schema: &Schema) -> Result<FieldRef> {
        self.0.return_field(schema)
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.0.children()
    }

    fn with_new_children(
        self: Arc<Self>,
        arguments: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self(self.0.with_arguments(arguments))))
    }

    fn is_volatile_node(&self) -> bool {
        self.0.is_volatile_node()
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt_sql(f)
    }
}

//! Public-API experiments for the Spark SQL design records.
//! Run in the isolated workspace described in docs/decisions/README.md.

#![cfg(test)]

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, Int32Array, StringArray};
use arrow::compute::CastOptions;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion_common::{DataFusionError, Result, ScalarValue};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, WindowFrameBound};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{CastExpr, Column};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_spark::function::string::quote::SparkQuote;
use futures::executor::block_on;
use futures::{StreamExt, stream};
use std::task::Poll;

#[test]
fn quote_keeps_backslashes_and_escapes_apostrophes() -> Result<()> {
    let input = StringArray::from(vec![Some(r"a\b"), Some("a'b"), None, Some("")]);
    let rows = input.len();
    let result = SparkQuote::new().invoke_with_args(ScalarFunctionArgs {
        args: vec![ColumnarValue::Array(Arc::new(input))],
        arg_fields: vec![Arc::new(Field::new("s", DataType::Utf8, true))],
        number_rows: rows,
        return_field: Arc::new(Field::new("q", DataType::Utf8, true)),
        config_options: Default::default(),
    })?;
    let expected = StringArray::from(vec![Some(r"'a\b'"), Some(r"'a\'b'"), None, Some("''")]);
    assert_eq!(result.into_array(rows)?.to_data(), expected.to_data());
    Ok(())
}

#[test]
fn typed_null_cannot_round_trip_as_a_native_range_offset() {
    let end = WindowFrameBound::Following(ScalarValue::Int32(None));
    assert!(end.is_unbounded());
}

fn strict_cast() -> CastExpr {
    CastExpr::new(
        Arc::new(Column::new("s", 0)),
        DataType::Int32,
        Some(CastOptions {
            safe: false,
            ..Default::default()
        }),
    )
}

fn input() -> Result<RecordBatch> {
    let strings = StringArray::from(vec!["7", "skip", "11", "bad", "9"]);
    Ok(RecordBatch::try_from_iter([(
        "s",
        Arc::new(strings) as ArrayRef,
    )])?)
}

#[test]
fn native_selection_skips_bad_input_but_returns_no_prefix_on_failure() -> Result<()> {
    let batch = input()?;
    let selected = BooleanArray::from(vec![true, false, true, false, true]);
    let values = strict_cast().evaluate_selection(&batch, &selected)?;
    let expected = Int32Array::from(vec![Some(7), None, Some(11), None, Some(9)]);
    assert_eq!(values.into_array(5)?.to_data(), expected.to_data());
    let failing = BooleanArray::from(vec![true, false, true, true, true]);
    assert!(strict_cast().evaluate_selection(&batch, &failing).is_err());
    Ok(())
}

#[test]
fn an_owned_producer_can_return_a_prefix_without_replaying_a_child() -> Result<()> {
    // A one-batch experiment. Evaluate selected rows once in input order.
    // This is deliberately slow. Production code needs a vectorized path.
    let batch = input()?;
    let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, true)]));
    for cancel in [false, true] {
        let mut calls = Vec::new();
        let visited = &mut calls;
        let cast = strict_cast();
        let output_schema = schema.clone();
        let mut input = Some(&batch);
        let mut pending = None;
        let events = stream::poll_fn(move |_| {
            if let Some(error) = pending.take() {
                return Poll::Ready(Some(Err(error)));
            }
            let Some(batch) = input.take() else {
                return Poll::Ready(None);
            };
            let mut output = vec![None; batch.num_rows()];
            for row in [0, 2, 3, 4] {
                visited.push(row);
                match cast.evaluate(&batch.slice(row, 1)) {
                    Ok(value) => {
                        let array = value.into_array(1)?;
                        let number = datafusion_common::cast::as_int32_array(&array)?;
                        if number.is_valid(0) {
                            output[row] = Some(number.value(0));
                        }
                    }
                    Err(error) => {
                        if row == 0 {
                            return Poll::Ready(Some(Err(error)));
                        }
                        // The original input index, not the compacted index.
                        output.truncate(row);
                        pending = Some(error);
                        break;
                    }
                }
            }
            let prefix = RecordBatch::try_new(
                output_schema.clone(),
                vec![Arc::new(Int32Array::from(output))],
            )?;
            Poll::Ready(Some(Ok(prefix)))
        });
        let mut stream = RecordBatchStreamAdapter::new(schema.clone(), events);
        block_on(async {
            let prefix = stream
                .next()
                .await
                .ok_or_else(|| DataFusionError::Execution("missing prefix".into()))??;
            let expected = Int32Array::from(vec![Some(7), None, Some(11)]);
            assert_eq!(prefix.column(0).to_data(), expected.to_data());
            if !cancel {
                assert!(matches!(stream.next().await, Some(Err(_))));
                assert!(stream.next().await.is_none());
            }
            Ok::<_, DataFusionError>(())
        })?;
        drop(stream);
        assert_eq!(calls, [0, 2, 3]);
    }
    Ok(())
}

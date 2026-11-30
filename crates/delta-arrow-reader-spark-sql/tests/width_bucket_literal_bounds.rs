//! Compare WIDTH_BUCKET on scalar bounds and the original four-array kernel.
use std::sync::Arc;

use arrow::array::{Array, Float64Array};
use arrow::datatypes::{DataType, Field};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_spark::function::math::width_bucket::SparkWidthBucket;

fn invoke(args: Vec<ColumnarValue>, rows: usize) -> Result<ColumnarValue> {
    SparkWidthBucket::new().invoke_with_args(ScalarFunctionArgs {
        arg_fields: args
            .iter()
            .map(|arg| Arc::new(Field::new("arg", arg.data_type(), true)))
            .collect(),
        args,
        number_rows: rows,
        return_field: Arc::new(Field::new("value", DataType::Int64, true)),
        config_options: Arc::new(Default::default()),
    })
}

#[test]
fn float_literal_bounds_match_broadcast_bounds() -> Result<()> {
    let values = Float64Array::from(vec![
        None,
        Some(f64::NEG_INFINITY),
        Some(-f64::MAX),
        Some(-1.0),
        Some(-0.0),
        Some(f64::from_bits(1)),
        Some(0.1_f64.next_down()),
        Some(0.1),
        Some(0.5),
        Some(1.0_f64.next_down()),
        Some(1.0),
        Some(1.0_f64.next_up()),
        Some(f64::MAX),
        Some(f64::INFINITY),
        Some(f64::NAN),
    ]);
    for rows in [0, 1, values.len()] {
        for (low, high) in [
            (Some(0.0), Some(1.0)),
            (Some(1.0), Some(0.0)),
            (Some(-1.0), Some(1.0)),
            (Some(-0.0), Some(0.0)),
            (Some(0.0), Some(f64::from_bits(3))),
            (Some(-f64::MAX), Some(f64::MAX)),
            (Some(f64::NEG_INFINITY), Some(0.0)),
            (Some(f64::NAN), Some(1.0)),
            (None, Some(0.0)),
            (Some(0.0), None),
        ] {
            for count in [
                None,
                Some(-1),
                Some(0),
                Some(1),
                Some(3),
                Some(10),
                Some((1_i64 << 52) - 1),
                Some(1_i64 << 52),
                Some(1_i64 << 53),
            ] {
                let args = vec![
                    ColumnarValue::Array(Arc::new(values.slice(0, rows))),
                    ColumnarValue::Scalar(ScalarValue::Float64(low)),
                    ColumnarValue::Scalar(ScalarValue::Float64(high)),
                    ColumnarValue::Scalar(ScalarValue::Int64(count)),
                ];
                let arrays = ColumnarValue::values_to_arrays(&args)?
                    .into_iter()
                    .map(ColumnarValue::Array)
                    .collect();
                let expected = invoke(arrays, rows)?.into_array(rows)?;
                let actual = invoke(args, rows)?.into_array(rows)?;
                assert_eq!(actual.to_data(), expected.to_data());
            }
        }
    }
    Ok(())
}

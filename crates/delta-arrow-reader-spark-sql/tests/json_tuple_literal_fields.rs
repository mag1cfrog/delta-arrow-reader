//! Compare literal JSON field names with the original array-argument kernel.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use arrow::array::{Array, StringArray};
use arrow::datatypes::{DataType, Field};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_spark::function::json::json_tuple::JsonTuple;

fn invoke(args: Vec<ColumnarValue>, rows: usize) -> Result<ColumnarValue> {
    let fields = (0..args.len() - 1)
        .map(|i| Field::new(format!("c{i}"), DataType::Utf8, true))
        .collect::<Vec<_>>();
    JsonTuple::new().invoke_with_args(ScalarFunctionArgs {
        arg_fields: args
            .iter()
            .map(|arg| Arc::new(Field::new("arg", arg.data_type(), true)))
            .collect(),
        args,
        number_rows: rows,
        return_field: Arc::new(Field::new("value", DataType::Struct(fields.into()), true)),
        config_options: Arc::new(Default::default()),
    })
}

#[test]
fn literal_fields_match_broadcast_arrays() -> Result<()> {
    let json = StringArray::from(vec![
        Some(r#"{"x":"first","y":[1]}"#),
        None,
        Some("malformed"),
        Some("[]"),
        Some("{}"),
        Some(r#"{"x":null,"y":false}"#),
        Some(r#"{"x":{"a":2},"y":3}"#),
    ]);
    for rows in [0, 1, json.len()] {
        for names in [
            vec![Some("x")],
            vec![Some("y"), Some("x"), Some("y")],
            vec![Some("absent"), Some("")],
            vec![None, Some("x")],
        ] {
            let mut args = vec![ColumnarValue::Array(Arc::new(json.slice(0, rows)))];
            args.extend(
                names
                    .into_iter()
                    .map(|v| ColumnarValue::Scalar(ScalarValue::Utf8(v.map(str::to_owned)))),
            );
            let broadcast = ColumnarValue::values_to_arrays(&args)?
                .into_iter()
                .map(ColumnarValue::Array)
                .collect();
            let expected = invoke(broadcast, rows)?.into_array(rows)?;
            let actual = invoke(args, rows)?.into_array(rows)?;
            assert_eq!(actual.to_data(), expected.to_data());
        }
    }
    Ok(())
}

#[test]
fn oversized_field_preserves_the_original_offset_failure() {
    let rows = 8192;
    let args = vec![
        ColumnarValue::Array(Arc::new(StringArray::from(vec!["{}"; rows]))),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("x".repeat(262_144)))),
    ];
    let original = catch_unwind(AssertUnwindSafe(|| ColumnarValue::values_to_arrays(&args))).err();
    let actual = catch_unwind(AssertUnwindSafe(|| invoke(args, rows))).err();
    for panic in [&original, &actual] {
        let message = panic.as_ref().and_then(|p| {
            p.downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| p.downcast_ref::<&str>().copied())
        });
        assert_eq!(message, Some("offset overflow"));
    }
}

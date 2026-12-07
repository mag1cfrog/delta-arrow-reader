// Added for Spark's VARIANT numeric encoding in the Sail 0.7.1 extraction.
use std::sync::LazyLock;

use arrow_schema::ArrowError;
use parquet_variant::{
    ObjectFieldBuilder, Variant, VariantBuilderExt, VariantDecimal4, VariantDecimal8,
    VariantDecimal16,
};
use regex::Regex;
use serde_json::Value;

pub(super) fn append(
    value: &Value,
    source: &str,
    builder: &mut impl VariantBuilderExt,
) -> Result<(), ArrowError> {
    // The JSON parser has validated the input and preserves object insertion order.
    // Consume complete quoted strings so digits in field names and values are skipped.
    static TOKENS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#""(?:\\.|[^"\\])*"|-?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?"#)
            .expect("valid JSON string and number pattern")
    });
    let mut numbers = TOKENS
        .find_iter(source)
        .map(|m| m.as_str())
        .filter(|s| !s.starts_with('"'));
    append_value(value, builder, &mut numbers)
}

fn append_value<'a>(
    value: &Value,
    builder: &mut impl VariantBuilderExt,
    numbers: &mut impl Iterator<Item = &'a str>,
) -> Result<(), ArrowError> {
    match value {
        Value::Number(_) => {
            let text = numbers.next().ok_or_else(|| {
                ArrowError::InvalidArgumentError("missing VARIANT number".to_owned())
            })?;
            if text == "-0" {
                builder.append_value(0i8);
            } else if let Some(decimal) = spark_decimal(text) {
                builder.append_value(decimal);
            } else {
                parquet_variant_json::append_json(value, builder)?;
            }
        }
        Value::Array(values) => {
            let mut list = builder.try_new_list()?;
            for item in values {
                append_value(item, &mut list, numbers)?;
            }
            list.finish();
        }
        Value::Object(values) => {
            let mut object = builder.try_new_object()?;
            for (name, item) in values {
                append_value(
                    item,
                    &mut ObjectFieldBuilder::new(name, &mut object),
                    numbers,
                )?;
            }
            object.finish();
        }
        _ => parquet_variant_json::append_json(value, builder)?,
    }
    Ok(())
}

fn spark_decimal(text: &str) -> Option<Variant<'static, 'static>> {
    if text.contains(['e', 'E']) || !text.contains('.') && text.parse::<i64>().is_ok() {
        return None;
    }
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    // Spark tests the original scale and precision before dropping fractional zeros.
    if whole.trim_start_matches('0').len() + fraction.len() > 38 {
        return None;
    }
    let mut scale = fraction.len() as u8;
    let mut integer = text.replace('.', "").parse::<i128>().ok()?;
    while scale > 0 && integer % 10 == 0 {
        integer /= 10;
        scale -= 1;
    }
    if let Ok(n) = i32::try_from(integer)
        && let Ok(v) = VariantDecimal4::try_new(n, scale)
    {
        return Some(v.into());
    }
    if let Ok(n) = i64::try_from(integer)
        && let Ok(v) = VariantDecimal8::try_new(n, scale)
    {
        return Some(v.into());
    }
    VariantDecimal16::try_new(integer, scale)
        .ok()
        .map(Into::into)
}

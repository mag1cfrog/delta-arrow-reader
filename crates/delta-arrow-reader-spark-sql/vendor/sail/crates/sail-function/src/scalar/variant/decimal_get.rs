// Added for Spark decimal VARIANT extraction in the Sail 0.7.1 extraction.
use arrow::array::{ArrayRef, BooleanArray};
use arrow_schema::DataType;
use datafusion_common::{Result, ScalarValue, exec_err};
use parquet_variant::{Variant, VariantPath};
use parquet_variant_compute::VariantArray;

/// Kept separate from ordinary extraction because parquet-variant's numeric
/// reader does not coerce all three stored decimal widths to numeric targets.
pub(super) fn numeric_decimals(
    source: &ArrayRef,
    path: &VariantPath<'_>,
    target: &DataType,
    safe: bool,
) -> Result<Option<(BooleanArray, ArrayRef)>> {
    if !(target.is_integer()
        || target.is_floating()
        || matches!(target, DataType::Boolean | DataType::Decimal128(..)))
    {
        return Ok(None);
    }
    let input = VariantArray::try_new(source.as_ref())?;
    let parts = |v: Variant<'_, '_>| match v.get_path(path)? {
        Variant::Decimal4(n) => Some((i128::from(n.integer()), n.scale())),
        Variant::Decimal8(n) => Some((i128::from(n.integer()), n.scale())),
        Variant::Decimal16(n) => Some((n.integer(), n.scale())),
        _ => None,
    };
    if !input.iter().flatten().any(|v| parts(v).is_some()) {
        return Ok(None);
    }
    let null = ScalarValue::try_from(target)?;
    let mut mask = Vec::with_capacity(source.len());
    let mut values = Vec::with_capacity(source.len());
    for row in input.iter() {
        let Some((integer, scale)) = row.and_then(parts) else {
            mask.push(false);
            values.push(null.clone());
            continue;
        };
        mask.push(true);
        let value = ScalarValue::Decimal128(Some(integer), 38, scale as i8);
        let converted = match target {
            DataType::Boolean => Ok(ScalarValue::Boolean(Some(integer != 0))),
            // Spark truncates a decimal toward zero before checking the integer range.
            t if t.is_integer() => {
                ScalarValue::Decimal128(Some(integer / 10i128.pow(u32::from(scale))), 38, 0)
                    .cast_to(t)
            }
            _ => value.cast_to(target),
        };
        match converted {
            Ok(v) if !v.is_null() => values.push(v),
            _ if safe => values.push(null.clone()),
            _ => {
                return exec_err!("[INVALID_VARIANT_CAST] cannot cast VARIANT decimal to {target}");
            }
        }
    }
    let values = ScalarValue::iter_to_array(values)?;
    Ok(Some((BooleanArray::from(mask), values)))
}

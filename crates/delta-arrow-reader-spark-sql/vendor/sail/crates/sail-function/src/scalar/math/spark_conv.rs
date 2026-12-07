// Modified from Sail v0.7.1 for Spark radix conversion. See the Spark SQL crate's UPSTREAM.md.
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, LargeStringArray, StringArray, StringViewArray, as_primitive_array,
};
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion_common::cast::{as_generic_string_array, as_string_view_array};
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

use crate::error::{
    invalid_arg_count_exec_err, unsupported_data_type_exec_err, unsupported_data_types_exec_err,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkConv {
    signature: Signature,
    ansi: bool,
}

impl Default for SparkConv {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkConv {
    pub fn new() -> Self {
        Self::with_ansi_mode(false)
    }

    pub fn with_ansi_mode(ansi: bool) -> Self {
        Self {
            ansi,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkConv {
    fn name(&self) -> &str {
        "spark_conv"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types.first() {
            Some(DataType::Utf8) => Ok(DataType::Utf8),
            Some(DataType::Utf8View) => Ok(DataType::Utf8View),
            Some(DataType::LargeUtf8) => Ok(DataType::LargeUtf8),
            _ => Ok(DataType::Utf8),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;

        let [num, from_base, to_base] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err("spark_conv", (3, 3), args.len()));
        };

        if let (
            ColumnarValue::Scalar(ScalarValue::Int32(Some(from))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(to))),
        ) = (from_base, to_base)
            && (2..=36).contains(from)
            && (-36..=-2).contains(to)
        {
            return signed_destination(num, *from as u32, to.unsigned_abs(), self.ansi);
        }

        if matches!(num, ColumnarValue::Array(_)) {
            return invoke_vectorized(num, from_base, to_base);
        }

        let num_str = match num {
            ColumnarValue::Scalar(scalar) => scalar.to_string(),
            _ => {
                return Err(unsupported_data_type_exec_err(
                    "spark_conv",
                    "Scalar String or Int",
                    &num.data_type(),
                ));
            }
        };

        match (from_base, to_base) {
            (
                ColumnarValue::Scalar(ScalarValue::Int32(Some(from))),
                ColumnarValue::Scalar(ScalarValue::Int32(Some(to))),
            ) => {
                if *from < 2 || *from > 36 || *to < 2 || *to > 36 {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)));
                }
                match i64::from_str_radix(&num_str, *from as u32) {
                    Ok(n) => {
                        let result = to_radix_string(n, *to as u32);
                        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(result))))
                    }
                    Err(_) => Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None))),
                }
            }
            _ => {
                let types = vec![num.data_type(), from_base.data_type(), to_base.data_type()];
                Err(unsupported_data_types_exec_err(
                    "spark_conv",
                    "(Utf8 | Utf8View | LargeUtf8 | Int32, Int32, Int32)",
                    &types,
                ))
            }
        }
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [input_type, from_base_type, to_base_type] = types else {
            return Err(invalid_arg_count_exec_err(
                "spark_conv",
                (3, 3),
                types.len(),
            ));
        };

        let valid_string: bool = matches!(
            input_type,
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Int32
        );
        let valid_from: bool = matches!(from_base_type, DataType::Int32);
        let valid_to: bool = matches!(to_base_type, DataType::Int32);

        if valid_string && valid_from && valid_to {
            Ok(vec![
                input_type.clone(),
                from_base_type.clone(),
                to_base_type.clone(),
            ])
        } else {
            Err(unsupported_data_types_exec_err(
                "spark_conv",
                "Utf8 | Utf8View | LargeUtf8 | Int32, Int32, Int32",
                types,
            ))
        }
    }
}

fn invoke_vectorized(
    num: &ColumnarValue,
    from_base: &ColumnarValue,
    to_base: &ColumnarValue,
) -> Result<ColumnarValue> {
    let from: i32 = match from_base {
        ColumnarValue::Scalar(ScalarValue::Int32(Some(v))) => *v,
        _ => {
            return Err(unsupported_data_types_exec_err(
                "spark_conv",
                "(..., Int32, Int32)",
                &[num.data_type(), from_base.data_type(), to_base.data_type()],
            ));
        }
    };

    let to: i32 = match to_base {
        ColumnarValue::Scalar(ScalarValue::Int32(Some(v))) => *v,
        _ => {
            return Err(unsupported_data_types_exec_err(
                "spark_conv",
                "(..., Int32, Int32)",
                &[num.data_type(), from_base.data_type(), to_base.data_type()],
            ));
        }
    };

    let array: &ArrayRef = match num {
        ColumnarValue::Array(array) => array,
        _ => {
            return exec_err!("Expected array input for `num` in spark_conv");
        }
    };

    let len: usize = array.len();

    if !(2..=36).contains(&from) || !(2..=36).contains(&to) {
        return Ok(ColumnarValue::Array(Arc::new(StringArray::from_iter(
            std::iter::repeat_n(None::<String>, len),
        ))));
    }
    let result: StringArray = match array.data_type() {
        DataType::Utf8 => {
            let strings = as_generic_string_array::<i32>(array)?;
            strings
                .iter()
                .map(|opt| {
                    opt.and_then(|s| {
                        i64::from_str_radix(s, from as u32)
                            .ok()
                            .map(|n| to_radix_string(n, to as u32))
                    })
                })
                .collect()
        }
        DataType::LargeUtf8 => {
            let strings = as_generic_string_array::<i64>(array)?;
            strings
                .iter()
                .map(|opt| {
                    opt.and_then(|s| {
                        i64::from_str_radix(s, from as u32)
                            .ok()
                            .map(|n| to_radix_string(n, to as u32))
                    })
                })
                .collect()
        }
        DataType::Int32 => {
            let ints = as_primitive_array::<Int32Type>(array);
            ints.iter()
                .map(|opt| opt.map(|v| to_radix_string(v as i64, to as u32)))
                .collect()
        }
        _ => {
            return Err(unsupported_data_types_exec_err(
                "spark_conv",
                "(Utf8 | LargeUtf8 | Int32, Int32, Int32)",
                &[
                    array.data_type().clone(),
                    from_base.data_type(),
                    to_base.data_type(),
                ],
            ));
        }
    };

    Ok(ColumnarValue::Array(Arc::new(result)))
}

fn signed_destination(
    num: &ColumnarValue,
    from: u32,
    radix: u32,
    ansi: bool,
) -> Result<ColumnarValue> {
    let convert_value = |value: Option<&str>| convert_signed(value, from, radix, ansi);
    match num {
        ColumnarValue::Scalar(value) => {
            let text = (!value.is_null()).then(|| value.to_string());
            let result = ColumnarValue::Scalar(ScalarValue::Utf8(convert_value(text.as_deref())?));
            match value.data_type() {
                DataType::LargeUtf8 | DataType::Utf8View => {
                    result.cast_to(&value.data_type(), None)
                }
                _ => Ok(result),
            }
        }
        ColumnarValue::Array(array) => {
            let result: ArrayRef = match array.data_type() {
                DataType::Utf8 => Arc::new(
                    as_generic_string_array::<i32>(array)?
                        .iter()
                        .map(convert_value)
                        .collect::<Result<StringArray>>()?,
                ),
                DataType::LargeUtf8 => Arc::new(
                    as_generic_string_array::<i64>(array)?
                        .iter()
                        .map(convert_value)
                        .collect::<Result<LargeStringArray>>()?,
                ),
                DataType::Utf8View => Arc::new(
                    as_string_view_array(array)?
                        .iter()
                        .map(convert_value)
                        .collect::<Result<StringViewArray>>()?,
                ),
                DataType::Int32 => Arc::new(
                    as_primitive_array::<Int32Type>(array)
                        .iter()
                        .map(|value| convert_value(value.map(|v| v.to_string()).as_deref()))
                        .collect::<Result<StringArray>>()?,
                ),
                other => {
                    return Err(unsupported_data_type_exec_err(
                        "spark_conv",
                        "String or Int",
                        other,
                    ));
                }
            };
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn convert_signed(
    value: Option<&str>,
    from: u32,
    radix: u32,
    ansi: bool,
) -> Result<Option<String>> {
    let Some(text) = value.map(|v| v.trim_matches(' ')) else {
        return Ok(None);
    };
    if text.is_empty() {
        return Ok(None);
    }
    let negative = text.starts_with('-');
    let digits = text.strip_prefix('-').unwrap_or(text);
    let mut magnitude = 0u64;
    for byte in digits.bytes() {
        let Some(digit) = char::from(byte).to_digit(from) else {
            break;
        };
        if let Some(value) = magnitude
            .checked_mul(u64::from(from))
            .and_then(|v| v.checked_add(u64::from(digit)))
        {
            magnitude = value;
        } else if ansi {
            return exec_err!("[ARITHMETIC_OVERFLOW] Overflow in CONV");
        } else {
            magnitude = u64::MAX;
            break;
        }
    }
    let signed = magnitude as i64;
    let mut result = unsigned_radix_string(signed.unsigned_abs(), radix);
    if negative || signed < 0 {
        result.insert(0, '-');
    }
    Ok(Some(result))
}

fn to_radix_string(mut n: i64, radix: u32) -> String {
    if n == 0 {
        return "0".to_string();
    }

    let negative: bool = n < 0;
    n = n.abs();

    let mut digits: Vec<char> = vec![];
    let radix: i64 = radix as i64;

    loop {
        let rem: u8 = (n % radix) as u8;
        digits.push(
            std::char::from_digit(rem as u32, 36)
                .map(|c| c.to_ascii_uppercase())
                .unwrap_or('?'),
        );
        n /= radix;
        if n == 0 {
            break;
        }
    }

    if negative {
        digits.push('-');
    }

    digits.iter().rev().collect()
}

fn unsigned_radix_string(mut n: u64, radix: u32) -> String {
    const DIGITS: &[u8; 36] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let radix = u64::from(radix);
    let mut digits = Vec::new();
    loop {
        digits.push(char::from(DIGITS[(n % radix) as usize]));
        n /= radix;
        if n == 0 {
            break;
        }
    }
    digits.into_iter().rev().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_to_radix_string_basic_cases() {
        assert_eq!(to_radix_string(10, 2), "1010");
        assert_eq!(to_radix_string(10, 8), "12");
        assert_eq!(to_radix_string(10, 10), "10");
        assert_eq!(to_radix_string(10, 16), "A");
        assert_eq!(to_radix_string(255, 16), "FF");
        assert_eq!(to_radix_string(31, 16), "1F");
        assert_eq!(to_radix_string(36, 36), "10");
    }

    #[test]
    fn test_to_radix_string_negative_values() {
        assert_eq!(to_radix_string(-10, 2), "-1010");
        assert_eq!(to_radix_string(-10, 8), "-12");
        assert_eq!(to_radix_string(-10, 10), "-10");
        assert_eq!(to_radix_string(-10, 16), "-A");
    }

    #[test]
    fn test_to_radix_string_zero() {
        assert_eq!(to_radix_string(0, 2), "0");
        assert_eq!(to_radix_string(0, 10), "0");
        assert_eq!(to_radix_string(0, 36), "0");
    }
}

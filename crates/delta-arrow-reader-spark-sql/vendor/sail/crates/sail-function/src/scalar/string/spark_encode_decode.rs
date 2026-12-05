use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArrayType, BinaryBuilder, GenericBinaryBuilder,
    GenericByteArray, GenericStringBuilder, LargeBinaryBuilder, OffsetSizeTrait, StringArrayType,
};
use datafusion::arrow::compute::{CastOptions, cast, cast_with_options};
use datafusion::arrow::datatypes::{ByteArrayType, DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, lit,
};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, Volatility};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkEncode {
    signature: Signature,
}

impl Default for SparkEncode {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkEncode {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkEncode {
    fn name(&self) -> &str {
        "spark_encode"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `Encode` is `RuntimeReplaceable`; its `StaticInvoke` replacement leaves
    /// `returnNullable` at its `true` default, and `StaticInvoke.nullable` is
    /// `needNullCheck || returnNullable`.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/objects/objects.scala#L334>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        // Also reached from plan building, where the coercion analyzer has not run yet, so
        // the arity check in `coerce_types` has not gated anything: this must not index blindly.
        let [value, charset] = args.arg_fields else {
            return exec_err!(
                "Spark `encode` function requires 2 arguments, got {}",
                args.arg_fields.len()
            );
        };
        let data_type = if matches!(charset.data_type(), DataType::Null) {
            DataType::Binary
        } else {
            match value.data_type() {
                DataType::Null | DataType::Utf8 | DataType::Utf8View => DataType::Binary,
                DataType::LargeUtf8 => DataType::LargeBinary,
                other => {
                    return exec_err!(
                        "Spark `encode` function: Expected a STRING type, got {other:?}"
                    );
                }
            }
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if let [
            value @ Expr::Column(_),
            Expr::Literal(ScalarValue::Utf8(Some(charset)), None),
        ] = args.as_slice()
            && charset.trim().eq_ignore_ascii_case("UTF-8")
            && matches!(value.get_type(info.schema().as_ref()), Ok(DataType::Utf8))
        {
            let bound = EncodeUtf8Column::new(charset.clone());
            return Ok(ExprSimplifyResult::Simplified(
                ScalarUDF::from(bound).call(vec![value.clone()]),
            ));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        let [first, second] = args.as_slice() else {
            return exec_err!(
                "Spark `encode` function requires 2 arguments, got {}",
                args.len()
            );
        };

        if matches!(
            first,
            ColumnarValue::Scalar(ScalarValue::Null)
                | ColumnarValue::Scalar(ScalarValue::Utf8(None))
                | ColumnarValue::Scalar(ScalarValue::LargeUtf8(None))
                | ColumnarValue::Scalar(ScalarValue::Utf8View(None))
        ) || matches!(
            second,
            ColumnarValue::Scalar(ScalarValue::Null)
                | ColumnarValue::Scalar(ScalarValue::Utf8(None))
                | ColumnarValue::Scalar(ScalarValue::LargeUtf8(None))
                | ColumnarValue::Scalar(ScalarValue::Utf8View(None))
        ) {
            return Ok(ColumnarValue::Scalar(ScalarValue::Binary(None)));
        }

        match (first, second) {
            (ColumnarValue::Scalar(scalar_string), ColumnarValue::Scalar(char_set)) => {
                match (scalar_string, char_set) {
                    (
                        ScalarValue::Utf8(Some(string))
                        | ScalarValue::LargeUtf8(Some(string))
                        | ScalarValue::Utf8View(Some(string)),
                        ScalarValue::Utf8(Some(char_set))
                        | ScalarValue::LargeUtf8(Some(char_set))
                        | ScalarValue::Utf8View(Some(char_set)),
                    ) => {
                        let result = encode(string, char_set)?;
                        match scalar_string {
                            ScalarValue::LargeUtf8(_) => Ok(ColumnarValue::Scalar(
                                ScalarValue::LargeBinary(Some(result)),
                            )),
                            _ => Ok(ColumnarValue::Scalar(ScalarValue::Binary(Some(result)))),
                        }
                    }
                    _ => {
                        exec_err!("Spark `encode` function: Args must be STRING type, got {args:?}")
                    }
                }
            }
            (ColumnarValue::Array(string_array), ColumnarValue::Scalar(char_set)) => {
                match (string_array.data_type(), char_set) {
                    (
                        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                        ScalarValue::Utf8(Some(char_set))
                        | ScalarValue::LargeUtf8(Some(char_set))
                        | ScalarValue::Utf8View(Some(char_set)),
                    ) => {
                        if char_set.trim().eq_ignore_ascii_case("UTF-8")
                            && let Some(encoded) = try_encode_utf8_buffers(string_array)
                        {
                            return Ok(ColumnarValue::Array(encoded));
                        }

                        let result = match string_array.data_type() {
                            DataType::Utf8 => {
                                let string_array = string_array.as_string::<i32>();
                                let mut builder = BinaryBuilder::with_capacity(
                                    string_array.len(),
                                    string_array.get_buffer_memory_size(),
                                );
                                for string in string_array.iter() {
                                    if let Some(string) = string {
                                        builder.append_value(encode(string, char_set)?);
                                    } else {
                                        builder.append_null();
                                    }
                                }
                                Ok(Arc::new(builder.finish()) as ArrayRef)
                            }
                            DataType::LargeUtf8 => {
                                let string_array = string_array.as_string::<i64>();
                                let mut builder = LargeBinaryBuilder::with_capacity(
                                    string_array.len(),
                                    string_array.get_buffer_memory_size(),
                                );
                                for string in string_array.iter() {
                                    if let Some(string) = string {
                                        builder.append_value(encode(string, char_set)?);
                                    } else {
                                        builder.append_null();
                                    }
                                }
                                Ok(Arc::new(builder.finish()) as ArrayRef)
                            }
                            DataType::Utf8View => {
                                let string_array = string_array.as_string_view();
                                let mut builder = BinaryBuilder::with_capacity(
                                    string_array.len(),
                                    string_array.get_buffer_memory_size(),
                                );
                                for string in string_array.iter() {
                                    if let Some(string) = string {
                                        builder.append_value(encode(string, char_set)?);
                                    } else {
                                        builder.append_null();
                                    }
                                }
                                Ok(Arc::new(builder.finish()) as ArrayRef)
                            }
                            other => {
                                exec_err!(
                                    "Spark `encode` function: First arg must be STRING, got {other:?}"
                                )
                            }
                        }?;
                        Ok(ColumnarValue::Array(Arc::new(result) as ArrayRef))
                    }
                    _ => exec_err!("Spark `encode` function: Args must be STRING, got {args:?}"),
                }
            }
            (ColumnarValue::Array(string_array), ColumnarValue::Array(char_set_array)) => {
                let result = match (string_array.data_type(), char_set_array.data_type()) {
                    (DataType::Utf8, DataType::Utf8) => process_encode_arrays::<_, _, i32>(
                        string_array.as_string::<i32>(),
                        char_set_array.as_string::<i32>(),
                    ),
                    (DataType::Utf8, DataType::LargeUtf8) => process_encode_arrays::<_, _, i32>(
                        string_array.as_string::<i32>(),
                        char_set_array.as_string::<i64>(),
                    ),
                    (DataType::Utf8, DataType::Utf8View) => process_encode_arrays::<_, _, i32>(
                        string_array.as_string::<i32>(),
                        char_set_array.as_string_view(),
                    ),
                    (DataType::LargeUtf8, DataType::Utf8) => process_encode_arrays::<_, _, i64>(
                        string_array.as_string::<i64>(),
                        char_set_array.as_string::<i32>(),
                    ),
                    (DataType::LargeUtf8, DataType::LargeUtf8) => {
                        process_encode_arrays::<_, _, i64>(
                            string_array.as_string::<i64>(),
                            char_set_array.as_string::<i64>(),
                        )
                    }
                    (DataType::LargeUtf8, DataType::Utf8View) => {
                        process_encode_arrays::<_, _, i64>(
                            string_array.as_string::<i64>(),
                            char_set_array.as_string_view(),
                        )
                    }
                    (DataType::Utf8View, DataType::Utf8) => process_encode_arrays::<_, _, i32>(
                        string_array.as_string_view(),
                        char_set_array.as_string::<i32>(),
                    ),
                    (DataType::Utf8View, DataType::LargeUtf8) => {
                        process_encode_arrays::<_, _, i32>(
                            string_array.as_string_view(),
                            char_set_array.as_string::<i64>(),
                        )
                    }
                    (DataType::Utf8View, DataType::Utf8View) => process_encode_arrays::<_, _, i32>(
                        string_array.as_string_view(),
                        char_set_array.as_string_view(),
                    ),
                    (left, right) => {
                        exec_err!(
                            "Spark `encode` function: Args must be STRING, got {left:?}, {right:?}"
                        )
                    }
                }?;
                Ok(ColumnarValue::Array(result))
            }
            _ => exec_err!("Unsupported args {args:?} for Spark function `encode`"),
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            return exec_err!(
                "Spark `encode` function requires 2 arguments, got {}",
                arg_types.len()
            );
        }
        arg_types
            .iter()
            .map(|arg_type| match arg_type {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
                    Ok(arg_type.clone())
                }
                other => {
                    exec_err!("Spark `encode` function: Expected a STRING type, got {other:?}")
                }
            })
            .collect::<Result<Vec<_>>>()
    }
}

fn try_encode_utf8_buffers(array: &ArrayRef) -> Option<ArrayRef> {
    let output = match array.data_type() {
        DataType::Utf8 if null_byte_ranges_are_empty(array.as_string::<i32>()) => DataType::Binary,
        DataType::LargeUtf8 if null_byte_ranges_are_empty(array.as_string::<i64>()) => {
            DataType::LargeBinary
        }
        _ => return None,
    };
    cast(array.as_ref(), &output).ok()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct EncodeUtf8Column {
    charset: String,
    signature: Signature,
}

impl EncodeUtf8Column {
    fn new(charset: String) -> Self {
        Self {
            charset,
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for EncodeUtf8Column {
    fn name(&self) -> &str {
        "spark_encode_utf8_column"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        let mut original = args.to_vec();
        original.push(lit(self.charset.clone()));
        SparkEncode::new().schema_name(&original)
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new("spark_encode", DataType::Binary, true)))
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let [ColumnarValue::Array(strings)] = args.args.as_slice()
            && let Some(encoded) = try_encode_utf8_buffers(strings)
        {
            return Ok(ColumnarValue::Array(encoded));
        }
        args.args.push(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            self.charset.clone(),
        ))));
        args.arg_fields
            .push(Arc::new(Field::new("charset", DataType::Utf8, false)));
        SparkEncode::new().invoke_with_args(args)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkDecode {
    signature: Signature,
}

impl Default for SparkDecode {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkDecode {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkDecode {
    fn name(&self) -> &str {
        "spark_decode"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `StringDecode` is `RuntimeReplaceable`; its `StaticInvoke` replacement leaves
    /// `returnNullable` at its `true` default, and `StaticInvoke.nullable` is
    /// `needNullCheck || returnNullable`.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/objects/objects.scala#L334>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        // Also reached from plan building, where the coercion analyzer has not run yet, so
        // the arity check in `coerce_types` has not gated anything: this must not index blindly.
        let [value, charset] = args.arg_fields else {
            return exec_err!(
                "Spark `decode` function requires 2 arguments, got {}",
                args.arg_fields.len()
            );
        };
        let data_type = if matches!(charset.data_type(), DataType::Null) {
            DataType::Utf8
        } else {
            match value.data_type() {
                DataType::Null
                | DataType::Binary
                | DataType::FixedSizeBinary(_)
                | DataType::BinaryView
                | DataType::Utf8
                | DataType::Utf8View => DataType::Utf8,
                DataType::LargeUtf8 | DataType::LargeBinary => DataType::LargeUtf8,
                other => {
                    return exec_err!(
                        "Spark `decode` function: Expected a BINARY type, got {other:?}"
                    );
                }
            }
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        let [first, second] = args.as_slice() else {
            return exec_err!(
                "Spark `decode` function requires 2 arguments, got {}",
                args.len()
            );
        };

        if matches!(
            first,
            ColumnarValue::Scalar(ScalarValue::Null)
                | ColumnarValue::Scalar(ScalarValue::Binary(None))
                | ColumnarValue::Scalar(ScalarValue::LargeBinary(None))
                | ColumnarValue::Scalar(ScalarValue::BinaryView(None))
        ) || matches!(
            second,
            ColumnarValue::Scalar(ScalarValue::Null)
                | ColumnarValue::Scalar(ScalarValue::Utf8(None))
                | ColumnarValue::Scalar(ScalarValue::LargeUtf8(None))
                | ColumnarValue::Scalar(ScalarValue::Utf8View(None))
        ) {
            return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)));
        }

        match (first, second) {
            (ColumnarValue::Scalar(scalar_bytes), ColumnarValue::Scalar(char_set)) => {
                match (scalar_bytes, char_set) {
                    (
                        ScalarValue::Binary(Some(bytes))
                        | ScalarValue::LargeBinary(Some(bytes))
                        | ScalarValue::BinaryView(Some(bytes)),
                        ScalarValue::Utf8(Some(char_set))
                        | ScalarValue::LargeUtf8(Some(char_set))
                        | ScalarValue::Utf8View(Some(char_set)),
                    ) => {
                        let result = decode(bytes, char_set)?;
                        match scalar_bytes {
                            ScalarValue::LargeBinary(_) => {
                                Ok(ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some(result))))
                            }
                            _ => Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(result)))),
                        }
                    }
                    _ => {
                        exec_err!(
                            "Spark `decode` function: First arg must be BINARY and second arg must be STRING type, got {args:?}"
                        )
                    }
                }
            }
            (ColumnarValue::Array(binary_array), ColumnarValue::Scalar(char_set)) => {
                match (binary_array.data_type(), char_set) {
                    (
                        DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
                        ScalarValue::Utf8(Some(char_set))
                        | ScalarValue::LargeUtf8(Some(char_set))
                        | ScalarValue::Utf8View(Some(char_set)),
                    ) => {
                        if char_set.trim().eq_ignore_ascii_case("UTF-8") {
                            let string_type = match binary_array.data_type() {
                                DataType::Binary
                                    if null_byte_ranges_are_empty(
                                        binary_array.as_binary::<i32>(),
                                    ) =>
                                {
                                    Some(DataType::Utf8)
                                }
                                DataType::LargeBinary
                                    if null_byte_ranges_are_empty(
                                        binary_array.as_binary::<i64>(),
                                    ) =>
                                {
                                    Some(DataType::LargeUtf8)
                                }
                                _ => None,
                            };
                            if let Some(string_type) = string_type
                                && let Ok(decoded) = cast_with_options(
                                    binary_array.as_ref(),
                                    &string_type,
                                    &CastOptions {
                                        safe: false,
                                        ..Default::default()
                                    },
                                )
                            {
                                return Ok(ColumnarValue::Array(decoded));
                            }
                        }

                        let result = match binary_array.data_type() {
                            DataType::Binary => {
                                let binary_array = binary_array.as_binary::<i32>();
                                let mut builder: GenericStringBuilder<i32> =
                                    GenericStringBuilder::new();
                                for bytes in binary_array.iter() {
                                    if let Some(bytes) = bytes {
                                        builder.append_value(decode(bytes, char_set)?);
                                    } else {
                                        builder.append_null();
                                    }
                                }
                                Ok(Arc::new(builder.finish()) as ArrayRef)
                            }
                            DataType::LargeBinary => {
                                let binary_array = binary_array.as_binary::<i64>();
                                let mut builder: GenericStringBuilder<i64> =
                                    GenericStringBuilder::new();
                                for bytes in binary_array.iter() {
                                    if let Some(bytes) = bytes {
                                        builder.append_value(decode(bytes, char_set)?);
                                    } else {
                                        builder.append_null();
                                    }
                                }
                                Ok(Arc::new(builder.finish()) as ArrayRef)
                            }
                            DataType::BinaryView => {
                                let binary_array = binary_array.as_binary_view();
                                let mut builder: GenericStringBuilder<i32> =
                                    GenericStringBuilder::new();
                                for bytes in binary_array.iter() {
                                    if let Some(bytes) = bytes {
                                        builder.append_value(decode(bytes, char_set)?);
                                    } else {
                                        builder.append_null();
                                    }
                                }
                                Ok(Arc::new(builder.finish()) as ArrayRef)
                            }
                            other => {
                                exec_err!(
                                    "Spark `decode` function: First arg must be BINARY, got {other:?}"
                                )
                            }
                        }?;
                        Ok(ColumnarValue::Array(Arc::new(result) as ArrayRef))
                    }
                    _ => exec_err!(
                        "Spark `decode` function: First arg must be BINARY and second arg must be STRING type, got {args:?}"
                    ),
                }
            }
            (ColumnarValue::Array(binary_array), ColumnarValue::Array(char_set_array)) => {
                let result = match (binary_array.data_type(), char_set_array.data_type()) {
                    (DataType::Binary, DataType::Utf8) => process_decode_arrays::<_, _, i32>(
                        binary_array.as_binary::<i32>(),
                        char_set_array.as_string::<i32>(),
                    ),
                    (DataType::Binary, DataType::LargeUtf8) => process_decode_arrays::<_, _, i32>(
                        binary_array.as_binary::<i32>(),
                        char_set_array.as_string::<i64>(),
                    ),
                    (DataType::Binary, DataType::Utf8View) => process_decode_arrays::<_, _, i32>(
                        binary_array.as_binary::<i32>(),
                        char_set_array.as_string_view(),
                    ),
                    (DataType::LargeBinary, DataType::Utf8) => process_decode_arrays::<_, _, i64>(
                        binary_array.as_binary::<i64>(),
                        char_set_array.as_string::<i32>(),
                    ),
                    (DataType::LargeBinary, DataType::LargeUtf8) => {
                        process_decode_arrays::<_, _, i64>(
                            binary_array.as_binary::<i64>(),
                            char_set_array.as_string::<i64>(),
                        )
                    }
                    (DataType::LargeBinary, DataType::Utf8View) => {
                        process_decode_arrays::<_, _, i64>(
                            binary_array.as_binary::<i64>(),
                            char_set_array.as_string_view(),
                        )
                    }
                    (DataType::BinaryView, DataType::Utf8) => process_decode_arrays::<_, _, i32>(
                        binary_array.as_binary_view(),
                        char_set_array.as_string::<i32>(),
                    ),
                    (DataType::BinaryView, DataType::LargeUtf8) => {
                        process_decode_arrays::<_, _, i32>(
                            binary_array.as_binary_view(),
                            char_set_array.as_string::<i64>(),
                        )
                    }
                    (DataType::BinaryView, DataType::Utf8View) => {
                        process_decode_arrays::<_, _, i32>(
                            binary_array.as_binary_view(),
                            char_set_array.as_string_view(),
                        )
                    }
                    (left, right) => {
                        exec_err!(
                            "Spark `decode` function: First arg must be BINARY and second arg must be STRING type, got {left:?}, {right:?}"
                        )
                    }
                }?;
                Ok(ColumnarValue::Array(result))
            }
            _ => exec_err!("Unsupported args {args:?} for Spark function `decode`"),
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            return exec_err!(
                "Spark `decode` function requires 2 arguments, got {}",
                arg_types.len()
            );
        }
        let bytes = &arg_types[0];
        let char_set = &arg_types[1];

        let bytes = match bytes {
            DataType::Null | DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                Ok(bytes.clone())
            }
            DataType::FixedSizeBinary(_) => Ok(DataType::Binary),
            DataType::Utf8 | DataType::Utf8View => Ok(DataType::Binary),
            DataType::LargeUtf8 => Ok(DataType::LargeBinary),
            other => exec_err!("Spark `decode` function: Expected a BINARY type, got {other:?}"),
        }?;
        let char_set = match char_set {
            DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                Ok(char_set.clone())
            }
            other => exec_err!("Spark `decode` function: Expected a STRING type, got {other:?}"),
        }?;
        Ok(vec![bytes, char_set])
    }
}

fn encode(string: &str, char_set: &str) -> Result<Vec<u8>> {
    match char_set.trim().to_uppercase().as_str() {
        "US-ASCII" => {
            // 'US-ASCII': Seven-bit ASCII, ISO646-US.
            let bytes = if !string.is_ascii() {
                string
                    .chars()
                    .map(|c| if c.is_ascii() { c as u8 } else { b'?' })
                    .collect()
            } else {
                string.as_bytes().to_vec()
            };
            Ok(bytes)
        }
        "ISO-8859-1" => {
            // 'ISO-8859-1': ISO Latin Alphabet No. 1, ISO-LATIN-1.
            Ok(string
                .chars()
                .map(|c| if c as u32 <= 0xFF { c as u8 } else { b'?' })
                .collect())
        }
        "UTF-8" => {
            // 'UTF-8': Eight-bit UCS Transformation Format.
            Ok(string.as_bytes().to_vec())
        }
        "UTF-16BE" => {
            // 'UTF-16BE': Sixteen-bit UCS Transformation Format, big-endian byte order.
            let mut bytes = Vec::new();
            for c in string.encode_utf16() {
                bytes.extend_from_slice(&c.to_be_bytes());
            }
            Ok(bytes)
        }
        "UTF-16LE" => {
            // 'UTF-16LE': Sixteen-bit UCS Transformation Format, little-endian byte order.
            let mut bytes = Vec::new();
            for c in string.encode_utf16() {
                bytes.extend_from_slice(&c.to_le_bytes());
            }
            Ok(bytes)
        }
        "UTF-16" => {
            // 'UTF-16': Sixteen-bit UCS Transformation Format, byte order identified by an optional byte-order mark.
            let mut bytes = Vec::new();
            bytes.extend_from_slice(&[0xFE, 0xFF]); // Add BOM (0xFEFF) in BE format
            for c in string.encode_utf16() {
                bytes.extend_from_slice(&c.to_be_bytes());
            }
            Ok(bytes)
        }
        _ => exec_err!(
            "Spark `encode` function: Unsupported charset {char_set}. Charset must be one of 'US-ASCII', 'ISO-8859-1', 'UTF-8', 'UTF-16BE', 'UTF-16LE', 'UTF-16'"
        ),
    }
}

fn process_encode_arrays<'a, S, C, B>(
    string_array: &'a S,
    char_set_array: &'a C,
) -> Result<ArrayRef>
where
    &'a S: StringArrayType<'a>,
    &'a C: StringArrayType<'a>,
    B: OffsetSizeTrait,
{
    let mut builder =
        GenericBinaryBuilder::<B>::with_capacity(string_array.len(), string_array.len());
    for (string, char_set) in string_array.iter().zip(char_set_array.iter()) {
        if let (Some(string), Some(char_set)) = (string, char_set) {
            builder.append_value(encode(string, char_set)?);
        } else {
            builder.append_null();
        }
    }
    Ok(Arc::new(builder.finish()) as ArrayRef)
}

// STR_TO_MAP reads the stored delimiter bytes even when the delimiter is NULL.
fn null_byte_ranges_are_empty<T: ByteArrayType>(array: &GenericByteArray<T>) -> bool {
    array.nulls().is_none_or(|nulls| {
        let offsets = array.value_offsets();
        if nulls.null_count() == 0 {
            return true;
        }
        if nulls.null_count() <= array.len() / 8 {
            let chunks = nulls.inner().bit_chunks();
            let tail_mask = (1_u64 << chunks.remainder_len()) - 1;
            let tail = !chunks.remainder_bits() & tail_mask;
            let null_words = chunks
                .iter()
                .map(|valid| !valid)
                .chain(std::iter::once(tail));
            for (word, mut missing) in null_words.enumerate() {
                while missing != 0 {
                    let row = word * 64 + missing.trailing_zeros() as usize;
                    if offsets[row] != offsets[row + 1] {
                        return false;
                    }
                    missing &= missing - 1;
                }
            }
            return true;
        }
        // Monotone offsets make the endpoints sufficient for a run of NULL rows.
        (!nulls.inner())
            .set_slices()
            .all(|(start, end)| offsets[start] == offsets[end])
    })
}

fn decode(bytes: &[u8], char_set: &str) -> Result<String> {
    match char_set.trim().to_uppercase().as_str() {
        "US-ASCII" => {
            // 'US-ASCII': Seven-bit ASCII, ISO646-US.
            if !bytes.is_ascii() {
                exec_err!("Spark `decode` function: Invalid US-ASCII byte sequence: {bytes:?}")
            } else {
                String::from_utf8(bytes.to_vec()).map_err(|e| {
                    exec_datafusion_err!(
                        "Spark `decode` function: Failed to decode US-ASCII bytes: {e}"
                    )
                })
            }
        }
        "ISO-8859-1" => {
            // 'ISO-8859-1': ISO Latin Alphabet No. 1, ISO-LATIN-1.
            Ok(bytes.iter().map(|&b| b as char).collect())
        }
        "UTF-8" => {
            // 'UTF-8': Eight-bit UCS Transformation Format.
            String::from_utf8(bytes.to_vec()).map_err(|e| {
                exec_datafusion_err!("Spark `decode` function: Failed to decode UTF-8 bytes: {e}")
            })
        }
        "UTF-16BE" => {
            // 'UTF-16BE': Sixteen-bit UCS Transformation Format, big-endian byte order.
            if !bytes.len().is_multiple_of(2) {
                exec_err!("Spark `decode` function: Invalid UTF-16BE byte sequence: {bytes:?}")
            } else {
                let (chunks, remainder) = bytes.as_chunks::<2>();
                debug_assert!(remainder.is_empty());
                let u16_words: Vec<u16> = chunks
                    .iter()
                    .map(|chunk| u16::from_be_bytes(*chunk))
                    .collect();
                String::from_utf16(&u16_words).map_err(|e| {
                    exec_datafusion_err!(
                        "Spark `decode` function: Failed to decode UTF-16BE bytes: {e}"
                    )
                })
            }
        }
        "UTF-16LE" => {
            // 'UTF-16LE': Sixteen-bit UCS Transformation Format, little-endian byte order.
            if !bytes.len().is_multiple_of(2) {
                exec_err!("Spark `decode` function: Invalid UTF-16LE byte sequence: {bytes:?}")
            } else {
                let (chunks, remainder) = bytes.as_chunks::<2>();
                debug_assert!(remainder.is_empty());
                let u16_words: Vec<u16> = chunks
                    .iter()
                    .map(|chunk| u16::from_le_bytes(*chunk))
                    .collect();
                String::from_utf16(&u16_words).map_err(|e| {
                    exec_datafusion_err!(
                        "Spark `decode` function: Failed to decode UTF-16LE bytes: {e}"
                    )
                })
            }
        }
        "UTF-16" => {
            // 'UTF-16': Sixteen-bit UCS Transformation Format, byte order identified by an optional byte-order mark.
            if bytes.len() < 2 {
                exec_err!("Spark `decode` function: Invalid UTF-16 byte sequence: {bytes:?}")
            } else {
                let (bom, content) = match &bytes[0..2] {
                    [0xFE, 0xFF] => (true, &bytes[2..]),  // BE BOM
                    [0xFF, 0xFE] => (false, &bytes[2..]), // LE BOM
                    _ => (true, bytes),                   // Default to BE if no BOM
                };

                if !content.len().is_multiple_of(2) {
                    exec_err!("Spark `decode` function: Invalid UTF-16 byte sequence: {bytes:?}")
                } else {
                    let (chunks, remainder) = content.as_chunks::<2>();
                    debug_assert!(remainder.is_empty());
                    let u16_words: Vec<u16> = chunks
                        .iter()
                        .map(|chunk| {
                            if bom {
                                u16::from_be_bytes(*chunk)
                            } else {
                                u16::from_le_bytes(*chunk)
                            }
                        })
                        .collect();
                    String::from_utf16(&u16_words).map_err(|e| {
                        exec_datafusion_err!(
                            "Spark `decode` function: Failed to decode UTF-16 bytes: {e}"
                        )
                    })
                }
            }
        }
        _ => exec_err!(
            "Spark `decode` function: Unsupported charset {char_set}. Charset must be one of 'US-ASCII', 'ISO-8859-1', 'UTF-8', 'UTF-16BE', 'UTF-16LE', 'UTF-16'"
        ),
    }
}

fn process_decode_arrays<'b, 'c, B, C, T>(
    binary_array: &'b B,
    char_set_array: &'c C,
) -> Result<ArrayRef>
where
    &'b B: BinaryArrayType<'b>,
    &'c C: StringArrayType<'c>,
    T: OffsetSizeTrait,
{
    let mut builder: GenericStringBuilder<T> = GenericStringBuilder::new();
    for (bytes, char_set) in binary_array.iter().zip(char_set_array.iter()) {
        if let (Some(bytes), Some(char_set)) = (bytes, char_set) {
            builder.append_value(decode(bytes, char_set)?);
        } else {
            builder.append_null();
        }
    }
    Ok(Arc::new(builder.finish()) as ArrayRef)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{GenericBinaryArray, GenericStringArray, StringArray};
    use datafusion::arrow::buffer::{Buffer, NullBuffer, OffsetBuffer};
    use datafusion_common::config::ConfigOptions;

    use super::*;

    fn compare_scalar_decode<O: OffsetSizeTrait>(
        bytes: GenericBinaryArray<O>,
        charset: &str,
    ) -> Result<()> {
        let rows = bytes.len();
        let charsets = StringArray::from(vec![charset; rows]);
        let expected = process_decode_arrays::<_, _, O>(&bytes, &charsets);
        let bytes_type = bytes.data_type().clone();
        let output_type = if O::IS_LARGE {
            DataType::LargeUtf8
        } else {
            DataType::Utf8
        };
        let actual = SparkDecode::new()
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(Arc::new(bytes)),
                    ColumnarValue::Scalar(ScalarValue::Utf8(Some(charset.into()))),
                ],
                arg_fields: vec![
                    Arc::new(Field::new("bytes", bytes_type, true)),
                    Arc::new(Field::new("charset", DataType::Utf8, false)),
                ],
                number_rows: rows,
                return_field: Arc::new(Field::new("decoded", output_type, true)),
                config_options: Arc::new(ConfigOptions::default()),
            })
            .and_then(|decoded| decoded.into_array(rows));
        match (actual, expected) {
            (Ok(actual), Ok(expected)) => {
                actual.to_data().validate_full()?;
                assert_eq!(actual.data_type(), expected.data_type());
                assert_eq!(actual.as_ref(), expected.as_ref(), "{charset}");
                let actual = actual.as_string::<O>();
                let expected = expected.as_string::<O>();
                for row in 0..rows {
                    if expected.is_null(row) {
                        assert_eq!(
                            actual.value_length(row),
                            expected.value_length(row),
                            "NULL byte span at row {row} for {charset}"
                        );
                    }
                }
            }
            (Err(actual), Err(expected)) => assert_eq!(actual.to_string(), expected.to_string()),
            (actual, expected) => panic!("{charset}: actual {actual:?}, expected {expected:?}"),
        }
        Ok(())
    }

    fn check_decode_charsets<O: OffsetSizeTrait>() -> Result<()> {
        for charset in [
            "US-ASCII",
            "ISO-8859-1",
            "UTF-8",
            "  uTf-8  ",
            "UTF-16BE",
            "UTF-16LE",
            "UTF-16",
        ] {
            let encoded = ["simple", "Aé🙂", ""]
                .into_iter()
                .map(|value| encode(value, charset))
                .collect::<Result<Vec<_>>>()?;
            let bytes: GenericBinaryArray<O> = [
                Some(encoded[0].as_slice()),
                None,
                Some(encoded[1].as_slice()),
                Some(encoded[2].as_slice()),
            ]
            .into_iter()
            .collect();
            compare_scalar_decode(bytes.clone(), charset)?;
            compare_scalar_decode(bytes.slice(1, 3), charset)?;
            compare_scalar_decode(bytes.slice(0, 0), charset)?;
        }

        let malformed: GenericBinaryArray<O> = [None, Some(&[0xff][..]), Some(&b"clean"[..])]
            .into_iter()
            .collect();
        for charset in [
            "US-ASCII",
            "ISO-8859-1",
            "UTF-8",
            "UTF-16BE",
            "UTF-16LE",
            "UTF-16",
            "unknown",
        ] {
            compare_scalar_decode(malformed.clone(), charset)?;
        }
        compare_scalar_decode(malformed.slice(1, 2), "UTF-8")?;
        compare_scalar_decode(malformed.slice(2, 1), "UTF-8")?;
        compare_scalar_decode(malformed.slice(0, 1), "unknown")?;

        for hidden in [b'[', 0xff] {
            let bytes = GenericBinaryArray::<O>::new(
                OffsetBuffer::from_lengths([1, 1]),
                Buffer::from(vec![hidden, b':']),
                Some(NullBuffer::from(vec![false, true])),
            );
            compare_scalar_decode(bytes.clone(), "UTF-8")?;
            compare_scalar_decode(bytes.slice(0, 1), "UTF-8")?;
            compare_scalar_decode(bytes.slice(1, 1), "UTF-8")?;
        }

        // The buffer is valid UTF-8, but the two rows split one codepoint.
        let split_codepoint: GenericBinaryArray<O> =
            [Some(&[0xc3][..]), Some(&[0xa9][..])].into_iter().collect();
        compare_scalar_decode(split_codepoint, "UTF-8")
    }

    #[test]
    fn scalar_decode_matches_per_row_conversion() -> Result<()> {
        check_decode_charsets::<i32>()?;
        check_decode_charsets::<i64>()
    }

    #[test]
    fn bound_utf8_column_matches_literal_encode_on_slices() -> Result<()> {
        let texts = StringArray::new(
            OffsetBuffer::from_lengths([2, 1, 0, 1]),
            Buffer::from("abcd".as_bytes()),
            Some(NullBuffer::from(vec![false, true, false, true])),
        );
        let bound = EncodeUtf8Column::new("  uTf-8  ".into());
        let charset = ScalarValue::Utf8(Some(bound.charset.clone()));
        let field = Arc::new(Field::new("s", DataType::Utf8, true));
        let charset_field = Arc::new(Field::new("charset", DataType::Utf8, false));
        let original = SparkEncode::new();
        let column = datafusion_expr::col("s");
        assert_eq!(
            bound.schema_name(std::slice::from_ref(&column))?,
            original.schema_name(&[column, lit(bound.charset.clone())])?
        );
        for (start, rows) in [(0, 4), (0, 1), (1, 3), (2, 1), (4, 0)] {
            let values: ArrayRef = Arc::new(texts.slice(start, rows));
            let call = |literal| ScalarFunctionArgs {
                args: if literal {
                    vec![
                        ColumnarValue::Array(values.clone()),
                        ColumnarValue::Scalar(charset.clone()),
                    ]
                } else {
                    vec![ColumnarValue::Array(values.clone())]
                },
                arg_fields: if literal {
                    vec![field.clone(), charset_field.clone()]
                } else {
                    vec![field.clone()]
                },
                number_rows: rows,
                return_field: Arc::new(Field::new("spark_encode", DataType::Binary, true)),
                config_options: Arc::new(ConfigOptions::default()),
            };
            let actual = bound.invoke_with_args(call(false))?.into_array(rows)?;
            let expected = original.invoke_with_args(call(true))?.into_array(rows)?;
            assert_eq!(actual.as_ref(), expected.as_ref());
            assert_eq!(
                actual.as_binary::<i32>().value_offsets(),
                expected.as_binary::<i32>().value_offsets()
            );
        }
        Ok(())
    }

    fn compare_scalar_encode<O: OffsetSizeTrait>(
        strings: GenericStringArray<O>,
        charset: &str,
    ) -> Result<()> {
        let rows = strings.len();
        let charsets = StringArray::from(vec![charset; rows]);
        let expected = process_encode_arrays::<_, _, O>(&strings, &charsets);
        let string_type = strings.data_type().clone();
        let output_type = if O::IS_LARGE {
            DataType::LargeBinary
        } else {
            DataType::Binary
        };
        let actual = SparkEncode::new()
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(Arc::new(strings)),
                    ColumnarValue::Scalar(ScalarValue::Utf8(Some(charset.into()))),
                ],
                arg_fields: vec![
                    Arc::new(Field::new("text", string_type, true)),
                    Arc::new(Field::new("charset", DataType::Utf8, false)),
                ],
                number_rows: rows,
                return_field: Arc::new(Field::new("encoded", output_type, true)),
                config_options: Arc::new(ConfigOptions::default()),
            })
            .and_then(|encoded| encoded.into_array(rows));
        match (actual, expected) {
            (Ok(actual), Ok(expected)) => {
                actual.to_data().validate_full()?;
                assert_eq!(actual.data_type(), expected.data_type());
                assert_eq!(actual.as_ref(), expected.as_ref(), "{charset}");
                let actual = actual.as_binary::<O>();
                let expected = expected.as_binary::<O>();
                for row in 0..rows {
                    if expected.is_null(row) {
                        assert_eq!(actual.value_length(row), expected.value_length(row));
                    }
                }
            }
            (Err(actual), Err(expected)) => assert_eq!(actual.to_string(), expected.to_string()),
            (actual, expected) => panic!("{charset}: actual {actual:?}, expected {expected:?}"),
        }
        Ok(())
    }

    fn check_encode_charsets<O: OffsetSizeTrait>() -> Result<()> {
        let strings: GenericStringArray<O> = [Some("plain"), None, Some("Aé🙂"), Some("")]
            .into_iter()
            .collect();
        for charset in [
            "US-ASCII",
            "ISO-8859-1",
            "UTF-8",
            "  uTf-8  ",
            "UTF-16BE",
            "UTF-16LE",
            "UTF-16",
            "unknown",
        ] {
            compare_scalar_encode(strings.clone(), charset)?;
            compare_scalar_encode(strings.slice(1, 3), charset)?;
            compare_scalar_encode(strings.slice(0, 0), charset)?;
        }
        compare_scalar_encode(strings.slice(1, 1), "unknown")?;

        let hidden_null = GenericStringArray::<O>::new(
            OffsetBuffer::from_lengths([2, 1]),
            Buffer::from("é:".as_bytes()),
            Some(NullBuffer::from(vec![false, true])),
        );
        compare_scalar_encode(hidden_null.clone(), "UTF-8")?;
        compare_scalar_encode(hidden_null.slice(0, 1), "UTF-8")?;
        compare_scalar_encode(hidden_null.slice(1, 1), "UTF-8")
    }

    #[test]
    fn null_run_offsets_match_the_per_row_check_on_slices() {
        fn check<O: OffsetSizeTrait>() {
            let validity = (0..133)
                .map(|row| !matches!(row, 2 | 3 | 63..=65 | 129..=131))
                .collect::<Vec<_>>();
            for hidden in [None, Some(3), Some(63), Some(64), Some(130)] {
                let lengths = validity
                    .iter()
                    .enumerate()
                    .map(|(row, valid)| usize::from(*valid || hidden == Some(row)))
                    .collect::<Vec<_>>();
                let values = Buffer::from_vec(vec![b'x'; lengths.iter().sum()]);
                let strings = GenericStringArray::<O>::new(
                    OffsetBuffer::from_lengths(lengths),
                    values,
                    Some(NullBuffer::from(validity.clone())),
                );
                for (start, len) in [(0, 133), (1, 131), (3, 62), (63, 3), (130, 3), (2, 0)] {
                    let sliced = strings.slice(start, len);
                    let expected = sliced
                        .value_offsets()
                        .windows(2)
                        .enumerate()
                        .all(|(row, offsets)| sliced.is_valid(row) || offsets[0] == offsets[1]);
                    assert_eq!(null_byte_ranges_are_empty(&sliced), expected);
                }
            }
        }
        check::<i32>();
        check::<i64>();
    }

    #[test]
    fn sparse_null_offsets_match_the_run_check_at_word_boundaries() {
        fn check<O: OffsetSizeTrait>() {
            let validity: Vec<_> = (0..202)
                .map(|row| !matches!(row, 0 | 7 | 63 | 64 | 128 | 193 | 201))
                .collect();
            for hidden in [None, Some(0), Some(63), Some(64), Some(128), Some(201)] {
                let lengths: Vec<_> = validity
                    .iter()
                    .enumerate()
                    .map(|(row, valid)| usize::from(*valid || hidden == Some(row)))
                    .collect();
                let bytes = Buffer::from_vec(vec![b'x'; lengths.iter().sum()]);
                let input = GenericStringArray::<O>::new(
                    OffsetBuffer::from_lengths(lengths),
                    bytes,
                    Some(NullBuffer::from(validity.clone())),
                );
                for start in [0, 1, 7, 8, 63, 64, 65, 127] {
                    for len in [0, 1, 8, 63, 64, 65, 128, 202 - start] {
                        if start + len > input.len() {
                            continue;
                        }
                        let slice = input.slice(start, len);
                        let offsets = slice.value_offsets();
                        let expected = slice.nulls().is_none_or(|nulls| {
                            (!nulls.inner())
                                .set_slices()
                                .all(|(a, b)| offsets[a] == offsets[b])
                        });
                        assert_eq!(null_byte_ranges_are_empty(&slice), expected);
                    }
                }
            }
            for count in [7, 8, 9] {
                let validity: Vec<_> = (0..64).map(|row| row >= count).collect();
                for hidden in [false, true] {
                    let lengths: Vec<_> = validity
                        .iter()
                        .enumerate()
                        .map(|(row, valid)| usize::from(*valid || (hidden && row == count - 1)))
                        .collect();
                    let bytes = Buffer::from_vec(vec![b'x'; lengths.iter().sum()]);
                    let input = GenericStringArray::<O>::new(
                        OffsetBuffer::from_lengths(lengths),
                        bytes,
                        Some(NullBuffer::from(validity.clone())),
                    );
                    assert_eq!(null_byte_ranges_are_empty(&input), !hidden);
                }
            }
        }
        check::<i32>();
        check::<i64>();
    }

    #[test]
    fn scalar_encode_matches_per_row_conversion() -> Result<()> {
        check_encode_charsets::<i32>()?;
        check_encode_charsets::<i64>()
    }
}

// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
mod bigint_arrays_overlap;
mod flatten_nullable_inner_lists;
mod has_null_inner_array;
mod insert_bigint_at_second_position;

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, AsArray, Int64Array, builder::Int64Builder, new_empty_array,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::functions::expr_fn::{btrim, nvl};
use datafusion::functions_nested::expr_fn;
use datafusion_common::cast::as_int64_array;
use datafusion_common::tree_node::Transformed;
use datafusion_common::{DataFusionError, ScalarValue, exec_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, EvaluatedRowPrefix, ExprSchemable, HigherOrderUDF, LogicalPlan, ReturnFieldArgs,
    RowEvaluationFailure, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TableType,
    Volatility, cast, expr, is_null, lit, not, or, when,
};
use datafusion_functions_nested::extract::array_slice_udf;
use datafusion_functions_nested::flatten::Flatten;
use datafusion_functions_nested::make_array::make_array;
use datafusion_spark::function::array::expr_fn as array_fn;
use sail_common::utils::string::SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_contains::ArrayContains;
use sail_function::scalar::array::array_intersect::ArrayIntersect;
use sail_function::scalar::array::array_join::ArrayJoin;
use sail_function::scalar::array::array_position::SparkArrayPosition;
use sail_function::scalar::array::array_sort_by_direction::ArraySortByDirection;
use sail_function::scalar::array::arrays_zip::ArraysZip;
use sail_function::scalar::array::spark_array::SparkArray;
use sail_function::scalar::array::spark_array_compact::SparkArrayCompact;
use sail_function::scalar::array::spark_array_min_max::{ArrayMax, ArrayMin};
use sail_function::scalar::array::spark_sequence::{SparkSequence, SparkSequenceLazy};
use sail_function::scalar::collection::spark_collection_length::SparkCollectionLength;
use sail_function::scalar::datetime::spark_date::SparkDate;
use sail_function::scalar::datetime::spark_timestamp::SparkTimestamp;
use sail_function::scalar::misc::raise_error::RaiseError;

use self::bigint_arrays_overlap::BigIntArraysOverlap;
use self::flatten_nullable_inner_lists::FlattenNullableInnerLists;
use self::has_null_inner_array::HasNullInnerArray;
use self::insert_bigint_at_second_position::{HasSecondPosition, InsertBigIntAtSecondPosition};
use super::lambda::lambda_with_fresh_parameter;
use crate::error::{PlanError, PlanResult};
use crate::expression_errors::passthrough_column_origin;
use crate::function::common::{
    NormalizeFloatArrayForSparkComparison, ScalarFunction, ScalarFunctionInput,
    SparkComparisonFloat,
};
use crate::function::float_keys::normalize_spark_float_array_comparison;
use crate::function::numeric_coercion::common_numeric_type;
use crate::function::result_coercion::{
    align_struct_constructor_arguments, cast_nested_value, coerce_to_temporal,
    common_array_element_type, nested_result_cast_input, same_positional_logical_type,
};
use crate::function::temporal_coercion::{
    cast_local_timestamp_expr_to_ltz, date_timestamp_common_type,
};

/// With both DATE and timestamp arguments, and otherwise only NULLs, ARRAY selects LTZ if any
/// timestamp is zoned, NTZ otherwise. LTZ uses the session zone; DATE-to-NTZ retains its nullable
/// midnight cast (#1191). Nanosecond LTZ inputs and arguments whose type is not known yet, such
/// as GROUPING_ID() before aggregation, keep `SparkArray`'s existing coercion.
fn array(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let types = input
        .arguments
        .iter()
        .map(|argument| argument.get_type(schema))
        .collect::<Result<Vec<_>, _>>()
        .unwrap_or_default();
    let arguments = if let Some(target) =
        date_timestamp_common_type(&types, &input.function_context.plan_config.session_timezone)
    {
        input
            .arguments
            .into_iter()
            .zip(&types)
            .map(|(argument, source)| {
                if matches!(&target, DataType::Timestamp(_, None))
                    && !matches!(source, DataType::Date32 | DataType::Date64)
                {
                    Ok(argument)
                } else {
                    coerce_to_temporal(argument, source, &target)
                }
            })
            .collect::<PlanResult<_>>()?
    } else {
        align_struct_constructor_arguments(input.arguments, &input.function_context)?
    };
    Ok(ScalarUDF::from(SparkArray::new()).call(arguments))
}

fn array_size(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let value = input.arguments.one()?;
    let length = if value.get_type(input.function_context.schema)? == DataType::Null {
        value
    } else {
        ScalarUDF::from(SparkCollectionLength::Array(Default::default())).call(vec![value])
    };
    Ok(cast(length, DataType::Int32))
}

fn array_repeat(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (element, count) = input.arguments.two()?;
    let count = cast(count, DataType::Int64);
    let output_type = make_nullable_array_type(
        &expr_fn::array_repeat(element.clone(), count.clone()).get_type(schema.as_ref())?,
    );
    array_repeat_with_nullable_element(element, count, output_type, schema)
}

fn array_repeat_with_nullable_element(
    element: expr::Expr,
    count: expr::Expr,
    output_type: DataType,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<expr::Expr> {
    let element_type = make_nullable_array_type(&element.get_type(schema.as_ref())?);
    // A CASE without ELSE keeps the value but makes DataFusion plan it as nullable.
    let nullable_element = when(lit(true), cast(element, element_type)).end()?;
    Ok(cast(
        expr_fn::array_repeat(nullable_element, count),
        output_type,
    ))
}

fn array_compact(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let array = input.arguments.one()?;
    let data_type = array.get_type(input.function_context.schema)?;
    if data_type != DataType::Null && array_element_field(&data_type).is_none() {
        return Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] ARRAY_COMPACT requires an ARRAY, got {data_type}"
        )));
    }
    Ok(array_compact_expr(array))
}

fn array_compact_expr(array: expr::Expr) -> expr::Expr {
    ScalarUDF::from(SparkArrayCompact::new()).call(vec![array])
}

fn arrays_zip(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let field_names: Vec<String> = input
        .arguments
        .iter()
        .zip(input.function_context.argument_display_names)
        .enumerate()
        .map(|(i, (expr, name))| match expr {
            expr::Expr::Column(_) | expr::Expr::Alias(_) => name.clone(),
            _ => format!("{i}"),
        })
        .collect();
    Ok(expr::Expr::ScalarFunction(expr::ScalarFunction {
        func: Arc::new(ScalarUDF::from(ArraysZip::new(field_names))),
        args: input.arguments,
    }))
}

fn slice(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, start, length) = input.arguments.three()?;
    slice_expr(array, start, length, schema)
}

fn slice_expr(
    array: expr::Expr,
    start: expr::Expr,
    length: expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<expr::Expr> {
    let output_type = array.get_type(schema.as_ref())?;
    let required_elements =
        array_element_field(&output_type).is_some_and(|field| !field.is_nullable());
    let array = array.cast_to(
        &normalize_array_input_type_with_nullable_elements(&output_type),
        schema.as_ref(),
    )?;
    let start = cast(start, DataType::Int64);
    let length = cast(length, DataType::Int64);
    Ok(cast(
        ScalarUDF::from(SparkArraySlice {
            native: array_slice_udf(),
            required_elements,
        })
        .call(vec![array, start, length]),
        output_type,
    ))
}

// Spark's result is NULL only when an array or numeric argument is NULL.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct SparkArraySlice {
    native: Arc<ScalarUDF>,
    required_elements: bool,
}

impl SparkArraySlice {
    const START_ERROR: &str = "[INVALID_PARAMETER_VALUE.START] SLICE start must not be zero";
    const LENGTH_ERROR: &str = "[INVALID_PARAMETER_VALUE.LENGTH] SLICE length must be nonnegative";

    pub(crate) fn is_parameter_error(error: &DataFusionError) -> bool {
        matches!(error.find_root(), DataFusionError::Execution(message)
            if message == Self::START_ERROR || message == Self::LENGTH_ERROR)
    }

    fn validate_parameters(start: i64, length: i64) -> datafusion_common::Result<()> {
        if start == 0 {
            return exec_err!("{}", Self::START_ERROR);
        }
        if length < 0 {
            return exec_err!("{}", Self::LENGTH_ERROR);
        }
        Ok(())
    }

    fn list_length(array: &dyn Array, row: usize) -> datafusion_common::Result<i64> {
        Ok(match array.data_type() {
            DataType::List(_) => i64::from(array.as_list::<i32>().value_length(row)),
            DataType::LargeList(_) => array.as_list::<i64>().value_length(row),
            DataType::ListView(_) => i64::from(array.as_list_view::<i32>().value_size(row)),
            DataType::LargeListView(_) => array.as_list_view::<i64>().value_size(row),
            DataType::FixedSizeList(_, size) => i64::from(*size),
            other => return internal_err!("spark_slice requires a list, got {other}"),
        })
    }

    fn start_index(start: i64, array_length: i64) -> i64 {
        if start < 0 {
            start + array_length
        } else {
            start - 1
        }
    }

    fn slice_rows(
        &self,
        mut args: ScalarFunctionArgs,
        retain_row_errors: bool,
    ) -> datafusion_common::Result<EvaluatedRowPrefix> {
        let [array, start, length] = args.args.as_slice() else {
            return internal_err!("spark_slice requires three arguments");
        };
        if let (
            ColumnarValue::Array(array),
            ColumnarValue::Scalar(ScalarValue::Int64(Some(start))),
            ColumnarValue::Scalar(ScalarValue::Int64(Some(length))),
        ) = (array, start, length)
            && *start > 0
            && *length > 0
            && let Some(end) = start.checked_add(length - 1)
            && end <= i64::from(i32::MAX)
            && array.len() == args.number_rows
            && matches!(
                array.data_type(),
                DataType::List(_) | DataType::LargeList(_)
            )
        {
            // Native slicing skips NULL rows and clips representable positive bounds.
            args.args[2] = ColumnarValue::Scalar(ScalarValue::Int64(Some(end)));
            return Ok(EvaluatedRowPrefix {
                values: self.invoke_native_slice(args)?,
                failure: None,
            });
        }
        // Keep scalars at one row instead of broadcasting them for validation.
        let array_values = array.to_array(1)?;
        let start_values = start.to_array(1)?;
        let length_values = length.to_array(1)?;
        let starts = as_int64_array(start_values.as_ref())?;
        let lengths = as_int64_array(length_values.as_ref())?;
        let row_index = |value: &ColumnarValue, row| match value {
            ColumnarValue::Scalar(_) => 0,
            ColumnarValue::Array(_) => row,
        };
        // Preserve scalar broadcasting without copying the array for each row.
        let scalar_result = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if scalar_result {
            args.number_rows.min(1)
        } else {
            args.number_rows
        };
        let mut native_starts = Int64Builder::with_capacity(rows);
        let mut native_ends = Int64Builder::with_capacity(rows);
        let mut failure = None;
        for row in 0..rows {
            let array_row = row_index(array, row);
            let start_row = row_index(start, row);
            let length_row = row_index(length, row);
            if array_values.is_null(array_row)
                || starts.is_null(start_row)
                || lengths.is_null(length_row)
            {
                native_starts.append_null();
                native_ends.append_null();
                continue;
            }
            let start = starts.value(start_row);
            let length = lengths.value(length_row);
            if let Err(error) = Self::validate_parameters(start, length) {
                if !retain_row_errors {
                    return Err(error);
                }
                failure = Some(RowEvaluationFailure {
                    row_index: row,
                    error,
                });
                break;
            }
            let array_length = Self::list_length(array_values.as_ref(), array_row)?;
            let start_index = Self::start_index(start, array_length);
            let (start, end) = if start_index < 0 || start_index >= array_length || length == 0 {
                (1, 0)
            } else {
                (
                    start_index + 1,
                    start_index + length.min(array_length - start_index),
                )
            };
            native_starts.append_value(start);
            native_ends.append_value(end);
        }
        if let Some(row_index) = failure.as_ref().map(|failure| failure.row_index) {
            if row_index == 0 {
                return Ok(EvaluatedRowPrefix {
                    values: ColumnarValue::Array(new_empty_array(args.return_type())),
                    failure,
                });
            }
            args.number_rows = row_index;
            for value in &mut args.args {
                if let ColumnarValue::Array(array) = value {
                    *array = array.slice(0, row_index);
                }
            }
        }
        let coordinate = |values: Int64Array| {
            if scalar_result {
                ColumnarValue::Scalar(ScalarValue::Int64(values.iter().next().flatten()))
            } else {
                ColumnarValue::Array(Arc::new(values))
            }
        };
        args.args[1] = coordinate(native_starts.finish());
        args.args[2] = coordinate(native_ends.finish());
        Ok(EvaluatedRowPrefix {
            values: self.invoke_native_slice(args)?,
            failure,
        })
    }

    fn invoke_native_slice(
        &self,
        mut args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        let required_output_type = if self.required_elements {
            let output_type = args.return_type().clone();
            let scalar_arguments = args
                .args
                .iter()
                .map(|value| match value {
                    ColumnarValue::Scalar(value) => Some(value),
                    ColumnarValue::Array(_) => None,
                })
                .collect::<Vec<_>>();
            // Native slicing promises nullable elements; the wrapper restores the input guarantee.
            args.return_field = self.native.return_field_from_args(ReturnFieldArgs {
                arg_fields: &args.arg_fields,
                scalar_arguments: &scalar_arguments,
            })?;
            Some(output_type)
        } else {
            None
        };
        let values = match (required_output_type, self.native.invoke_with_args(args)?) {
            (Some(output_type), ColumnarValue::Array(array)) => {
                let array = if matches!(
                    array.data_type(),
                    DataType::List(_) | DataType::LargeList(_)
                ) {
                    // Native NULL rows hold a NULL child that cannot acquire a required element field.
                    datafusion_common::utils::remove_list_null_values(&array)?
                } else {
                    array
                };
                ColumnarValue::Array(arrow::compute::cast(array.as_ref(), &output_type)?)
            }
            (Some(output_type), ColumnarValue::Scalar(value)) => {
                let array = arrow::compute::cast(value.to_array()?.as_ref(), &output_type)?;
                ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?)
            }
            (None, value) => value,
        };
        Ok(values)
    }
}

impl ScalarUDFImpl for SparkArraySlice {
    fn name(&self) -> &str {
        "spark_slice"
    }

    fn signature(&self) -> &Signature {
        self.native.signature()
    }

    fn return_type(&self, arguments: &[DataType]) -> datafusion_common::Result<DataType> {
        let output_type = self.native.return_type(arguments)?;
        Ok(if self.required_elements {
            with_list_value_nullability(&output_type, false)
        } else {
            output_type
        })
    }

    fn short_circuits_on_any_null_argument(&self) -> bool {
        true
    }

    fn requires_row_ordered_errors(&self) -> bool {
        true
    }

    fn supports_constant_folding(&self) -> bool {
        // Constant parents must not run generated bounds before SLICE's literal simplification.
        false
    }

    fn simplify(
        &self,
        mut args: Vec<expr::Expr>,
        info: &SimplifyContext,
    ) -> datafusion_common::Result<ExprSimplifyResult> {
        if args
            .iter()
            .any(|arg| matches!(arg, expr::Expr::Literal(value, _) if value.is_null()))
            && !args.iter().any(expr::Expr::contains_scalar_subquery)
        {
            let types = args
                .iter()
                .map(|arg| info.get_data_type(arg))
                .collect::<datafusion_common::Result<Vec<_>>>()?;
            return Ok(ExprSimplifyResult::Simplified(lit(
                ScalarValue::try_new_null(&self.return_type(&types)?)?,
            )));
        }
        if let [
            expr::Expr::Literal(array, _),
            expr::Expr::Literal(ScalarValue::Int64(Some(start)), _),
            expr::Expr::Literal(ScalarValue::Int64(Some(length)), _),
        ] = args.as_slice()
            && Self::validate_parameters(*start, *length).is_ok()
        {
            let array = array.to_array()?;
            let array_length = Self::list_length(array.as_ref(), 0)?;
            let start_index = Self::start_index(*start, array_length);
            if start_index >= 0
                && start_index < array_length
                && let (Ok(start_index), Ok(length)) =
                    (i32::try_from(start_index), i32::try_from(*length))
                && start_index.wrapping_add(length) < start_index
            {
                // Spark's interpreted Int32 endpoint wraps; its generated path clips instead.
                args[2] = lit(0_i64);
            }
            let call = ScalarUDF::from(self.clone()).call(args.clone());
            if let Ok(value) = LiteralEvaluator::new().evaluate(&call) {
                return Ok(ExprSimplifyResult::Simplified(lit(value)));
            }
        }
        // Invalid constants retain preparation's conditional error timing.
        Ok(ExprSimplifyResult::Original(args))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> datafusion_common::Result<FieldRef> {
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let output_type = self.return_type(&types)?;
        let field = self.native.return_field_from_args(args)?;
        Ok(Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(output_type)
                .with_nullable(nullable),
        ))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        self.slice_rows(args, false)?.into_result()
    }

    fn invoke_rows_until_error(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<EvaluatedRowPrefix> {
        self.slice_rows(args, true)
    }
}

fn sort_array(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (array, asc) = match input.arguments.len() {
        1 => (
            input.arguments.one()?,
            lit(ScalarValue::Boolean(Some(true))),
        ),
        2 => input.arguments.two()?,
        n => {
            return Err(PlanError::invalid(format!(
                "sort_array requires 1 or 2 arguments, got {n}"
            )));
        }
    };
    let array = if array.get_type(input.function_context.schema)? == DataType::Null {
        cast(array, DataType::new_list(DataType::Null, true))
    } else {
        array
    };
    let (sort, nulls) = match asc {
        expr::Expr::Literal(ScalarValue::Boolean(Some(true)), _metadata) => (
            lit(ScalarValue::Utf8(Some("ASC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS FIRST".to_string()))),
        ),
        expr::Expr::Literal(ScalarValue::Boolean(Some(false)), _metadata) => (
            lit(ScalarValue::Utf8(Some("DESC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS LAST".to_string()))),
        ),
        _ => {
            return Err(PlanError::invalid(format!(
                "Invalid asc value for sort_array: {asc}"
            )));
        }
    };
    Ok(ScalarUDF::from(ArraySortByDirection::default()).call(vec![array, sort, nulls]))
}

fn array_append(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, element) = input.arguments.two()?;
    let array_input = cast_list_value_nullability(array.clone(), schema, true)?;
    let appended = expr_fn::array_append(array_input, element);
    let output_type = with_list_value_nullability(&appended.get_type(schema.as_ref())?, true);
    let appended = cast(appended, output_type);
    Ok(when(array.clone().is_not_null(), appended).end()?)
}

fn array_prepend(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, element) = input.arguments.two()?;
    let array = cast_list_value_nullability(array, schema, true)?;
    Ok(when(
        array.clone().is_not_null(),
        expr_fn::array_prepend(element, array),
    )
    .end()?)
}

fn array_element(array: expr::Expr, element: expr::Expr) -> expr::Expr {
    expr_fn::array_element(array, element + lit(1_i64))
}

fn array_contains(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    if input.arguments.len() != 2 {
        return Err(PlanError::invalid(format!(
            "ARRAY_CONTAINS requires two arguments, got {}",
            input.arguments.len()
        )));
    }
    let (mut array, mut element) = input.arguments.two()?;
    let array_type = array.get_type(schema)?;
    let element_type = element.get_type(schema)?;
    let mut coerced_array_type = array_type.clone();
    match &mut coerced_array_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => {
            let types = [field.data_type().clone(), element_type.clone()];
            if types
                .iter()
                .any(|data_type| matches!(data_type, DataType::Decimal128(..)))
                && let Some(target) =
                    common_numeric_type(&types, input.function_context.plan_config.ansi_mode)
            {
                *field = Arc::new(field.as_ref().clone().with_data_type(target.clone()));
                if element_type != target {
                    element = cast(element, target);
                }
            }
        }
        _ => {}
    }
    if array_type != coerced_array_type {
        array = cast(array, coerced_array_type);
    }
    if let DataType::List(field)
    | DataType::LargeList(field)
    | DataType::FixedSizeList(field, _)
    | DataType::ListView(field)
    | DataType::LargeListView(field) = array.get_type(schema)?
        && matches!(field.data_type(), DataType::Float32 | DataType::Float64)
    {
        array = ScalarUDF::from(NormalizeFloatArrayForSparkComparison).call(vec![array]);
    }
    if matches!(
        element.get_type(schema)?,
        DataType::Float32 | DataType::Float64
    ) {
        element = ScalarUDF::from(SparkComparisonFloat { widen: false }).call(vec![element]);
    }
    Ok(ScalarUDF::from(ArrayContains::default()).call(vec![array, element]))
}

fn array_contains_all(array: expr::Expr, element: expr::Expr) -> expr::Expr {
    nvl(expr_fn::array_has_all(array, element), lit(false))
}

fn array_insert(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (array, position, value) = input.arguments.three()?;
    let array_input = cast_list_value_nullability(array.clone(), schema, true)?;
    let output_type = array_update_output_type(&array_input, &value, schema)?;
    let array_input = cast(array_input, output_type.clone());
    let array_len = cast(expr_fn::array_length(array.clone()), DataType::Int64);

    let literal_second_position = matches!(
        &position,
        expr::Expr::Literal(ScalarValue::Int32(Some(2)) | ScalarValue::Int64(Some(2)), _)
    );
    let pos_from_zero = when(position.clone().gt(lit(0)), position.clone() - lit(1))
        .when(
            position.clone().lt(lit(0)),
            array_len.clone() + position + lit(1),
        )
        .end()?;

    let zero_index_error = cast(ScalarUDF::from(RaiseError::new()).call(vec![lit(
        "array_insert: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)"
    )]), output_type.clone());

    let (interior_position, insert_inside) = if literal_second_position
        && matches!(
            (&array, &value),
            (expr::Expr::Column(_), expr::Expr::Column(_))
        )
        && matches!(array.get_type(schema)?, DataType::List(field) if field.data_type() == &DataType::Int64)
        && value.get_type(schema)? == DataType::Int64
    {
        // Keep the other CASE branches and the original projected value evaluation.
        (
            ScalarUDF::from(HasSecondPosition::default()).call(vec![array.clone()]),
            ScalarUDF::from(InsertBigIntAtSecondPosition::default())
                .call(vec![array_input.clone(), value.clone()]),
        )
    } else {
        (
            pos_from_zero
                .clone()
                .between(lit(1), array_len.clone() - lit(1)),
            expr_fn::array_concat(vec![
                expr_fn::array_slice(array_input.clone(), lit(1), pos_from_zero.clone(), None),
                array_repeat_with_nullable_element(
                    value.clone(),
                    lit(1),
                    output_type.clone(),
                    schema,
                )?,
                expr_fn::array_slice(
                    array_input.clone(),
                    pos_from_zero.clone() + lit(1),
                    array_len.clone(),
                    None,
                ),
            ]),
        )
    };

    Ok(when(
        array.clone().is_null(),
        cast(array.clone(), output_type.clone()),
    )
    .when(pos_from_zero.clone().is_null(), zero_index_error)
    .when(
        pos_from_zero.clone().lt(lit(0)),
        expr_fn::array_concat(vec![
            array_repeat_with_nullable_element(value.clone(), lit(1), output_type.clone(), schema)?,
            array_repeat_with_nullable_element(
                lit(ScalarValue::Null),
                -pos_from_zero.clone(),
                output_type.clone(),
                schema,
            )?,
            array_input.clone(),
        ]),
    )
    .when(
        pos_from_zero.clone().eq(lit(0)),
        expr_fn::array_prepend(value.clone(), array_input.clone()),
    )
    .when(interior_position, insert_inside)
    .when(
        pos_from_zero.clone().eq(array_len.clone()),
        expr_fn::array_append(array_input.clone(), value.clone()),
    )
    .when(
        pos_from_zero.clone().gt(array_len.clone()),
        expr_fn::array_concat(vec![
            array_input,
            array_repeat_with_nullable_element(
                lit(ScalarValue::Null),
                pos_from_zero - array_len,
                output_type.clone(),
                schema,
            )?,
            array_repeat_with_nullable_element(value, lit(1), output_type, schema)?,
        ]),
    )
    .end()?)
}

fn arrays_overlap(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    if arguments.len() != 2 {
        return Err(PlanError::invalid(format!(
            "ARRAYS_OVERLAP requires two arguments, got {}",
            arguments.len()
        )));
    }
    let (left, right) = arguments.two()?;
    let schema = function_context.schema.as_ref();
    let left_type = left.get_type(schema)?;
    let right_type = right.get_type(schema)?;
    let (Some(left_element), Some(right_element)) = (
        array_element_field(&left_type),
        array_element_field(&right_type),
    ) else {
        return Err(PlanError::invalid(
            "[DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES] ARRAYS_OVERLAP requires two array arguments",
        ));
    };
    let element_type = common_array_element_type(left_element, right_element, &function_context)?
        .ok_or_else(|| PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES] ARRAYS_OVERLAP requires compatible array element types, got {left_type:?} and {right_type:?}"
        )))?;
    let operand_nullable = [
        left.nullable(schema)? || left_element.is_nullable(),
        right.nullable(schema)? || right_element.is_nullable(),
    ];
    let use_bigint_membership = matches!(
        (&left, &right),
        (expr::Expr::Column(_), expr::Expr::Column(_))
    ) && same_bigint_list_offset_width(&left_type, &right_type);

    let left_needs_value_cast =
        !same_positional_logical_type(left_element.data_type(), &element_type);
    let right_needs_value_cast =
        !same_positional_logical_type(right_element.data_type(), &element_type);

    let element = Arc::new(Field::new_list_field(element_type, true));
    let nullable_array_type = if matches!(
        left_type,
        DataType::LargeList(_) | DataType::LargeListView(_)
    ) || matches!(
        right_type,
        DataType::LargeList(_) | DataType::LargeListView(_)
    ) {
        DataType::LargeList(element)
    } else {
        DataType::List(element)
    };
    let prepare_operand =
        |value: expr::Expr, source: &DataType, needs_value_cast| -> PlanResult<expr::Expr> {
            let value = if needs_value_cast {
                cast_nested_value(value, source, &nullable_array_type, &function_context)?
            } else {
                value
            };
            let value = normalize_spark_float_array_comparison(value, schema)?;
            let source = value.get_type(schema)?;
            cast_nested_value(value, &source, &nullable_array_type, &function_context)
        };
    let left = prepare_operand(left, &left_type, left_needs_value_cast)?;
    let right = prepare_operand(right, &right_type, right_needs_value_cast)?;
    // A required ARRAY constructor can still fail while evaluating its elements.
    let mut branches = when(
        is_null(expr_fn::array_length(left.clone())),
        lit(ScalarValue::Null),
    )
    .when(
        is_null(expr_fn::array_length(right.clone())),
        lit(ScalarValue::Null),
    )
    .when(
        or(
            expr_fn::array_length(left.clone()).eq(lit(0_i64)),
            expr_fn::array_length(right.clone()).eq(lit(0_i64)),
        ),
        lit(false),
    );
    let result = if use_bigint_membership {
        // Keep the parent and empty-list gates above so derived operands
        // retain their evaluation before membership.
        branches.otherwise(ScalarUDF::from(BigIntArraysOverlap).call(vec![left, right]))?
    } else {
        let same_type_null_only_array = cast(
            make_array(vec![lit(ScalarValue::Null)]),
            nullable_array_type,
        );

        let left_has_null = expr_fn::array_has_any(left.clone(), same_type_null_only_array.clone());
        let right_has_null = expr_fn::array_has_any(right.clone(), same_type_null_only_array);
        branches
            .when(
                or(left_has_null, right_has_null),
                or(
                    expr_fn::array_has_any(
                        array_compact_expr(left.clone()),
                        array_compact_expr(right.clone()),
                    ),
                    lit(ScalarValue::Null),
                ),
            )
            .when(lit(true), expr_fn::array_has_any(left, right))
            .end()?
    };
    Ok(ScalarUDF::from(ArraysOverlapResultField { operand_nullable }).call(vec![result]))
}

fn same_bigint_list_offset_width(left: &DataType, right: &DataType) -> bool {
    match (left, right) {
        (DataType::List(left), DataType::List(right))
        | (DataType::LargeList(left), DataType::LargeList(right)) => {
            left.data_type() == &DataType::Int64 && right.data_type() == &DataType::Int64
        }
        _ => false,
    }
}

fn scanned_overlap_operand<'a>(
    operand: &'a expr::Expr,
    input: &LogicalPlan,
) -> Option<&'a expr::Expr> {
    let column = nested_result_cast_input(operand)?;
    is_stored_scan_column(column, input).then_some(column)
}

fn is_stored_scan_column(expression: &expr::Expr, input: &LogicalPlan) -> bool {
    let expr::Expr::Column(reference) = expression else {
        return false;
    };
    matches!(passthrough_column_origin(input, reference),
        Ok((LogicalPlan::TableScan(scan), _))
        if scan.source.table_type() != TableType::View && scan.source.get_logical_plan().is_none())
}

pub(crate) fn prepare_stored_array_projection(
    expression: expr::Expr,
    input: &LogicalPlan,
) -> PlanResult<Transformed<expr::Expr>> {
    match &expression {
        expr::Expr::Case(_) => wrap_stored_flatten_case(expression, input),
        _ => Ok(fuse_scanned_bigint_array_overlap(expression, input)),
    }
}

fn fuse_scanned_bigint_array_overlap(
    mut expression: expr::Expr,
    input: &LogicalPlan,
) -> Transformed<expr::Expr> {
    if let expr::Expr::ScalarFunction(result) = &mut expression
        && result.func.inner().is::<ArraysOverlapResultField>()
        && let [expr::Expr::Case(case)] = result.args.as_slice()
        && let Some(expr::Expr::ScalarFunction(overlap)) = case.else_expr.as_deref()
        && overlap.func.inner().is::<BigIntArraysOverlap>()
        && let [left, right] = overlap.args.as_slice()
        && let Some(left) = scanned_overlap_operand(left, input)
        && let Some(right) = scanned_overlap_operand(right, input)
        && let (Ok(left_type), Ok(right_type)) = (
            left.get_type(input.schema()),
            right.get_type(input.schema()),
        )
        && same_bigint_list_offset_width(&left_type, &right_type)
    {
        // The kernel handles the parent and child NULLs and empty offsets itself.
        // Only stored columns can skip operand preparation without changing evaluation.
        result.args[0] = overlap.func.call(vec![left.clone(), right.clone()]);
        return Transformed::yes(expression);
    }
    Transformed::no(expression)
}

// Preserve the operands' declaration across the nullable CASE and singleton NULL probes.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ArraysOverlapResultField {
    operand_nullable: [bool; 2],
}

impl ScalarUDFImpl for ArraysOverlapResultField {
    fn name(&self) -> &str {
        "spark_arrays_overlap_result_field"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| Signature::any(1, Volatility::Immutable));
        &SIGNATURE
    }

    fn return_type(&self, _args: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn return_field_from_args(
        &self,
        _args: ReturnFieldArgs,
    ) -> datafusion_common::Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Boolean,
            self.operand_nullable.into_iter().any(|nullable| nullable),
        )))
    }

    fn simplify(
        &self,
        args: Vec<expr::Expr>,
        info: &datafusion_expr::simplify::SimplifyContext,
    ) -> datafusion_common::Result<datafusion_expr::simplify::ExprSimplifyResult> {
        use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
        let mut operand_nullable = self.operand_nullable;
        // This private wrapper owns the lowered CASE's result-value membership calls.
        // Prepare each whole operand, preserving its own conditional reachability.
        if let [expr::Expr::Case(case)] = args.as_slice() {
            for value in case
                .when_then_expr
                .iter()
                .map(|(_, value)| value.as_ref())
                .chain(case.else_expr.iter().map(|value| value.as_ref()))
            {
                value.apply(|value| {
                    if let expr::Expr::ScalarFunction(function) = value {
                        if matches!(
                            function.func.name(),
                            "array_has_any" | BigIntArraysOverlap::NAME
                        ) {
                            for operand in &function.args {
                                datafusion::optimizer::simplify_expressions::ExprSimplifier::new(
                                    info.clone(),
                                )
                                .simplify(operand.clone())?;
                            }
                            // A folded synthetic cast hides its input fields;
                            // retain that operand's recorded declaration.
                            if let [left, right] = function.args.as_slice() {
                                for (nullable, operand) in
                                    operand_nullable.iter_mut().zip([left, right])
                                {
                                    if let Some(input) = nested_result_cast_input(operand) {
                                        let data_type = info.get_data_type(input)?;
                                        *nullable &= info.nullable(input)?
                                            || array_element_field(&data_type)
                                                .is_none_or(|field| field.is_nullable());
                                    }
                                }
                            }
                        }
                        return Ok(TreeNodeRecursion::Jump);
                    }
                    // User CASE expressions inside operands retain their own short-circuiting.
                    Ok(if matches!(value, expr::Expr::Case(_)) {
                        TreeNodeRecursion::Jump
                    } else {
                        TreeNodeRecursion::Continue
                    })
                })?;
            }
        }
        if operand_nullable != self.operand_nullable {
            return Ok(datafusion_expr::simplify::ExprSimplifyResult::Simplified(
                ScalarUDF::from(Self { operand_nullable }).call(args),
            ));
        }
        Ok(datafusion_expr::simplify::ExprSimplifyResult::Original(
            args,
        ))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        let [result] = datafusion_common::utils::take_function_args(self.name(), args.args)?;
        Ok(result)
    }
}

fn normalize_flatten_inner_views(
    array: expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<expr::Expr> {
    let mut array_type = array.get_type(schema)?;
    let inner = match &mut array_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => field,
        _ => return Ok(array),
    };
    let inner_type = match inner.data_type() {
        DataType::ListView(field) => DataType::List(field.clone()),
        DataType::LargeListView(field) => DataType::LargeList(field.clone()),
        _ => return Ok(array),
    };
    // Native FLATTEN needs canonical inner lists; Arrow gathers the checked view ranges.
    *inner = Arc::new(inner.as_ref().clone().with_data_type(inner_type));
    Ok(cast(array, array_type))
}

fn flatten(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    if arguments.len() != 1 {
        return Err(PlanError::invalid(format!(
            "FLATTEN requires one argument, got {}",
            arguments.len()
        )));
    }
    let array = normalize_flatten_inner_views(arguments.one()?, function_context.schema)?;
    let array_type = array.get_type(function_context.schema)?;
    let flattened = ScalarUDF::from(FlattenResult::default()).call(vec![array.clone()]);
    let inner = array_element_field(&array_type)
        .ok_or_else(|| PlanError::invalid("FLATTEN requires an array of arrays"))?;
    if !inner.data_type().is_list() {
        return Err(PlanError::invalid("FLATTEN requires an array of arrays"));
    }
    if !inner.is_nullable() {
        return Ok(flattened);
    }

    // The NULL probe only needs nullable inner arrays, not nullable output elements.
    let nullable_array_type = normalize_array_input_type_with_nullable_elements(&array_type);
    let nullable_array = cast(array.clone(), nullable_array_type.clone());

    let array_has_null = if matches!(&array, expr::Expr::Column(_))
        && matches!(&array_type, DataType::List(_) | DataType::LargeList(_))
        && matches!(
            inner.data_type(),
            DataType::List(element) | DataType::LargeList(element)
                if element.data_type() == &DataType::Int64
        ) {
        ScalarUDF::from(HasNullInnerArray).call(vec![nullable_array])
    } else {
        let same_type_null_only_array = cast(
            make_array(vec![lit(ScalarValue::Null)]),
            nullable_array_type,
        );
        expr_fn::array_has_any(nullable_array, same_type_null_only_array)
    };

    Ok(expr::Expr::Case(expr::Case {
        expr: None,
        when_then_expr: vec![(Box::new(not(array_has_null)), Box::new(flattened))],
        else_expr: None,
    }))
}

fn wrap_stored_flatten_case(
    expression: expr::Expr,
    input: &LogicalPlan,
) -> PlanResult<Transformed<expr::Expr>> {
    if let expr::Expr::Case(case) = &expression
        && case.expr.is_none()
        && case.else_expr.is_none()
        && let [(condition, flattened)] = case.when_then_expr.as_slice()
        && let expr::Expr::Not(probe) = condition.as_ref()
        && let expr::Expr::ScalarFunction(probe) = probe.as_ref()
        && probe.func.inner().is::<HasNullInnerArray>()
        && let [checked_array] = probe.args.as_slice()
        && let expr::Expr::ScalarFunction(flatten) = flattened.as_ref()
        && flatten.func.inner().is::<FlattenResult>()
        && let [array] = flatten.args.as_slice()
        && (checked_array == array
            || matches!(checked_array, expr::Expr::Cast(cast) if cast.expr.as_ref() == array))
        && is_stored_scan_column(array, input)
    {
        let arguments = vec![
            array.clone(),
            lambda_with_fresh_parameter(expression, "_flatten")?,
        ];
        let runtime = HigherOrderUDF::new_from_impl(FlattenNullableInnerLists::default());
        return Ok(Transformed::yes(expr::Expr::HigherOrderFunction(
            expr::HigherOrderFunction::new(Arc::new(runtime), arguments),
        )));
    }
    Ok(Transformed::no(expression))
}

fn array_element_field(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => Some(field),
        _ => None,
    }
}

/// Normalize list inputs to `List`/`LargeList` with nullable immediate elements.
/// Nested child fields are preserved; other types pass through unchanged.
fn normalize_array_input_type_with_nullable_elements(data_type: &DataType) -> DataType {
    let Some(field) = array_element_field(data_type) else {
        return data_type.clone();
    };
    let field = Arc::new(field.as_ref().clone().with_nullable(true));
    if matches!(
        data_type,
        DataType::LargeList(_) | DataType::LargeListView(_)
    ) {
        DataType::LargeList(field)
    } else {
        DataType::List(field)
    }
}

// The planner guards nullable inner arrays; native FLATTEN supplies the values.
#[derive(Debug, Default, PartialEq, Eq, Hash)]
struct FlattenResult(Flatten);

impl ScalarUDFImpl for FlattenResult {
    fn name(&self) -> &str {
        "flatten"
    }

    fn signature(&self) -> &Signature {
        self.0.signature()
    }

    fn return_type(&self, arguments: &[DataType]) -> datafusion_common::Result<DataType> {
        self.0.return_type(arguments)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> datafusion_common::Result<FieldRef> {
        let [array] = datafusion_common::utils::take_function_args(self.name(), args.arg_fields)?;
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&[array.data_type().clone()])?,
            array.is_nullable(),
        )))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        self.0.invoke_with_args(args)
    }
}

fn sequence_trim_string(argument: expr::Expr) -> expr::Expr {
    btrim(vec![
        argument,
        lit(SPARK_WHITESPACE_OR_ISO_CONTROL_CHARACTERS),
    ])
}

fn sequence_cast(
    argument: expr::Expr,
    source_type: &DataType,
    target_type: &DataType,
    ansi_mode: bool,
) -> PlanResult<expr::Expr> {
    if source_type == target_type {
        return Ok(argument);
    }

    Ok(match (source_type, target_type) {
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64,
        ) => cast(sequence_trim_string(argument), DataType::Int64),
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Date32) => {
            ScalarUDF::from(SparkDate::new(false)).call(vec![sequence_trim_string(argument)])
        }
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Timestamp(TimeUnit::Microsecond, timezone),
        ) => ScalarUDF::from(SparkTimestamp::try_new(timezone.clone(), ansi_mode, false)?)
            .call(vec![sequence_trim_string(argument)]),
        (
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)),
        ) => cast_local_timestamp_expr_to_ltz(argument, source_type, timezone),
        _ => cast(argument, target_type.clone()),
    })
}

fn sequence(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    if !matches!(arguments.len(), 2 | 3) {
        return Err(PlanError::invalid(format!(
            "sequence requires 2 or 3 arguments, got {}",
            arguments.len()
        )));
    }

    let config = function_context.plan_config;
    let udf = SparkSequence::new(Arc::clone(&config.session_timezone), config.ansi_mode);

    let argument_types = arguments
        .iter()
        .map(|argument| argument.get_type(function_context.schema.as_ref()))
        .collect::<Result<Vec<_>, _>>()?;
    let target_types = udf.coerce_types(&argument_types)?;

    let arguments = arguments
        .into_iter()
        .zip(argument_types)
        .zip(target_types)
        .map(|((argument, source_type), target_type)| {
            sequence_cast(argument, &source_type, &target_type, config.ansi_mode)
        })
        .collect::<PlanResult<Vec<_>>>()?;

    // TODO: Fold all-foldable arguments in Spark's left-to-right order.
    //  Optimizing independent lambda bodies can change which NULL or error wins.
    let arguments = arguments
        .into_iter()
        .map(|argument| lambda_with_fresh_parameter(argument, "_sequence"))
        .collect::<PlanResult<Vec<_>>>()?;

    Ok(expr::Expr::HigherOrderFunction(
        expr::HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(SparkSequenceLazy::new(udf))),
            arguments,
        ),
    ))
}

fn array_update_output_type(
    array: &expr::Expr,
    element: &expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
) -> PlanResult<DataType> {
    let updated = expr_fn::array_append(array.clone(), element.clone());
    Ok(with_list_value_nullability(
        &updated.get_type(schema.as_ref())?,
        true,
    ))
}

fn cast_list_value_nullability(
    expr: expr::Expr,
    schema: &datafusion_common::DFSchemaRef,
    nullable: bool,
) -> PlanResult<expr::Expr> {
    let data_type = expr.get_type(schema.as_ref())?;
    let target_type = with_list_value_nullability(&data_type, nullable);
    if target_type == data_type {
        Ok(expr)
    } else {
        Ok(cast(expr, target_type))
    }
}

fn with_list_value_nullability(data_type: &DataType, nullable: bool) -> DataType {
    match data_type {
        DataType::List(field) => {
            DataType::List(Arc::new(field.as_ref().clone().with_nullable(nullable)))
        }
        DataType::LargeList(field) => {
            DataType::LargeList(Arc::new(field.as_ref().clone().with_nullable(nullable)))
        }
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(
            Arc::new(field.as_ref().clone().with_nullable(nullable)),
            *size,
        ),
        _ => data_type.clone(),
    }
}

/// Convert an array type to its nullable equivalent (all nested fields become nullable)
fn make_nullable_array_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(field) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::List(Arc::new(arrow::datatypes::Field::new(
                field.name(),
                inner_type,
                true,
            )))
        }
        DataType::LargeList(field) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::LargeList(Arc::new(arrow::datatypes::Field::new(
                field.name(),
                inner_type,
                true,
            )))
        }
        DataType::FixedSizeList(field, size) => {
            let inner_type = make_nullable_array_type(field.data_type());
            DataType::FixedSizeList(
                Arc::new(arrow::datatypes::Field::new(field.name(), inner_type, true)),
                *size,
            )
        }
        other => other.clone(),
    }
}

pub(super) fn list_built_in_array_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("array", F::custom(array)),
        ("array_append", F::custom(array_append)),
        ("array_compact", F::custom(array_compact)),
        ("array_contains", F::custom(array_contains)),
        ("array_contains_all", F::binary(array_contains_all)),
        (
            "array_distinct",
            F::typed_null_result(
                F::unary(expr_fn::array_distinct),
                DataType::new_list(DataType::Null, true),
            ),
        ),
        ("array_except", F::binary(expr_fn::array_except)),
        ("array_insert", F::custom(array_insert)),
        ("array_intersect", F::udf(ArrayIntersect::new())),
        ("array_join", F::udf(ArrayJoin::default())),
        ("array_max", F::udf(ArrayMax::new())),
        ("array_min", F::udf(ArrayMin::new())),
        ("array_position", F::udf(SparkArrayPosition::new())),
        ("array_prepend", F::custom(array_prepend)),
        ("array_remove", F::binary(expr_fn::array_remove_all)),
        ("array_repeat", F::custom(array_repeat)),
        ("array_size", F::custom(array_size)),
        ("array_union", F::binary(expr_fn::array_union)),
        ("arrays_overlap", F::custom(arrays_overlap)),
        ("arrays_zip", F::custom(arrays_zip)),
        ("flatten", F::custom(flatten)),
        ("get", F::binary(array_element)),
        ("sequence", F::custom(sequence)),
        (
            "shuffle",
            F::typed_null_result(
                F::unary(array_fn::shuffle),
                DataType::new_list(DataType::Null, true),
            ),
        ),
        (
            "slice",
            F::typed_null_result(F::custom(slice), DataType::new_list(DataType::Null, true)),
        ),
        ("sort_array", F::custom(sort_array)),
    ]
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ListArray, RecordBatch};
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::prelude::SessionContext;
    use datafusion_common::DFSchema;
    use datafusion_expr::{ColumnarValue, col};

    use super::*;

    #[test]
    fn array_compact_validation_preserves_array_arguments() -> PlanResult<()> {
        use crate::function::common::FunctionContextInput;
        use arrow::datatypes::Schema;

        let session = SessionContext::new();
        let config = Arc::new(crate::config::PlanConfig::default());
        let element = Arc::new(Field::new_list_field(
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int32)),
            true,
        ));
        for data_type in [
            DataType::Null,
            DataType::List(element.clone()),
            DataType::LargeList(element.clone()),
            DataType::ListView(element.clone()),
            DataType::LargeListView(element.clone()),
            DataType::FixedSizeList(element, 2),
        ] {
            let schema = Arc::new(DFSchema::try_from(Schema::new(vec![Field::new(
                "a", data_type, true,
            )]))?);
            let expression = array_compact(ScalarFunctionInput {
                arguments: vec![col("a")],
                function_context: FunctionContextInput {
                    argument_display_names: &[],
                    plan_config: &config,
                    session_context: &session,
                    schema: &schema,
                },
            })?;
            let expr::Expr::ScalarFunction(function) = expression else {
                return Err(PlanError::internal("expected ARRAY_COMPACT expression"));
            };
            assert!(function.func.inner().is::<SparkArrayCompact>());
            assert_eq!(function.args, vec![col("a")]);
        }
        Ok(())
    }

    #[test]
    fn arrays_overlap_normalizes_float_bits_across_list_storage_and_slices() -> PlanResult<()> {
        use crate::function::common::FunctionContextInput;
        use arrow::array::{Array, ArrayRef, AsArray, Float32Array, Float64Array};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use arrow::datatypes::Schema;

        let session = SessionContext::new();
        let make_values = |double, left| -> ArrayRef {
            if double {
                let values = if left {
                    vec![
                        Some(-0.0),
                        Some(1.0),
                        Some(f64::from_bits(0xfff8000000001234)),
                        Some(2.0),
                        None,
                        Some(5.0),
                        Some(700.0),
                        Some(701.0),
                        Some(8.0),
                        Some(9.0),
                    ]
                } else {
                    vec![
                        Some(0.0),
                        Some(3.0),
                        Some(f64::from_bits(0x7ff8000000005678)),
                        Some(4.0),
                        Some(6.0),
                        Some(7.0),
                        Some(800.0),
                        Some(801.0),
                        Some(10.0),
                        Some(11.0),
                    ]
                };
                Arc::new(Float64Array::from(values))
            } else {
                let values = if left {
                    vec![
                        Some(-0.0),
                        Some(1.0),
                        Some(f32::from_bits(0xffc01234)),
                        Some(2.0),
                        None,
                        Some(5.0),
                        Some(700.0),
                        Some(701.0),
                        Some(8.0),
                        Some(9.0),
                    ]
                } else {
                    vec![
                        Some(0.0),
                        Some(3.0),
                        Some(f32::from_bits(0x7fc05678)),
                        Some(4.0),
                        Some(6.0),
                        Some(7.0),
                        Some(800.0),
                        Some(801.0),
                        Some(10.0),
                        Some(11.0),
                    ]
                };
                Arc::new(Float32Array::from(values))
            }
        };
        for ansi_mode in [true, false] {
            let config = Arc::new(crate::config::PlanConfig {
                ansi_mode,
                ..Default::default()
            });
            for left_double in [false, true] {
                for right_double in [false, true] {
                    for (left_layout, right_layout) in [(0, 0), (0, 1), (3, 2), (4, 3), (2, 4)] {
                        let inputs = [
                            (left_double, true, left_layout),
                            (right_double, false, right_layout),
                        ]
                        .map(|(double, left, layout)| {
                            let values = make_values(double, left);
                            let element = Arc::new(
                                Field::new_list_field(values.data_type().clone(), true)
                                    .with_metadata([("origin".into(), "float-bits".into())].into()),
                            );
                            let list = ListArray::try_new(
                                element.clone(),
                                OffsetBuffer::from_lengths([2; 5]),
                                values,
                                left.then(|| NullBuffer::from(vec![true, true, true, false, true])),
                            )?;
                            let storage = match layout {
                                0 => DataType::List(element),
                                1 => DataType::LargeList(element),
                                2 => DataType::FixedSizeList(element, 2),
                                3 => DataType::ListView(element),
                                _ => DataType::LargeListView(element),
                            };
                            arrow::compute::cast(&list, &storage)
                        })
                        .into_iter()
                        .collect::<Result<Vec<_>, _>>()?;
                        for (offset, len) in [(0, 5), (1, 3), (1, 0)] {
                            let schema = Arc::new(Schema::new(vec![
                                Field::new("left", inputs[0].data_type().clone(), true),
                                Field::new("right", inputs[1].data_type().clone(), false),
                            ]));
                            let batch = RecordBatch::try_new(
                                schema.clone(),
                                inputs
                                    .iter()
                                    .map(|input| input.slice(offset, len))
                                    .collect(),
                            )?;
                            let schema = Arc::new(DFSchema::try_from(schema)?);
                            for arguments in [
                                vec![col("left"), col("right")],
                                vec![col("right"), col("left")],
                            ] {
                                let expression = arrays_overlap(ScalarFunctionInput {
                                    arguments,
                                    function_context: FunctionContextInput {
                                        argument_display_names: &[],
                                        plan_config: &config,
                                        session_context: &session,
                                        schema: &schema,
                                    },
                                })?;
                                let (_, field) = expression.to_field(&schema)?;
                                assert_eq!(field.data_type(), &DataType::Boolean);
                                assert!(field.is_nullable());
                                assert!(field.metadata().is_empty());
                                let actual = session
                                    .create_physical_expr(expression, &schema)?
                                    .evaluate(&batch)?
                                    .into_array(len)?;
                                actual.to_data().validate_full()?;
                                assert_eq!(
                                    actual.as_boolean().iter().collect::<Vec<_>>(),
                                    [Some(true), Some(true), None, None, Some(false)]
                                        [offset..offset + len]
                                );
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn arrays_overlap_preserves_null_results_across_list_storage_and_slices() -> PlanResult<()> {
        use crate::function::common::FunctionContextInput;
        use arrow::array::{Array, ArrayRef, AsArray};
        use arrow::datatypes::Schema;

        let session = SessionContext::new();
        let left: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1), Some(2)]),
            Some(vec![None, Some(2)]),
            Some(vec![Some(3), Some(5)]),
            None,
        ]));
        let right: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1), Some(4)]),
            Some(vec![Some(3), Some(4)]),
            Some(vec![Some(4), Some(6)]),
            Some(vec![Some(4), Some(6)]),
        ]));
        let element = Arc::new(
            Field::new_list_field(DataType::Int32, true)
                .with_metadata([("origin".into(), "overlap-element".into())].into()),
        );
        for ansi_mode in [true, false] {
            let config = Arc::new(crate::config::PlanConfig {
                ansi_mode,
                ..Default::default()
            });
            for storage in [
                DataType::List(element.clone()),
                DataType::LargeList(element.clone()),
                DataType::FixedSizeList(element.clone(), 2),
                DataType::ListView(element.clone()),
                DataType::LargeListView(element.clone()),
            ] {
                let inputs = [left.clone(), right.clone()]
                    .map(|input| arrow::compute::cast(input.as_ref(), &storage))
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()?;
                for (offset, len) in [(0, 4), (1, 2), (1, 0)] {
                    let schema = Arc::new(Schema::new(vec![
                        Field::new("left", storage.clone(), true)
                            .with_metadata([("source".into(), "left".into())].into()),
                        Field::new("right", storage.clone(), false),
                    ]));
                    let batch = RecordBatch::try_new(
                        schema.clone(),
                        inputs
                            .iter()
                            .map(|input| input.slice(offset, len))
                            .collect(),
                    )?;
                    for input in batch.columns() {
                        input.to_data().validate_full()?;
                    }
                    let schema = Arc::new(DFSchema::try_from(schema)?);
                    for arguments in [
                        vec![col("left"), col("right")],
                        vec![col("right"), col("left")],
                    ] {
                        let expression = arrays_overlap(ScalarFunctionInput {
                            arguments,
                            function_context: FunctionContextInput {
                                argument_display_names: &[],
                                plan_config: &config,
                                session_context: &session,
                                schema: &schema,
                            },
                        })?;
                        let (_, field) = expression.to_field(&schema)?;
                        assert_eq!(field.data_type(), &DataType::Boolean);
                        assert!(field.is_nullable());
                        assert!(field.metadata().is_empty());
                        let physical = session.create_physical_expr(expression, &schema)?;
                        let physical_field = physical.return_field(schema.inner())?;
                        assert_eq!(physical_field.data_type(), &DataType::Boolean);
                        assert!(physical_field.is_nullable());
                        assert!(physical_field.metadata().is_empty());
                        let result = physical.evaluate(&batch)?.into_array(len)?;
                        result.to_data().validate_full()?;
                        assert_eq!(
                            result.as_boolean().iter().collect::<Vec<_>>(),
                            [Some(true), None, Some(false), None][offset..offset + len]
                        );
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn bigint_arrays_overlap_matches_the_case_path() -> PlanResult<()> {
        use crate::function::common::FunctionContextInput;
        use arrow::array::{ArrayRef, GenericListArray};
        use arrow::datatypes::{Int64Type, Schema};

        let session = SessionContext::new();
        let rows = [
            (None, Some(vec![Some(1)]), None),
            (Some(vec![]), Some(vec![None]), Some(false)),
            (Some(vec![None]), Some(vec![]), Some(false)),
            (Some(vec![None, Some(1)]), Some(vec![Some(1)]), Some(true)),
            (Some(vec![None, Some(1)]), Some(vec![Some(2)]), None),
            (Some(vec![None]), Some(vec![None]), None),
            (
                Some(vec![Some(i64::MIN)]),
                Some(vec![Some(i64::MAX)]),
                Some(false),
            ),
            (Some(vec![Some(1)]), None, None),
            (
                Some((0..17).map(Some).collect()),
                Some((17..38).map(Some).chain([None]).collect()),
                None,
            ),
            (
                Some((0..22).map(Some).collect()),
                Some((21..38).map(Some).collect()),
                Some(true),
            ),
        ];
        let make_input = |wide: bool, column: usize| -> ArrayRef {
            let values = rows.iter().map(|(left, right, _)| {
                if column == 0 {
                    left.clone()
                } else {
                    right.clone()
                }
            });
            if wide {
                Arc::new(GenericListArray::<i64>::from_iter_primitive::<
                    Int64Type,
                    _,
                    _,
                >(values))
            } else {
                Arc::new(GenericListArray::<i32>::from_iter_primitive::<
                    Int64Type,
                    _,
                    _,
                >(values))
            }
        };
        for wide in [false, true] {
            let columns = [make_input(wide, 0), make_input(wide, 1)];
            let input_schema = Arc::new(Schema::new(vec![
                Field::new("left", columns[0].data_type().clone(), true),
                Field::new("right", columns[1].data_type().clone(), true),
            ]));
            let schema = Arc::new(DFSchema::try_from(input_schema.clone())?);
            for ansi_mode in [false, true] {
                let config = Arc::new(crate::config::PlanConfig {
                    ansi_mode,
                    ..Default::default()
                });
                let expression = |left| {
                    arrays_overlap(ScalarFunctionInput {
                        arguments: vec![left, col("right")],
                        function_context: FunctionContextInput {
                            argument_display_names: &[],
                            plan_config: &config,
                            session_context: &session,
                            schema: &schema,
                        },
                    })
                };
                let typed = expression(col("left"))?;
                let legacy = expression(col("left").alias("legacy_left"))?;
                assert!(typed.to_string().contains("spark_bigint_arrays_overlap"));
                assert!(legacy.to_string().contains("CASE"));
                let typed = session.create_physical_expr(typed, &schema)?;
                let legacy = session.create_physical_expr(legacy, &schema)?;
                for (start, len) in [(0, rows.len()), (1, rows.len() - 2), (0, 0)] {
                    let batch = RecordBatch::try_new(
                        input_schema.clone(),
                        columns
                            .iter()
                            .map(|array| array.slice(start, len))
                            .collect(),
                    )?;
                    let values = |expression: &dyn datafusion::physical_expr::PhysicalExpr| -> PlanResult<Vec<Option<bool>>> {
                        let output = expression.evaluate(&batch)?.into_array(len)?;
                        assert_eq!(output.data_type(), &DataType::Boolean);
                        Ok(output.as_boolean().iter().collect())
                    };
                    let expected = rows[start..start + len]
                        .iter()
                        .map(|row| row.2)
                        .collect::<Vec<_>>();
                    assert_eq!(values(typed.as_ref())?, expected);
                    assert_eq!(values(legacy.as_ref())?, expected);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn flatten_inner_bitmap_matches_the_membership_probe() -> PlanResult<()> {
        use crate::function::common::FunctionContextInput;
        use arrow::array::{ArrayRef, GenericListArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use arrow::datatypes::{Int64Type, Schema};

        let session = SessionContext::new();
        let children = [
            None,
            Some(vec![None, Some(7)]),
            None,
            Some(vec![]),
            Some(vec![Some(3)]),
        ];
        let without_nulls = children.clone().map(|row| Some(row.unwrap_or_default()));
        let inner_lists: [ArrayRef; 3] = [
            Arc::new(GenericListArray::<i32>::from_iter_primitive::<
                Int64Type,
                _,
                _,
            >(children.clone())),
            Arc::new(GenericListArray::<i64>::from_iter_primitive::<
                Int64Type,
                _,
                _,
            >(children)),
            Arc::new(GenericListArray::<i32>::from_iter_primitive::<
                Int64Type,
                _,
                _,
            >(without_nulls)),
        ];
        for inner in inner_lists {
            let field = Arc::new(Field::new("inner", inner.data_type().clone(), true));
            let parents = NullBuffer::from(vec![false, true, true, true, true]);
            let outer_lists: [ArrayRef; 2] = [
                Arc::new(GenericListArray::<i32>::try_new(
                    field.clone(),
                    OffsetBuffer::new(vec![0_i32, 1, 1, 2, 4, 5].into()),
                    inner.clone(),
                    Some(parents.clone()),
                )?),
                Arc::new(GenericListArray::<i64>::try_new(
                    field,
                    OffsetBuffer::new(vec![0_i64, 1, 1, 2, 4, 5].into()),
                    inner,
                    Some(parents),
                )?),
            ];
            for outer in outer_lists {
                let input_schema = Arc::new(Schema::new(vec![Field::new(
                    "nested",
                    outer.data_type().clone(),
                    true,
                )]));
                let schema = Arc::new(DFSchema::try_from(input_schema.clone())?);
                for ansi_mode in [false, true] {
                    let config = Arc::new(crate::config::PlanConfig {
                        ansi_mode,
                        ..Default::default()
                    });
                    let expression = |array| {
                        flatten(ScalarFunctionInput {
                            arguments: vec![array],
                            function_context: FunctionContextInput {
                                argument_display_names: &[],
                                plan_config: &config,
                                session_context: &session,
                                schema: &schema,
                            },
                        })
                    };
                    let bitmap = expression(col("nested"))?;
                    let membership = expression(col("nested").alias("legacy_nested"))?;
                    assert!(bitmap.to_string().contains("spark_has_null_inner_array"));
                    assert!(membership.to_string().contains("array_has_any"));
                    let bitmap = session.create_physical_expr(bitmap, &schema)?;
                    let membership = session.create_physical_expr(membership, &schema)?;
                    let bitmap_field = bitmap.return_field(schema.inner())?;
                    let membership_field = membership.return_field(schema.inner())?;
                    assert_eq!(bitmap_field.data_type(), membership_field.data_type());
                    assert_eq!(bitmap_field.is_nullable(), membership_field.is_nullable());
                    for (offset, len) in [(0, outer.len()), (1, outer.len() - 1), (0, 0)] {
                        let batch = RecordBatch::try_new(
                            input_schema.clone(),
                            vec![outer.slice(offset, len)],
                        )?;
                        let actual = bitmap.evaluate(&batch)?.into_array(len)?;
                        let expected = membership.evaluate(&batch)?.into_array(len)?;
                        actual.to_data().validate_full()?;
                        assert_eq!(actual.to_data(), expected.to_data(), "ANSI {ansi_mode}");
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn flatten_preserves_membership_failure_for_nested_map_values() -> PlanResult<()> {
        use crate::function::common::FunctionContextInput;
        use arrow::array::{ArrayRef, Int64Builder, ListArray, MapBuilder, StringBuilder};
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::Schema;

        let mut map = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        map.keys().append_value("key");
        map.values().append_value(7);
        map.append(true)?;
        let maps: ArrayRef = Arc::new(map.finish());
        let map_lists: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(maps.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 1].into()),
            maps,
            None,
        )?);
        let outer: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(map_lists.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 1].into()),
            map_lists,
            None,
        )?);
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "nested",
            outer.data_type().clone(),
            true,
        )]));
        let schema = Arc::new(DFSchema::try_from(input_schema.clone())?);
        let batch = RecordBatch::try_new(input_schema, vec![outer])?;
        let session = SessionContext::new();
        for ansi_mode in [false, true] {
            let config = Arc::new(crate::config::PlanConfig {
                ansi_mode,
                ..Default::default()
            });
            let evaluate = |array| -> PlanResult<_> {
                let expression = flatten(ScalarFunctionInput {
                    arguments: vec![array],
                    function_context: FunctionContextInput {
                        argument_display_names: &[],
                        plan_config: &config,
                        session_context: &session,
                        schema: &schema,
                    },
                })?;
                Ok(session
                    .create_physical_expr(expression, &schema)?
                    .evaluate(&batch))
            };
            let direct = evaluate(col("nested"))?.expect_err("Map stays on the membership path");
            let original = evaluate(col("nested").alias("legacy_nested"))?
                .expect_err("the generic membership probe cannot encode a Map");
            assert_eq!(
                direct.find_root().to_string(),
                original.find_root().to_string()
            );
        }
        Ok(())
    }

    #[test]
    fn flatten_keeps_element_fields_across_list_storage_and_slices() -> PlanResult<()> {
        use crate::function::common::FunctionContextInput;
        use arrow::array::{Array, ArrayRef, AsArray, Int32Array};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use arrow::datatypes::{Field, Schema};

        let session = SessionContext::new();
        let config = Arc::new(crate::config::PlanConfig::default());
        for element_nullable in [false, true] {
            for inner_nullable in [false, true] {
                for outer_nullable in [false, true] {
                    let element = Arc::new(
                        Field::new("element", DataType::Int32, element_nullable)
                            .with_metadata([("origin".into(), "flatten-leaf".into())].into()),
                    );
                    let values: ArrayRef = Arc::new(Int32Array::from(vec![
                        Some(1),
                        if element_nullable { None } else { Some(2) },
                        Some(3),
                        Some(4),
                    ]));
                    let inner: ArrayRef = Arc::new(ListArray::try_new(
                        element.clone(),
                        OffsetBuffer::from_lengths([1; 4]),
                        values,
                        inner_nullable.then(|| NullBuffer::from(vec![true, false, true, true])),
                    )?);
                    let inner_field = Arc::new(Field::new(
                        "inner",
                        inner.data_type().clone(),
                        inner_nullable,
                    ));
                    let outer: ArrayRef = Arc::new(ListArray::try_new(
                        inner_field.clone(),
                        OffsetBuffer::from_lengths([2; 2]),
                        inner,
                        outer_nullable.then(|| NullBuffer::from(vec![true, false])),
                    )?);
                    for storage in [
                        DataType::List(inner_field.clone()),
                        DataType::LargeList(inner_field.clone()),
                        DataType::FixedSizeList(inner_field.clone(), 2),
                        DataType::ListView(inner_field.clone()),
                        DataType::LargeListView(inner_field.clone()),
                    ] {
                        let input = arrow::compute::cast(outer.as_ref(), &storage)?;
                        for (offset, len) in [(0, 2), (1, 1), (1, 0)] {
                            let schema = Arc::new(Schema::new(vec![Field::new(
                                "items",
                                storage.clone(),
                                outer_nullable,
                            )]));
                            let batch = RecordBatch::try_new(
                                schema.clone(),
                                vec![input.slice(offset, len)],
                            )?;
                            let schema = Arc::new(DFSchema::try_from(schema)?);
                            let expression = flatten(ScalarFunctionInput {
                                arguments: vec![col("items")],
                                function_context: FunctionContextInput {
                                    argument_display_names: &[],
                                    plan_config: &config,
                                    session_context: &session,
                                    schema: &schema,
                                },
                            })?;
                            let output_type = if matches!(
                                storage,
                                DataType::LargeList(_) | DataType::LargeListView(_)
                            ) {
                                DataType::LargeList(element.clone())
                            } else {
                                DataType::List(element.clone())
                            };
                            let (_, field) = expression.to_field(&schema)?;
                            assert_eq!(field.data_type(), &output_type);
                            assert_eq!(field.is_nullable(), outer_nullable || inner_nullable);
                            let physical = session.create_physical_expr(expression, &schema)?;
                            assert_eq!(
                                physical.return_field(schema.inner())?.data_type(),
                                &output_type
                            );
                            let result = physical.evaluate(&batch)?.into_array(len)?;
                            result.to_data().validate_full()?;
                            assert_eq!(result.data_type(), &output_type);
                            for row in 0..len {
                                let source_row = offset + row;
                                assert_eq!(
                                    result.is_null(row),
                                    if source_row == 0 {
                                        inner_nullable
                                    } else {
                                        outer_nullable
                                    }
                                );
                                if result.is_valid(row) {
                                    let values = match result.data_type() {
                                        DataType::List(_) => result.as_list::<i32>().value(row),
                                        _ => result.as_list::<i64>().value(row),
                                    };
                                    let actual =
                                        values.as_any().downcast_ref::<Int32Array>().ok_or_else(
                                            || PlanError::internal("expected flattened integers"),
                                        )?;
                                    assert_eq!(
                                        actual.iter().collect::<Vec<_>>(),
                                        if source_row == 0 {
                                            vec![
                                                Some(1),
                                                if element_nullable { None } else { Some(2) },
                                            ]
                                        } else {
                                            vec![Some(3), Some(4)]
                                        }
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn slice_parameter_error_identity_is_exact() {
        for message in [SparkArraySlice::START_ERROR, SparkArraySlice::LENGTH_ERROR] {
            assert!(SparkArraySlice::is_parameter_error(
                &DataFusionError::Execution(message.into(),)
            ));
            for error in [
                DataFusionError::Plan(message.into()),
                DataFusionError::Execution(format!("{message} from another function")),
                DataFusionError::Execution(format!("other error: {message}")),
            ] {
                assert!(!SparkArraySlice::is_parameter_error(&error));
            }
        }
    }

    #[test]
    fn slice_coordinate_spans_preserve_list_layouts_and_fields() -> PlanResult<()> {
        use arrow::array::{ArrayRef, Int32Array};
        use arrow::buffer::OffsetBuffer;

        let session = SessionContext::new();
        for nullable in [false, true] {
            let element = Arc::new(
                Field::new("kept_element", DataType::Int32, nullable)
                    .with_metadata([("source".into(), "coordinate-test".into())].into()),
            );
            let input = ListArray::try_new(
                element.clone(),
                OffsetBuffer::from_lengths([4]),
                Arc::new(Int32Array::from(vec![1, 2, 2, 3])),
                None,
            )?;
            for storage in [
                DataType::List(element.clone()),
                DataType::LargeList(element.clone()),
                DataType::ListView(element.clone()),
                DataType::LargeListView(element.clone()),
            ] {
                let array = arrow::compute::cast(&input, &storage)?;
                let batch = RecordBatch::try_from_iter([("a", array)])?;
                let schema = Arc::new(DFSchema::try_from(batch.schema())?);
                for (start, length, expected) in [
                    (-2_i64, 3_i64, vec![2, 3]),
                    (i64::from(i32::MIN), 0, vec![]),
                    (4, i64::from(i32::MAX), vec![3]),
                ] {
                    let expression = slice_expr(col("a"), lit(start), lit(length), &schema)?;
                    let physical = session.create_physical_expr(expression, &schema)?;
                    let result = physical.evaluate(&batch)?.into_array(1)?;
                    result.to_data().validate_full()?;
                    assert_eq!(result.data_type(), &storage);
                    let values: ArrayRef = match &storage {
                        DataType::List(_) => result.as_list::<i32>().value(0),
                        DataType::LargeList(_) => result.as_list::<i64>().value(0),
                        DataType::ListView(_) => result.as_list_view::<i32>().value(0),
                        _ => result.as_list_view::<i64>().value(0),
                    };
                    assert_eq!(
                        values.as_primitive::<Int32Type>().values().as_ref(),
                        expected.as_slice()
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn scalar_slice_coordinates_match_row_coordinates() -> PlanResult<()> {
        use arrow::array::ArrayRef;
        use arrow::buffer::{NullBuffer, OffsetBuffer};

        let session = SessionContext::new();
        for nullable in [false, true] {
            let element = Arc::new(
                Field::new("kept_element", DataType::Int64, nullable)
                    .with_metadata([("source".into(), "scalar-coordinates".into())].into()),
            );
            let input = ListArray::try_new(
                element.clone(),
                OffsetBuffer::from_lengths([1, 4, 2, 0, 1, 1]),
                Arc::new(Int64Array::from(vec![
                    Some(0),
                    Some(1),
                    (!nullable).then_some(2),
                    Some(3),
                    Some(4),
                    Some(5),
                    Some(6),
                    Some(7),
                    Some(8),
                ])),
                Some(NullBuffer::from(vec![true, true, false, true, true, true])),
            )?;
            for storage in [
                DataType::List(element.clone()),
                DataType::LargeList(element.clone()),
            ] {
                let input = arrow::compute::cast(&input.slice(1, 4), &storage)?;
                for array in [input.clone(), input.slice(0, 0)] {
                    for (start, length) in [
                        (1_i64, 2_i64),
                        (2, 2),
                        (5, 1),
                        (i64::from(i32::MAX), 1),
                        (1, i64::from(i32::MAX)),
                        (2, i64::from(i32::MAX)),
                        (i64::MAX, 2),
                        (1, 0),
                        (-2, 3),
                    ] {
                        let rows = array.len();
                        let batch = RecordBatch::try_from_iter([
                            ("a", array.clone()),
                            (
                                "start",
                                Arc::new(Int64Array::from_value(start, rows)) as ArrayRef,
                            ),
                            (
                                "length",
                                Arc::new(Int64Array::from_value(length, rows)) as ArrayRef,
                            ),
                        ])?;
                        let schema = Arc::new(DFSchema::try_from(batch.schema())?);
                        let scalar = slice_expr(col("a"), lit(start), lit(length), &schema)?;
                        let dynamic = slice_expr(col("a"), col("start"), col("length"), &schema)?;
                        let evaluate = |expr| {
                            session
                                .create_physical_expr(expr, &schema)?
                                .evaluate(&batch)?
                                .into_array(rows)
                        };
                        let actual = evaluate(scalar)?;
                        let expected = evaluate(dynamic)?;
                        actual.to_data().validate_full()?;
                        assert_eq!(actual.data_type(), &storage);
                        assert_eq!(actual.as_ref(), expected.as_ref(), "{start}, {length}");
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn slice_nested_constants_preserve_fields_and_interpreted_bounds() -> PlanResult<()> {
        use arrow::array::{ArrayRef, Int32Array, StructArray};
        use arrow::buffer::OffsetBuffer;
        use datafusion::optimizer::simplify_expressions::ExprSimplifier;

        let schema = Arc::new(DFSchema::empty());
        let primitive: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 2, 3]));
        let children = vec![
            Field::new("required_value", DataType::Int32, false)
                .with_metadata([("source".into(), "constant-required-child".into())].into()),
            Field::new("optional_value", DataType::Int32, true)
                .with_metadata([("source".into(), "constant-optional-child".into())].into()),
        ];
        let struct_values: ArrayRef = Arc::new(StructArray::try_new(
            children.into(),
            vec![
                primitive.clone(),
                Arc::new(Int32Array::from(vec![Some(1), None, Some(2), Some(3)])),
            ],
            None,
        )?);
        for (element_nullable, values) in [
            (false, primitive.clone()),
            (true, primitive),
            (false, struct_values.clone()),
            (true, struct_values),
        ] {
            let element = Arc::new(
                Field::new("kept_element", values.data_type().clone(), element_nullable)
                    .with_metadata([("source".into(), "constant-coordinate-test".into())].into()),
            );
            let input = ListArray::try_new(
                element.clone(),
                OffsetBuffer::from_lengths([4]),
                values,
                None,
            )?;
            for storage in [
                DataType::List(element.clone()),
                DataType::LargeList(element.clone()),
            ] {
                let input = arrow::compute::cast(&input, &storage)?;
                let literal = match &storage {
                    DataType::List(_) => {
                        ScalarValue::List(Arc::new(input.as_list::<i32>().clone()))
                    }
                    _ => ScalarValue::LargeList(Arc::new(input.as_list::<i64>().clone())),
                };
                assert_eq!(literal.data_type(), storage);
                literal.to_array()?.to_data().validate_full()?;
                let inner = slice_expr(lit(literal), lit(-2_i64), lit(3_i64), &schema)?;
                let outer = slice_expr(inner, lit(-1_i64), lit(i64::from(i32::MAX)), &schema)?;
                let info = SimplifyContext::builder()
                    .with_schema(schema.clone())
                    .build();
                let simplifier = ExprSimplifier::new(info);
                let coerced = simplifier.coerce(outer, schema.as_ref())?;
                let prepared = simplifier.simplify(coerced)?;
                let expr::Expr::Literal(value, _) = prepared else {
                    return Err(PlanError::internal("nested literal SLICE was not folded"));
                };
                assert_eq!(value.data_type(), storage);
                let result = value.to_array()?;
                result.to_data().validate_full()?;
                let values = match result.data_type() {
                    DataType::List(_) => result.as_list::<i32>().value(0),
                    _ => result.as_list::<i64>().value(0),
                };
                assert!(values.is_empty());
            }
        }
        Ok(())
    }

    #[test]
    fn slice_common_valid_typed_literals_preserve_complete_fields() -> PlanResult<()> {
        use arrow::array::{ArrayRef, Int32Array, LargeListArray, StructArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use datafusion::optimizer::simplify_expressions::ExprSimplifier;

        let schema = Arc::new(DFSchema::empty());
        let info = SimplifyContext::builder()
            .with_schema(schema.clone())
            .build();
        let simplifier = ExprSimplifier::new(info);
        for nullable in [false, true] {
            let primitive: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 2, 3]));
            let nested_element = Arc::new(
                Field::new("nested_value", DataType::Int32, false)
                    .with_metadata([("source".into(), "nested-coordinate-test".into())].into()),
            );
            let nested: ArrayRef = Arc::new(ListArray::try_new(
                nested_element,
                OffsetBuffer::from_lengths([2, 0, 1, 1]),
                primitive.clone(),
                nullable.then(|| NullBuffer::from(vec![true, false, true, true])),
            )?);
            let struct_values = StructArray::try_new(
                vec![
                    Field::new("required_value", DataType::Int32, false).with_metadata(
                        [("source".into(), "constant-required-child".into())].into(),
                    ),
                    Field::new("optional_value", DataType::Int32, true).with_metadata(
                        [("source".into(), "constant-optional-child".into())].into(),
                    ),
                ]
                .into(),
                vec![
                    primitive.clone(),
                    Arc::new(Int32Array::from(vec![Some(1), None, Some(2), Some(3)])),
                ],
                None,
            )?;
            let mut children = vec![
                primitive,
                nested,
                Arc::new(struct_values.clone()) as ArrayRef,
            ];
            if nullable {
                children.push(Arc::new(StructArray::try_new(
                    struct_values.fields().clone(),
                    struct_values.columns().to_vec(),
                    Some(NullBuffer::from(vec![true, false, true, true])),
                )?));
            }
            for values in children {
                let element = Arc::new(
                    Field::new("kept_element", values.data_type().clone(), nullable).with_metadata(
                        [("source".into(), "constant-coordinate-test".into())].into(),
                    ),
                );
                for large in [false, true] {
                    let storage = if large {
                        DataType::LargeList(element.clone())
                    } else {
                        DataType::List(element.clone())
                    };
                    for empty_input in [false, true] {
                        let values = if empty_input {
                            values.slice(0, 0)
                        } else {
                            values.clone()
                        };
                        let literal = if large {
                            ScalarValue::LargeList(Arc::new(LargeListArray::try_new(
                                element.clone(),
                                OffsetBuffer::from_lengths([values.len()]),
                                values.clone(),
                                None,
                            )?))
                        } else {
                            ScalarValue::List(Arc::new(ListArray::try_new(
                                element.clone(),
                                OffsetBuffer::from_lengths([values.len()]),
                                values.clone(),
                                None,
                            )?))
                        };
                        assert_eq!(literal.data_type(), storage);
                        literal.to_array()?.to_data().validate_full()?;
                        for (start, length, expected_offset, expected_length) in [
                            (1_i64, 1_i64, 0, usize::from(!empty_input)),
                            (2, 1, usize::from(!empty_input), usize::from(!empty_input)),
                            (1, 0, 0, 0),
                            (9, 1, 0, 0),
                        ] {
                            let inner =
                                slice_expr(lit(literal.clone()), lit(start), lit(length), &schema)?;
                            let outer = slice_expr(inner.clone(), lit(1_i64), lit(1_i64), &schema)?;
                            for expression in [inner, outer] {
                                let coerced = simplifier.coerce(expression, schema.as_ref())?;
                                assert_eq!(coerced.get_type(schema.as_ref())?, storage);
                                let evaluated = LiteralEvaluator::new().evaluate(&coerced)?;
                                let prepared = simplifier.simplify(coerced)?;
                                let expr::Expr::Literal(folded, _) = prepared else {
                                    return Err(PlanError::internal(
                                        "typed literal SLICE was not folded",
                                    ));
                                };
                                for value in [evaluated, folded] {
                                    assert_eq!(value.data_type(), storage);
                                    assert!(!value.is_null());
                                    let result = value.to_array()?;
                                    result.to_data().validate_full()?;
                                    assert_eq!(result.len(), 1);
                                    let result = if large {
                                        result.as_list::<i64>().value(0)
                                    } else {
                                        result.as_list::<i32>().value(0)
                                    };
                                    assert_eq!(
                                        result.as_ref(),
                                        values.slice(expected_offset, expected_length).as_ref(),
                                    );
                                }
                            }
                        }
                        for (array, start, length) in [
                            (ScalarValue::try_new_null(&storage)?, lit(1_i64), lit(1_i64)),
                            (literal.clone(), lit(ScalarValue::Int64(None)), lit(1_i64)),
                            (literal.clone(), lit(1_i64), lit(ScalarValue::Int64(None))),
                        ] {
                            let inner = slice_expr(lit(array), start, length, &schema)?;
                            let outer = slice_expr(inner.clone(), lit(1_i64), lit(1_i64), &schema)?;
                            for expression in [inner, outer] {
                                let coerced = simplifier.coerce(expression, schema.as_ref())?;
                                let evaluated = LiteralEvaluator::new().evaluate(&coerced)?;
                                let prepared = simplifier.simplify(coerced)?;
                                let expr::Expr::Literal(folded, _) = prepared else {
                                    return Err(PlanError::internal(
                                        "NULL literal SLICE was not folded",
                                    ));
                                };
                                for value in [evaluated, folded] {
                                    assert_eq!(value.data_type(), storage);
                                    assert!(value.is_null());
                                    value.to_array()?.to_data().validate_full()?;
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn slice_opaque_runtime_scalars_keep_generated_bounds() -> PlanResult<()> {
        use arrow::array::RecordBatchOptions;
        use datafusion::optimizer::simplify_expressions::ExprSimplifier;
        use std::sync::LazyLock;

        #[derive(Debug, PartialEq, Eq, Hash)]
        struct RuntimeSliceOperand;

        impl ScalarUDFImpl for RuntimeSliceOperand {
            fn name(&self) -> &str {
                "runtime_slice_operand"
            }

            fn signature(&self) -> &Signature {
                static SIGNATURE: LazyLock<Signature> =
                    LazyLock::new(|| Signature::any(1, Volatility::Immutable));
                &SIGNATURE
            }

            fn supports_constant_folding(&self) -> bool {
                false
            }

            fn return_type(&self, args: &[DataType]) -> datafusion_common::Result<DataType> {
                Ok(args[0].clone())
            }

            fn invoke_with_args(
                &self,
                args: ScalarFunctionArgs,
            ) -> datafusion_common::Result<ColumnarValue> {
                assert!(matches!(args.args[0], ColumnarValue::Scalar(_)));
                Ok(args.args[0].clone())
            }
        }

        let schema = Arc::new(DFSchema::empty());
        let batch = RecordBatch::try_new_with_options(
            schema.inner().clone(),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(32)),
        )?;
        let session = SessionContext::new();
        let opaque = ScalarUDF::from(RuntimeSliceOperand);
        for start in [4_i64, -1_i64] {
            for operand in 0..3 {
                let mut arguments = [
                    lit(ScalarValue::List(ScalarValue::new_list(
                        &[1_i32.into(), 2_i32.into(), 2_i32.into(), 3_i32.into()],
                        &DataType::Int32,
                        false,
                    ))),
                    lit(start),
                    lit(i64::from(i32::MAX)),
                ];
                arguments[operand] = opaque.call(vec![arguments[operand].clone()]);
                let [array, start, length] = arguments;
                let expression = slice_expr(array, start, length, &schema)?;
                let info = SimplifyContext::builder()
                    .with_schema(schema.clone())
                    .build();
                let prepared = ExprSimplifier::new(info).simplify(expression)?;
                let physical = session.create_physical_expr(prepared, &schema)?;
                let value = physical.evaluate(&batch)?;
                assert!(matches!(&value, ColumnarValue::Scalar(_)));
                let result = value.to_array(1)?;
                result.to_data().validate_full()?;
                assert_eq!(
                    result
                        .as_list::<i32>()
                        .value(0)
                        .as_primitive::<Int32Type>()
                        .values(),
                    &[3]
                );
            }
        }
        Ok(())
    }

    #[test]
    fn slice_null_selection_preserves_storage_and_evaluates_active_rows_once() -> PlanResult<()> {
        use arrow::array::{ArrayRef, AsArray, Int32Array};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use std::sync::{LazyLock, Mutex};

        static CALLS: Mutex<Vec<(&'static str, i32)>> = Mutex::new(Vec::new());

        #[derive(Debug, PartialEq, Eq, Hash)]
        struct SliceOperand {
            name: &'static str,
            volatile: bool,
            fail: bool,
        }

        impl ScalarUDFImpl for SliceOperand {
            fn name(&self) -> &str {
                self.name
            }

            fn signature(&self) -> &Signature {
                static IMMUTABLE: LazyLock<Signature> =
                    LazyLock::new(|| Signature::any(2, Volatility::Immutable));
                static VOLATILE: LazyLock<Signature> =
                    LazyLock::new(|| Signature::any(2, Volatility::Volatile));
                if self.volatile { &VOLATILE } else { &IMMUTABLE }
            }

            fn supports_constant_folding(&self) -> bool {
                false
            }

            fn return_type(&self, args: &[DataType]) -> datafusion_common::Result<DataType> {
                Ok(args[0].clone())
            }

            fn return_field_from_args(
                &self,
                args: ReturnFieldArgs,
            ) -> datafusion_common::Result<FieldRef> {
                Ok(args.arg_fields[0].clone())
            }

            fn invoke_with_args(
                &self,
                args: ScalarFunctionArgs,
            ) -> datafusion_common::Result<ColumnarValue> {
                let keys = args.args[1].to_array(args.number_rows)?;
                let keys = keys.as_primitive::<Int32Type>();
                let mut calls = CALLS.lock().map_err(|_| {
                    datafusion_common::internal_datafusion_err!("SLICE callback lock poisoned")
                })?;
                calls.extend(keys.values().iter().map(|key| (self.name, *key)));
                if self.fail {
                    return exec_err!("SLICE length callback failed");
                }
                Ok(args.args[0].clone())
            }
        }

        let take_calls = || -> PlanResult<Vec<(&'static str, i32)>> {
            Ok(std::mem::take(&mut *CALLS.lock().map_err(|_| {
                datafusion_common::internal_datafusion_err!("SLICE callback lock poisoned")
            })?))
        };
        for element_nullable in [false, true] {
            let element = Arc::new(
                Field::new("kept_element", DataType::Int32, element_nullable)
                    .with_metadata([("tag".into(), "kept".into())].into()),
            );
            let array: ArrayRef = Arc::new(ListArray::try_new(
                element,
                OffsetBuffer::from_lengths([2; 9]),
                Arc::new(Int32Array::from([10, 11].repeat(9))),
                Some(NullBuffer::from(vec![
                    true, false, true, true, true, false, true, true, true,
                ])),
            )?);
            let data_type = array.data_type().clone();
            let batch = RecordBatch::try_from_iter([
                ("a", array),
                (
                    "s",
                    Arc::new(Int32Array::from(vec![
                        Some(1),
                        Some(1),
                        None,
                        Some(1),
                        Some(1),
                        Some(1),
                        None,
                        Some(1),
                        Some(1),
                    ])) as _,
                ),
                (
                    "l",
                    Arc::new(Int32Array::from(vec![
                        Some(1),
                        Some(1),
                        Some(1),
                        None,
                        Some(1),
                        Some(1),
                        Some(1),
                        None,
                        Some(1),
                    ])) as _,
                ),
                (
                    "k",
                    Arc::new(Int32Array::from(vec![999, 0, 1, 2, 3, 4, 5, 6, 7])) as _,
                ),
            ])?
            .slice(1, 8);
            let schema = Arc::new(DFSchema::try_from(batch.schema())?);
            for volatile in [false, true] {
                for fail in [false, true] {
                    let operand = |name, column| {
                        ScalarUDF::from(SliceOperand {
                            name,
                            volatile,
                            fail: fail && name == "length",
                        })
                        .call(vec![col(column), col("k")])
                    };
                    let expression = slice_expr(
                        operand("array", "a"),
                        operand("start", "s"),
                        operand("length", "l"),
                        &schema,
                    )?;
                    let physical =
                        SessionContext::new().create_physical_expr(expression, schema.as_ref())?;
                    for _ in 0..2 {
                        let result = physical.evaluate(&batch);
                        assert_eq!(
                            take_calls()?,
                            [
                                (0..8).map(|key| ("array", key)).collect::<Vec<_>>(),
                                [1, 2, 3, 5, 6, 7]
                                    .into_iter()
                                    .map(|key| ("start", key))
                                    .collect(),
                                [2, 3, 6, 7]
                                    .into_iter()
                                    .map(|key| ("length", key))
                                    .collect(),
                            ]
                            .concat()
                        );
                        if fail {
                            assert!(result.is_err_and(|error| {
                                error.to_string().contains("SLICE length callback failed")
                            }));
                            continue;
                        }
                        let result = result?.into_array(8)?;
                        result.to_data().validate_full()?;
                        assert_eq!(result.data_type(), &data_type);
                        let result = result.as_list::<i32>();
                        assert_eq!(result.null_count(), 6);
                        for row in 0..8 {
                            assert_eq!(result.is_null(row), row % 4 != 3);
                            if row % 4 == 3 {
                                assert_eq!(
                                    result.value(row).as_primitive::<Int32Type>().values(),
                                    &[10]
                                );
                            }
                        }
                        if !element_nullable {
                            assert_eq!(result.value_offsets(), &[0, 0, 0, 0, 1, 1, 1, 1, 2]);
                            assert_eq!(result.values().null_count(), 0);
                        }
                    }
                    for row in [0, 3] {
                        let result = physical.evaluate(&batch.slice(row, 1));
                        let expected_calls = if row == 0 {
                            vec![("array", 0)]
                        } else {
                            vec![("array", 3), ("start", 3), ("length", 3)]
                        };
                        assert_eq!(take_calls()?, expected_calls);
                        if fail && row == 3 {
                            assert!(result.is_err());
                        } else {
                            let result = result?.into_array(1)?;
                            result.to_data().validate_full()?;
                            assert_eq!(result.data_type(), &data_type);
                            assert_eq!(result.is_null(0), row == 0);
                        }
                    }
                    let empty = physical.evaluate(&batch.slice(0, 0))?.into_array(0)?;
                    empty.to_data().validate_full()?;
                    assert_eq!(empty.data_type(), &data_type);
                    assert!(take_calls()?.is_empty());
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn slice_alias_and_cse_keep_null_frontiers() -> PlanResult<()> {
        use arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};

        let session = SessionContext::new();
        let array: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
            None,
            Some(vec![Some(10), Some(11)]),
        ]));
        session.register_batch(
            "slice_cse",
            RecordBatch::try_from_iter([
                ("a", array),
                ("text", Arc::new(StringArray::from(vec!["bad", "1"])) as _),
            ])?,
        )?;
        let native = array_slice_udf();
        assert!(!native.inner().short_circuits_on_any_null_argument());
        assert!(!native.inner().requires_row_ordered_errors());
        assert!(
            native
                .conditional_arguments(&[col("a"), lit(1), lit(1)])
                .is_none()
        );
        for alias in [false, true] {
            let slice = ScalarUDF::from(SparkArraySlice {
                native: native.clone(),
                required_elements: false,
            });
            let slice = if alias {
                slice.with_aliases(["slice_alias"])
            } else {
                slice
            };
            assert!(slice.inner().short_circuits_on_any_null_argument());
            assert!(slice.inner().requires_row_ordered_errors());
            assert!(!slice.short_circuits());
            let repeated = cast(col("text"), DataType::Int64);
            let args = vec![col("a"), repeated.clone(), repeated];
            let (eager, conditional) = slice.conditional_arguments(&args).ok_or_else(|| {
                PlanError::invalid("SLICE arguments lost their evaluation contract")
            })?;
            assert_eq!(eager, vec![&args[0]]);
            assert_eq!(conditional, vec![&args[1], &args[2]]);
            let batches = session
                .table("slice_cse")
                .await?
                .select(vec![slice.call(args).alias("r")])?
                .collect()
                .await?;
            let mut rows = Vec::new();
            for batch in batches {
                batch.column(0).to_data().validate_full()?;
                let result = batch.column(0).as_list::<i32>();
                for row in 0..result.len() {
                    rows.push(if result.is_null(row) {
                        None
                    } else {
                        Some(
                            result
                                .value(row)
                                .as_primitive::<Int32Type>()
                                .values()
                                .to_vec(),
                        )
                    });
                }
            }
            assert_eq!(rows, vec![None, Some(vec![10])]);
            let no_columns = datafusion_expr::create_udf(
                "slice_selected_length",
                vec![],
                DataType::Int64,
                Volatility::Volatile,
                Arc::new(|_| {
                    // Exactly one source row reaches this zero-column callback.
                    Ok(ColumnarValue::Array(Arc::new(Int64Array::from(vec![1]))))
                }),
            );
            let batches = session
                .table("slice_cse")
                .await?
                .select(vec![
                    slice
                        .call(vec![col("a"), lit(1_i64), no_columns.call(vec![])])
                        .alias("r"),
                ])?
                .collect()
                .await?;
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
            assert_eq!(
                batches
                    .iter()
                    .map(|batch| batch.column(0).null_count())
                    .sum::<usize>(),
                1
            );
            for batch in batches {
                batch.column(0).to_data().validate_full()?;
                let result = batch.column(0).as_list::<i32>();
                for row in 0..result.len() {
                    if !result.is_null(row) {
                        assert_eq!(
                            result.value(row).as_primitive::<Int32Type>().values(),
                            &[10]
                        );
                    }
                }
            }
            let batches = session
                .table("slice_cse")
                .await?
                .select(vec![
                    slice
                        .call(vec![
                            make_array(vec![cast(lit("bad"), DataType::Int32)]),
                            lit(ScalarValue::Int64(None)),
                            lit(1_i64),
                        ])
                        .alias("r"),
                ])?
                .collect()
                .await?;
            let mut null_rows = 0;
            for batch in batches {
                batch.column(0).to_data().validate_full()?;
                assert_eq!(batch.column(0).null_count(), batch.num_rows());
                null_rows += batch.num_rows();
            }
            assert_eq!(null_rows, 2);
        }
        Ok(())
    }

    #[test]
    fn slice_selected_coordinates_distinguish_duplicate_column_names() -> PlanResult<()> {
        use arrow::array::{ArrayRef, AsArray, Int64Array};
        use arrow::datatypes::Schema;
        use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr, expressions::Column};
        use datafusion_common::config::ConfigOptions;

        let array: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
            None,
            Some(vec![Some(10), Some(11), Some(12)]),
            Some(vec![Some(20), Some(21), Some(22)]),
        ]));
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", array.data_type().clone(), true),
            Field::new("unrelated", DataType::Int64, false),
            Field::new("coordinate", DataType::Int64, true)
                .with_metadata([("kind".into(), "start".into())].into()),
            Field::new("coordinate", DataType::Int64, false)
                .with_metadata([("kind".into(), "length".into())].into()),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                array,
                Arc::new(Int64Array::from(vec![999, 999, 999])),
                Arc::new(Int64Array::from(vec![Some(1), None, Some(2)])),
                Arc::new(Int64Array::from(vec![99, 99, 1])),
            ],
        )?;
        let args = [("a", 0), ("coordinate", 2), ("coordinate", 3)]
            .into_iter()
            .map(|(name, index)| Arc::new(Column::new(name, index)) as Arc<dyn PhysicalExpr>)
            .collect();
        let physical = ScalarFunctionExpr::try_new(
            Arc::new(ScalarUDF::from(SparkArraySlice {
                native: array_slice_udf(),
                required_elements: false,
            })),
            args,
            schema.as_ref(),
            Arc::new(ConfigOptions::default()),
        )?;
        let result = physical.evaluate(&batch)?.into_array(3)?;
        result.to_data().validate_full()?;
        let result = result.as_list::<i32>();
        assert!(result.is_null(0));
        assert!(result.is_null(1));
        assert_eq!(result.value(2).as_primitive::<Int32Type>().values(), &[21]);
        Ok(())
    }

    #[test]
    fn slice_parameter_errors_follow_row_null_masks() -> PlanResult<()> {
        use arrow::array::{Array, Int32Array};

        for (start, length, condition) in [
            (0, -1, Some("INVALID_PARAMETER_VALUE.START")),
            (1, -1, Some("INVALID_PARAMETER_VALUE.LENGTH")),
            (1, 0, None),
        ] {
            let array = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                None,
                Some(vec![Some(1)]),
                Some(vec![Some(1)]),
                Some(vec![]),
            ]);
            let batch = RecordBatch::try_from_iter([
                ("a", Arc::new(array) as _),
                (
                    "start",
                    Arc::new(Int32Array::from(vec![Some(0), None, Some(0), Some(start)])) as _,
                ),
                (
                    "length",
                    Arc::new(Int32Array::from(vec![
                        Some(-1),
                        Some(-1),
                        None,
                        Some(length),
                    ])) as _,
                ),
            ])?;
            let schema = Arc::new(DFSchema::try_from(batch.schema())?);
            let expression = slice_expr(col("a"), col("start"), col("length"), &schema)?;
            let physical =
                SessionContext::new().create_physical_expr(expression, schema.as_ref())?;
            let result = physical.evaluate(&batch);
            if let Some(condition) = condition {
                assert!(
                    result.is_err_and(|error| error.to_string().contains(condition)),
                    "{condition}"
                );
            } else {
                let result = result?.into_array(4)?;
                result.to_data().validate_full()?;
                assert_eq!(result.null_count(), 3);
                assert!(!result.is_null(3));
            }
        }
        Ok(())
    }

    #[test]
    fn slice_cleans_hidden_null_children_only_for_required_elements() -> PlanResult<()> {
        use arrow::array::{Array, ArrayRef, AsArray, Int32Array, LargeListArray, StructArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use arrow::datatypes::Schema;

        let primitive: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 7, 8]));
        let structured: ArrayRef = Arc::new(StructArray::try_new(
            vec![
                Field::new("required_value", DataType::Int32, false)
                    .with_metadata([("tag".into(), "required".into())].into()),
                Field::new("optional_value", DataType::Int32, true)
                    .with_metadata([("tag".into(), "optional".into())].into()),
            ]
            .into(),
            vec![
                primitive.clone(),
                Arc::new(Int32Array::from(vec![None, Some(2), Some(7), Some(8)])),
            ],
            None,
        )?);
        for values in [primitive, structured] {
            for element_nullable in [false, true] {
                for large in [false, true] {
                    let element = Arc::new(
                        Field::new("kept_element", values.data_type().clone(), element_nullable)
                            .with_metadata([("tag".into(), "kept".into())].into()),
                    );
                    let input: ArrayRef = if large {
                        Arc::new(LargeListArray::try_new(
                            element,
                            OffsetBuffer::from_lengths([2, 2]),
                            values.clone(),
                            Some(NullBuffer::from(vec![true, false])),
                        )?)
                    } else {
                        Arc::new(ListArray::try_new(
                            element,
                            OffsetBuffer::from_lengths([2, 2]),
                            values.clone(),
                            Some(NullBuffer::from(vec![true, false])),
                        )?)
                    };
                    let data_type = input.data_type().clone();
                    let batch = RecordBatch::try_new(
                        Arc::new(Schema::new(vec![Field::new("a", data_type.clone(), true)])),
                        vec![input],
                    )?;
                    let schema = Arc::new(DFSchema::try_from(batch.schema())?);
                    let expression = slice_expr(col("a"), lit(1), lit(1), &schema)?;
                    let physical =
                        SessionContext::new().create_physical_expr(expression, schema.as_ref())?;
                    let result = physical.evaluate(&batch)?.into_array(2)?;
                    result.to_data().validate_full()?;
                    assert_eq!(result.data_type(), &data_type);
                    let (first, offsets) = if large {
                        let list = result.as_list::<i64>();
                        (list.value(0), list.value_offsets().to_vec())
                    } else {
                        let list = result.as_list::<i32>();
                        (
                            list.value(0),
                            list.value_offsets()
                                .iter()
                                .map(|offset| i64::from(*offset))
                                .collect(),
                        )
                    };
                    assert_eq!(first.as_ref(), values.slice(0, 1).as_ref());
                    assert!(!result.is_null(0));
                    assert!(result.is_null(1));
                    assert_eq!(
                        offsets,
                        if element_nullable {
                            vec![0, 1, 2]
                        } else {
                            vec![0, 1, 1]
                        }
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn slice_required_elements_reject_null_struct_results() -> PlanResult<()> {
        use arrow::array::{ArrayRef, Int32Array, LargeListArray, StructArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use arrow::error::ArrowError;
        use datafusion_common::config::ConfigOptions;

        let values: ArrayRef = Arc::new(StructArray::try_new(
            vec![Field::new("value", DataType::Int32, false)].into(),
            vec![Arc::new(Int32Array::from(vec![1]))],
            Some(NullBuffer::from(vec![false])),
        )?);
        // Match signature coercion so rejection reaches the checked result cast.
        let element = Field::new_list_field(values.data_type().clone(), true);
        for large in [false, true] {
            let input: ArrayRef = if large {
                Arc::new(LargeListArray::try_new(
                    Arc::new(element.clone()),
                    OffsetBuffer::from_lengths([1]),
                    values.clone(),
                    None,
                )?)
            } else {
                Arc::new(ListArray::try_new(
                    Arc::new(element.clone()),
                    OffsetBuffer::from_lengths([1]),
                    values.clone(),
                    None,
                )?)
            };
            input.to_data().validate_full()?;
            let literal = if large {
                ScalarValue::LargeList(Arc::new(input.as_list::<i64>().clone()))
            } else {
                ScalarValue::List(Arc::new(input.as_list::<i32>().clone()))
            };
            let slice = SparkArraySlice {
                native: array_slice_udf(),
                required_elements: true,
            };
            let arg_fields = vec![
                Arc::new(Field::new("a", input.data_type().clone(), false)),
                Arc::new(Field::new("start", DataType::Int64, false)),
                Arc::new(Field::new("length", DataType::Int64, false)),
            ];
            let return_field = slice.return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[None, None, None],
            })?;
            let required = Arc::new(element.clone().with_nullable(false));
            let expected_type = if large {
                DataType::LargeList(required)
            } else {
                DataType::List(required)
            };
            assert_eq!(return_field.data_type(), &expected_type);
            assert!(!return_field.is_nullable());
            // Exercise native result validation even if an internal caller violates the guarantee.
            for operand in [ColumnarValue::Array(input), ColumnarValue::Scalar(literal)] {
                let result = slice.invoke_with_args(ScalarFunctionArgs {
                    args: vec![
                        operand,
                        ColumnarValue::Scalar(ScalarValue::Int64(Some(1))),
                        ColumnarValue::Scalar(ScalarValue::Int64(Some(1))),
                    ],
                    arg_fields: arg_fields.clone(),
                    number_rows: 1,
                    return_field: return_field.clone(),
                    config_options: Arc::new(ConfigOptions::default()),
                });
                assert!(result.is_err_and(|error| {
                    matches!(error.find_root(), DataFusionError::ArrowError(cause, _)
                        if matches!(cause.as_ref(), ArrowError::InvalidArgumentError(_)))
                }));
            }
        }
        Ok(())
    }

    #[expect(clippy::unwrap_used, clippy::panic)]
    #[test]
    fn test_slice() -> PlanResult<()> {
        let l1 = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![
            Some(1),
            Some(2),
            Some(3),
            Some(4),
            Some(5),
        ])]);
        let batch = RecordBatch::try_from_iter([("l1", Arc::new(l1) as _)])?;

        let df_schema = Arc::new(DFSchema::try_from(batch.schema())?);
        let expr = slice_expr(col("l1"), lit(2), lit(3), &df_schema)?;
        let physical_expr = SessionContext::new().create_physical_expr(expr, df_schema.as_ref())?;

        let result = physical_expr.evaluate(&batch)?;
        let result_array = match result {
            ColumnarValue::Array(array) => {
                array.as_any().downcast_ref::<ListArray>().unwrap().clone()
            }
            _ => panic!("Expected an array result"),
        };

        let expected_array = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![
            Some(2),
            Some(3),
            Some(4),
        ])]);

        assert_eq!(result_array, expected_array);

        Ok(())
    }
}

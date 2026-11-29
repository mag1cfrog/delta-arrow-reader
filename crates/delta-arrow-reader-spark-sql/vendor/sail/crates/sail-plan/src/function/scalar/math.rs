// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
use datafusion::arrow::datatypes::{DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION};
use std::cmp::{max, min};
use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, Float64Array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Float64Type, IntervalUnit, TimeUnit, i256};
use datafusion::arrow::error::ArrowError;
use datafusion::functions::expr_fn;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_expr_common::datum::apply_cmp;
use datafusion_common::{DFSchema, DFSchemaRef, ScalarValue};
use datafusion_expr::simplify::SimplifyContextBuilder;
use datafusion_expr::{
    BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility, binary_expr, cast, expr, lit, try_cast,
};
use datafusion_spark::function::math::expr_fn as math_fn;
use datafusion_spark::function::math::hex::SparkHex;
use half::f16;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::error::generic_exec_err;
use sail_function::scalar::datetime::negate_duration::NegateDuration;
use sail_function::scalar::datetime::spark_date_to_timestamp::SparkDateToTimestamp;
use sail_function::scalar::datetime::spark_subtract_dates::SparkSubtractDates;
use sail_function::scalar::datetime::spark_subtract_timestamps::SparkSubtractTimestamps;
use sail_function::scalar::datetime::spark_timestamp::SparkTimestamp;
use sail_function::scalar::datetime::spark_timestamp_add_interval::SparkTimestampAddInterval;
use sail_function::scalar::math::rand_poisson::RandPoisson;
use sail_function::scalar::math::randn::Randn;
use sail_function::scalar::math::random::Random;
use sail_function::scalar::math::spark_abs::SparkAbs;
use sail_function::scalar::math::spark_bin::SparkBin;
use sail_function::scalar::math::spark_bround::SparkBRound;
use sail_function::scalar::math::spark_ceil_floor::{SparkCeil, SparkFloor};
use sail_function::scalar::math::spark_checked_arithmetic::SparkCheckedArithmetic;
use sail_function::scalar::math::spark_conv::SparkConv;
use sail_function::scalar::math::spark_decimal_round::SparkDecimalRound;
use sail_function::scalar::math::spark_div::SparkIntervalDiv;
use sail_function::scalar::math::spark_float_round::SparkFloatRound;
use sail_function::scalar::math::spark_integer_round::SparkIntegerRound;
use sail_function::scalar::math::spark_interval_arithmetic::SparkIntervalArithmetic;
use sail_function::scalar::math::spark_interval_negate::SparkIntervalNegate;
use sail_function::scalar::math::spark_interval_scale::SparkIntervalScale;
use sail_function::scalar::math::spark_negative::SparkNegative;
use sail_function::scalar::math::spark_pmod::SparkPmod;
use sail_function::scalar::math::spark_signum::SparkSignum;
use sail_function::scalar::math::spark_try_add::SparkTryAdd;
use sail_function::scalar::math::spark_try_div::SparkTryDiv;
use sail_function::scalar::math::spark_try_mod::SparkTryMod;
use sail_function::scalar::math::spark_try_mult::SparkTryMult;
use sail_function::scalar::math::spark_try_subtract::SparkTrySubtract;
use sail_function::scalar::math::spark_unhex::SparkUnHex;
use sail_function::scalar::math::spark_uniform::SparkUniform;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::spark_cast_numeric_to_integer::SparkCastNumericToInteger;
use sail_function::scalar::spark_cast_string_to_float::SparkCastStringToFloat;
use sail_function::scalar::spark_cast_string_to_integer::{
    SparkCastStringToInteger, StringIntegerCastMode,
};
use sail_function::scalar::spark_decimal_cast::{DecimalCastMode, SparkDecimalCast};
use sail_function::scalar::spark_to_string::{SparkToLargeUtf8, SparkToUtf8, SparkToUtf8View};

pub(crate) use super::conditional::SparkNullIfZero;
pub(crate) use super::integer_divide::SparkIntegerDivide;
use crate::error::{PlanError, PlanResult};
use crate::expression_errors::{is_locally_evaluable, passthrough_column_origin};
use crate::function::common::{
    FunctionContextInput, ScalarFunction, ScalarFunctionInput, dictionary_string_type,
    reject_calendar_interval_ordering, without_inherited_column_metadata,
    without_metadata_annotations,
};
use crate::function::result_coercion::{coerce_to_temporal, is_temporal_type};
use crate::function::scalar::datetime::replan_make_interval_for_try;
use crate::function::temporal_coercion::{cast_local_timestamp_expr_to_ltz, common_temporal_type};

// Byte inputs retain Spark's input nullability while sharing native HEX formatting.
#[derive(Debug, Default, PartialEq, Eq, Hash)]
struct SparkHexBytes(SparkHex);

impl ScalarUDFImpl for SparkHexBytes {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn signature(&self) -> &datafusion_expr::Signature {
        self.0.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        self.0.return_type(arg_types)
    }

    fn return_field_from_args(
        &self,
        args: datafusion_expr::ReturnFieldArgs,
    ) -> datafusion_common::Result<datafusion::arrow::datatypes::FieldRef> {
        let [input] = datafusion_common::utils::take_function_args(self.name(), args.arg_fields)?;
        let nullable = input.is_nullable();
        let field = self.0.return_field_from_args(args)?;
        Ok(Arc::new(field.as_ref().clone().with_nullable(nullable)))
    }

    fn invoke_with_args(
        &self,
        args: datafusion_expr::ScalarFunctionArgs,
    ) -> datafusion_common::Result<datafusion_expr::ColumnarValue> {
        self.0.invoke_with_args(args)
    }
}

fn hex(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let value = input.arguments.one()?;
    let value = match value.get_type(input.function_context.schema)? {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::FixedSizeBinary(_) => value,
        DataType::BinaryView => cast(value, DataType::Binary),
        _ => return Ok(math_fn::hex(value)),
    };
    Ok(ScalarUDF::from(SparkHexBytes::default()).call(vec![value]))
}

fn add_day_time_interval_to_string(
    string: Expr,
    interval: Expr,
    string_type: DataType,
    session_timezone: Arc<str>,
    ansi_mode: bool,
) -> PlanResult<Expr> {
    let timestamp = ScalarUDF::from(SparkTimestamp::try_new(
        Some(session_timezone),
        ansi_mode,
        false,
    )?)
    .call(vec![string]);
    let shifted = ScalarUDF::from(SparkTimestampAddInterval::add()).call(vec![timestamp, interval]);
    match string_type {
        DataType::Utf8 => Ok(ScalarUDF::from(SparkToUtf8::new()).call(vec![shifted])),
        DataType::LargeUtf8 => Ok(ScalarUDF::from(SparkToLargeUtf8::new()).call(vec![shifted])),
        DataType::Utf8View => Ok(ScalarUDF::from(SparkToUtf8View::new()).call(vec![shifted])),
        data_type => Err(PlanError::internal(format!(
            "expected string type for interval arithmetic, got {data_type}"
        ))),
    }
}

// Spark promotes a STRING and its numeric peer to BIGINT for ANSI integral
// arithmetic and to DOUBLE otherwise. Division still returns DOUBLE.
fn string_arithmetic_type(
    left_type: &DataType,
    right_type: &DataType,
    ansi_mode: bool,
    try_mode: bool,
) -> Option<DataType> {
    let peer = if left_type.is_string() {
        right_type
    } else if right_type.is_string() {
        left_type
    } else {
        return None;
    };
    if ansi_mode && peer.is_signed_integer() {
        Some(DataType::Int64)
    } else if peer.is_numeric() || (try_mode && !ansi_mode && (peer.is_string() || peer.is_null()))
    {
        Some(DataType::Float64)
    } else {
        None
    }
}

fn promote_string_numeric_operands(
    left: Expr,
    right: Expr,
    left_type: &DataType,
    right_type: &DataType,
    ansi_mode: bool,
    try_mode: bool,
) -> PlanResult<(Expr, Expr, Option<DataType>)> {
    let Some(target) = string_arithmetic_type(left_type, right_type, ansi_mode, try_mode) else {
        return Ok((left, right, None));
    };
    let convert = |operand, data_type: &DataType| -> PlanResult<Expr> {
        if data_type == &target {
            Ok(operand)
        } else if !data_type.is_string() {
            Ok(cast(operand, target.clone()))
        } else if target == DataType::Int64 {
            let cast_mode = if try_mode {
                StringIntegerCastMode::Try
            } else {
                StringIntegerCastMode::Ansi
            };
            Ok(SparkCastStringToInteger::try_new(target.clone(), cast_mode)?.into_expr(operand))
        } else {
            Ok(ScalarUDF::from(SparkCastStringToFloat::try_new(
                target.clone(),
                try_mode || !ansi_mode,
            )?)
            .call(vec![operand]))
        }
    };
    Ok((
        convert(left, left_type)?,
        convert(right, right_type)?,
        Some(target),
    ))
}

// Reuse division's Decimal/floating and integer-literal coercion rules.
// ANSI FLOAT/integer pairs also use DOUBLE. Literal casts fold before execution.
fn coerce_spark_arithmetic_operands(
    mut left: Expr,
    mut right: Expr,
    left_type: &DataType,
    right_type: &DataType,
    ansi_mode: bool,
) -> (Expr, Expr) {
    if is_float_decimal_pair(left_type, right_type)
        || (ansi_mode
            && ((left_type == &DataType::Float32 && right_type.is_integer())
                || (right_type == &DataType::Float32 && left_type.is_integer())))
    {
        return (
            cast(left, DataType::Float64),
            cast(right, DataType::Float64),
        );
    }
    if let Some(target) = spark_decimal_literal_datatype(&left, right_type) {
        left = cast_integer_literal_to_decimal(left, target, ansi_mode);
    }
    if let Some(target) = spark_decimal_literal_datatype(&right, left_type) {
        right = cast_integer_literal_to_decimal(right, target, ansi_mode);
    }
    (left, right)
}

// Keep the existing binary coercion and non-integer routes. ANSI is captured in
// the expression, so multiple query configurations can share a SessionContext.
fn spark_arithmetic(
    left: Expr,
    right: Expr,
    left_type: &DataType,
    right_type: &DataType,
    op: Operator,
    function_context: &FunctionContextInput,
    try_mode: bool,
) -> PlanResult<Expr> {
    let ansi_mode = function_context.plan_config.ansi_mode;
    let schema = function_context.schema;
    let (left, right, promoted) =
        promote_string_numeric_operands(left, right, left_type, right_type, ansi_mode, try_mode)?;
    let (left_type, right_type) = if let Some(target) = promoted.as_ref() {
        (target, target)
    } else {
        (left_type, right_type)
    };
    let (left, right) =
        coerce_spark_arithmetic_operands(left, right, left_type, right_type, ansi_mode);
    Ok(
        if (ansi_mode || try_mode)
            && (left_type.is_signed_integer() || *left_type == DataType::Null)
            && (right_type.is_signed_integer() || *right_type == DataType::Null)
            && (left_type.is_signed_integer() || right_type.is_signed_integer())
        {
            let function = if try_mode {
                SparkCheckedArithmetic::new_try(op)
            } else {
                SparkCheckedArithmetic::new(op)
            };
            ScalarUDF::from(function).call(vec![left, right])
        } else if is_decimal_type(left_type) || is_decimal_type(right_type) {
            let (left, right) = coerce_decimal_peer_operand(left, right, schema);
            spark_decimal_arithmetic(left, right, op, schema, ansi_mode && !try_mode)
        } else {
            Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
                Box::new(left),
                op,
                Box::new(right),
            ))
        },
    )
}

// Spark keeps the exact intermediate value, then rounds HALF_UP to its
// adjusted result type. Arrow's native Decimal256 arithmetic and Decimal CAST
// already implement these steps. Widen only when declared input bounds need it.
fn spark_decimal_arithmetic(
    mut left: Expr,
    mut right: Expr,
    op: Operator,
    schema: &DFSchemaRef,
    fail_on_overflow: bool,
) -> Expr {
    let binary = |left, right| {
        if op == Operator::Modulo {
            ScalarUDF::from(SparkCheckedModulo::new()).call(vec![left, right])
        } else {
            Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
        }
    };
    let (Ok(DataType::Decimal128(p1, s1)), Ok(DataType::Decimal128(p2, s2))) =
        (left.get_type(schema), right.get_type(schema))
    else {
        return binary(left, right);
    };
    let scale = i32::from(max(s1, s2));
    let aligned_precision =
        max(i32::from(p1) - i32::from(s1), i32::from(p2) - i32::from(s2)) + scale;
    let (precision, scale, intermediate_precision) = match op {
        Operator::Plus | Operator::Minus => (aligned_precision + 1, scale, aligned_precision + 1),
        Operator::Multiply => (
            i32::from(p1) + i32::from(p2) + 1,
            i32::from(s1) + i32::from(s2),
            i32::from(p1) + i32::from(p2) + 1,
        ),
        Operator::Modulo => (
            min(i32::from(p1) - i32::from(s1), i32::from(p2) - i32::from(s2)) + scale,
            scale,
            aligned_precision,
        ),
        _ => return binary(left, right),
    };
    if intermediate_precision <= i32::from(DECIMAL128_MAX_PRECISION) {
        let result = binary(left, right);
        if fail_on_overflow || op == Operator::Modulo {
            return result;
        }
        // Legacy and TRY decimal arithmetic remain nullable when their bounds fit exactly.
        let (precision, scale) = adjust_precision_scale(precision, scale);
        return try_cast(result, DataType::Decimal128(precision, scale));
    }
    left = cast(left, DataType::Decimal256(p1, s1));
    right = cast(right, DataType::Decimal256(p2, s2));
    let (precision, scale) = adjust_precision_scale(precision, scale);
    let data_type = DataType::Decimal128(precision, scale);
    if fail_on_overflow {
        cast(binary(left, right), data_type)
    } else {
        try_cast(binary(left, right), data_type)
    }
}

/// Add numbers or supported pairs of STRING, DATE, TIMESTAMP, and INTERVAL
/// operands. A STRING beside a number uses [the shared promotion](promote_string_numeric_operands)
/// in either operand order.
///
/// Returns:
///   - For two numbers, the common numeric type.
///   - If one expression is a STRING and the other is a day-time interval, the result is a STRING.
///   - If left is a DATE and right is a day-time interval the result is a TIMESTAMP.
///   - If both expressions are interval they must be of the same class.
///   - Otherwise, the result type matches left.
///
/// Most of the above conditions are handled by DataFusion. Spark-specific coercion differences are
/// rewritten here before constructing the DataFusion expression. For DataFusion's rules, see:
///   https://github.com/apache/datafusion/blob/a28f2834c6969a0c0eb26165031f8baa1e1156a5/datafusion/expr-common/src/type_coercion/binary.rs#L194
fn spark_plus(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    if arguments.len() < 2 {
        Ok(arguments.one()?)
    } else {
        let (left, right) = arguments.two()?;
        let (left_type, right_type) = (
            left.get_type(function_context.schema),
            right.get_type(function_context.schema),
        );
        Ok(match (left_type, right_type) {
            // A TIMESTAMP_NTZ keeps DataFusion's arithmetic, which is Spark's UTC arithmetic
            // within Chrono's years (#1104).
            (Ok(timestamp), Ok(interval))
                if is_ltz(&timestamp)
                    && SparkTimestampAddInterval::accepts(&timestamp, &interval) =>
            {
                ScalarUDF::from(SparkTimestampAddInterval::add()).call(vec![left, right])
            }
            (Ok(interval), Ok(timestamp))
                if is_ltz(&timestamp)
                    && SparkTimestampAddInterval::accepts(&timestamp, &interval) =>
            {
                ScalarUDF::from(SparkTimestampAddInterval::add()).call(vec![right, left])
            }
            (Ok(left_type), Ok(right_type))
                if SparkIntervalArithmetic::accepts(&left_type, &right_type) =>
            {
                ScalarUDF::from(SparkIntervalArithmetic::add()).call(vec![left, right])
            }
            (Ok(DataType::Timestamp(..)), Ok(DataType::Null)) => {
                left + cast(right, DataType::Duration(TimeUnit::Microsecond))
            }
            (Ok(DataType::Null), Ok(DataType::Timestamp(..))) => {
                cast(left, DataType::Duration(TimeUnit::Microsecond)) + right
            }
            (Ok(DataType::Date32), Ok(DataType::Null)) => date_plus_null_interval(
                left,
                right,
                SparkTimestampAddInterval::add(),
                &function_context.plan_config.session_timezone,
            ),
            (Ok(DataType::Null), Ok(DataType::Date32)) => date_plus_null_interval(
                right,
                left,
                SparkTimestampAddInterval::add(),
                &function_context.plan_config.session_timezone,
            ),
            (
                Ok(string_type @ (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)),
                Ok(DataType::Duration(TimeUnit::Microsecond)),
            ) => add_day_time_interval_to_string(
                left,
                right,
                string_type,
                Arc::clone(&function_context.plan_config.session_timezone),
                function_context.plan_config.ansi_mode,
            )?,
            (
                Ok(DataType::Duration(TimeUnit::Microsecond)),
                Ok(string_type @ (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)),
            ) => add_day_time_interval_to_string(
                right,
                left,
                string_type,
                Arc::clone(&function_context.plan_config.session_timezone),
                function_context.plan_config.ansi_mode,
            )?,
            (Ok(DataType::Date32), Ok(DataType::Duration(TimeUnit::Microsecond))) => {
                shift_date_by_interval_days(left, right, Operator::Plus)
            }
            (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(DataType::Date32)) => {
                shift_date_by_interval_days(right, left, Operator::Plus)
            }
            (Ok(left_type), Ok(DataType::Date32)) if left_type.is_numeric() => {
                cast(left + cast(right, DataType::Int32), DataType::Date32)
            }
            (Ok(DataType::Date32), Ok(right_type)) if right_type.is_numeric() => {
                cast(cast(left, DataType::Int32) + right, DataType::Date32)
            }
            // TODO: In case getting the type fails, we don't want to fail the query.
            //  Future work is needed here, ideally we create something like `Operator::SparkPlus`.
            (Ok(left_type), Ok(right_type)) => spark_arithmetic(
                left,
                right,
                &left_type,
                &right_type,
                Operator::Plus,
                &function_context,
                false,
            )?,
            (Err(_), _) | (_, Err(_)) => left + right,
        })
    }
}

/// `date` moved by `op`, plus or minus, by the whole days of the day-time interval `interval`,
/// as Spark adds a DAY interval to a DATE with `date_add` of its day count (#952). The resolver
/// reads a DATE beside an interval with time units as a TIMESTAMP first, so an interval here
/// ends at DAY, or its end field is unknown and any time part truncates toward zero.
fn shift_date_by_interval_days(date: Expr, interval: Expr, op: Operator) -> Expr {
    const MICROS_PER_DAY: i64 = 86_400_000_000;
    let days = cast(
        cast(interval, DataType::Int64) / lit(MICROS_PER_DAY),
        DataType::Int32,
    );
    cast(
        binary_expr(cast(date, DataType::Int32), op, days),
        DataType::Date32,
    )
}

/// `date` plus the untyped NULL `null` with `addition`: Spark reads the NULL as a DAY TO SECOND
/// interval and the DATE as a TIMESTAMP at its midnight in `timezone`, so the sum is a NULL
/// TIMESTAMP (#952).
fn date_plus_null_interval(
    date: Expr,
    null: Expr,
    addition: SparkTimestampAddInterval,
    timezone: &Arc<str>,
) -> Expr {
    ScalarUDF::from(addition).call(vec![
        cast_local_timestamp_expr_to_ltz(date, &DataType::Date32, timezone),
        cast(null, DataType::Duration(TimeUnit::Microsecond)),
    ])
}

/// Whether `data_type` is a TIMESTAMP with a time zone, as DAR types Spark's TIMESTAMP.
fn is_ltz(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_))
    )
}

/// Whether Spark subtracts these types with `SubtractTimestamps` in a time zone: a TIMESTAMP
/// with a time zone on one side, and one, a DATE or a TIMESTAMP_NTZ on the other. Spark reads
/// the DATE as a TIMESTAMP in the session time zone, and against the TIMESTAMP_NTZ subtracts
/// the TIMESTAMP's local date-time.
fn is_ltz_subtraction(end: &DataType, start: &DataType) -> bool {
    let local = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None)
        )
    };
    (is_ltz(end) && (is_ltz(start) || local(start))) || (local(end) && is_ltz(start))
}

/// Whether Spark subtracts these types as a DATE and a TIMESTAMP_NTZ, in either order.
fn is_date_ntz_subtraction(end: &DataType, start: &DataType) -> bool {
    let date = |data_type: &DataType| matches!(data_type, DataType::Date32 | DataType::Date64);
    let ntz = |data_type: &DataType| matches!(data_type, DataType::Timestamp(_, None));
    (ntz(end) && date(start)) || (date(end) && ntz(start))
}

/// Whether Spark subtracts these types as two DATE values with `SubtractDates`: a DATE beside
/// a DATE or an untyped NULL, in either order.
fn is_date_subtraction(end: &DataType, start: &DataType) -> bool {
    let date = |data_type: &DataType| matches!(data_type, DataType::Date32 | DataType::Date64);
    let date_or_null = |data_type: &DataType| date(data_type) || data_type == &DataType::Null;
    (date(end) && date_or_null(start)) || (date_or_null(end) && date(start))
}

/// `end` minus `start`, two DATE values or an untyped NULL and a DATE, with `subtraction`: the
/// DAY interval between them.
fn subtract_dates(
    subtraction: SparkSubtractDates,
    (end, end_type): (Expr, &DataType),
    (start, start_type): (Expr, &DataType),
) -> Expr {
    let operand = |argument, data_type: &DataType| match data_type {
        DataType::Date32 => argument,
        _ => cast(argument, DataType::Date32),
    };
    ScalarUDF::from(subtraction).call(vec![operand(end, end_type), operand(start, start_type)])
}

/// `end` minus `start`, a DATE and a TIMESTAMP_NTZ in either order, with `-`, or with
/// TRY_SUBTRACT for `try_mode`. Spark casts the DATE to TIMESTAMP_NTZ at its midnight, a
/// nullable cast that fails with `long overflow` beyond BIGINT microseconds, which TRY turns into
/// NULL at run time. The DATE kernel gives that midnight as a TIMESTAMP in UTC, whose local
/// date-time the subtraction reads, so the session zone does not matter.
fn subtract_date_and_timestamp_ntz(
    try_mode: bool,
    (end, end_type): (Expr, &DataType),
    (start, start_type): (Expr, &DataType),
) -> Expr {
    let subtraction = if try_mode {
        SparkSubtractTimestamps::try_subtract()
    } else {
        SparkSubtractTimestamps::new()
    };
    let operand = |argument, data_type: &DataType| match data_type {
        DataType::Date32 | DataType::Date64 => ScalarUDF::from(
            SparkDateToTimestamp::new(Arc::from("UTC"), try_mode).with_nullable_result(),
        )
        .call(vec![argument]),
        DataType::Timestamp(TimeUnit::Microsecond, None) => argument,
        _ => cast(argument, DataType::Timestamp(TimeUnit::Microsecond, None)),
    };
    ScalarUDF::from(subtraction).call(vec![operand(end, end_type), operand(start, start_type)])
}

/// `end` minus `start` with `subtraction`, after Spark's conversion of a DATE operand to a
/// TIMESTAMP in the session time zone.
fn subtract_timestamps(
    subtraction: SparkSubtractTimestamps,
    (end, end_type): (Expr, &DataType),
    (start, start_type): (Expr, &DataType),
    timezone: &Arc<str>,
) -> Expr {
    let operand = |argument, data_type: &DataType| match data_type {
        DataType::Date32 | DataType::Date64 => {
            cast_local_timestamp_expr_to_ltz(argument, data_type, timezone)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => argument,
        _ => cast(argument, DataType::Timestamp(TimeUnit::Microsecond, None)),
    };
    ScalarUDF::from(subtraction).call(vec![operand(end, end_type), operand(start, start_type)])
}

/// The two arguments of `function`, or Spark's error for another count.
fn two_arguments(arguments: Vec<Expr>, function: &str) -> PlanResult<(Expr, Expr)> {
    let count = arguments.len();
    match <[Expr; 2]>::try_from(arguments) {
        Ok([left, right]) => Ok((left, right)),
        Err(_) => Err(PlanError::invalid(format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{function}` requires 2 parameters but the \
             actual number is {count}. Please, refer to \
             'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix. SQLSTATE: \
             42605"
        ))),
    }
}

/// Spark evaluates TRY arithmetic over numbers in its TRY mode, which catches only the
/// arithmetic's own failures, and over other operands inside `TryEval`, which turns any failure
/// in them into NULL. For the latter, under ANSI, re-plan each MAKE_INTERVAL and
/// TRY_MAKE_INTERVAL in the operands to give NULL.
fn try_eval_operands(
    operands: Vec<Expr>,
    schema: &DFSchemaRef,
    ansi_mode: bool,
) -> PlanResult<Vec<Expr>> {
    let numeric = operands.iter().all(|operand| {
        operand
            .get_type(schema)
            .is_ok_and(|data_type| data_type.is_numeric())
    });
    if numeric {
        return Ok(operands);
    }
    operands
        .into_iter()
        .map(|operand| replan_make_interval_for_try(operand, schema, ansi_mode))
        .collect()
}

fn supports_numeric_try_arithmetic(left: &DataType, right: &DataType, ansi_mode: bool) -> bool {
    (left.is_numeric() || left.is_null()) && (right.is_numeric() || right.is_null())
        || string_arithmetic_type(left, right, ansi_mode, true).is_some()
}

/// Spark's TRY_DIVIDE and TRY_MULTIPLY over date and interval operands use TryEval.
fn udf_with_try_eval_operands<T>(function: T) -> ScalarFunction
where
    T: ScalarUDFImpl + Send + Sync + 'static,
{
    let function = ScalarUDF::from(function);
    Arc::new(move |input| {
        Ok(function.call(try_eval_operands(
            input.arguments,
            input.function_context.schema,
            input.function_context.plan_config.ansi_mode,
        )?))
    })
}

fn try_arithmetic_with_fallback(op: Operator, fallback: ScalarFunction) -> ScalarFunction {
    Arc::new(move |input| {
        let schema = input.function_context.schema;
        let ansi_mode = input.function_context.plan_config.ansi_mode;
        if let [left, right] = input.arguments.as_slice()
            && let (Ok(left_type), Ok(right_type)) = (left.get_type(schema), right.get_type(schema))
            && supports_numeric_try_arithmetic(&left_type, &right_type, ansi_mode)
        {
            if left_type.is_null() && right_type.is_null() {
                return Ok(lit(ScalarValue::Float64(None)));
            }
            return match op {
                Operator::Divide => spark_divide(input, true),
                Operator::Modulo => spark_modulo(input, true),
                _ => {
                    let (left, right) = input.arguments.two()?;
                    spark_arithmetic(
                        left,
                        right,
                        &left_type,
                        &right_type,
                        op,
                        &input.function_context,
                        true,
                    )
                }
            };
        }
        fallback(input)
    })
}

/// Spark's TRY_ADD: a TIMESTAMP or TIMESTAMP_NTZ and an interval or an untyped NULL, in either
/// order, add like `+` and give NULL where it fails. The caller handles numeric operands with
/// the same coercion as `+` and returns NULL on overflow.
fn try_add(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (left, right) = two_arguments(arguments, "try_add")?;
    let schema = function_context.schema;
    let (left, right) = try_eval_operands(
        vec![left, right],
        schema,
        function_context.plan_config.ansi_mode,
    )?
    .two()?;
    let add = |timestamp, interval| {
        ScalarUDF::from(SparkTimestampAddInterval::try_add()).call(vec![timestamp, interval])
    };
    // Spark reads an untyped NULL beside a TIMESTAMP as a DAY TO SECOND interval.
    let null_interval = |null| cast(null, DataType::Duration(TimeUnit::Microsecond));
    Ok(match (left.get_type(schema), right.get_type(schema)) {
        (Ok(timestamp), Ok(interval))
            if SparkTimestampAddInterval::accepts(&timestamp, &interval) =>
        {
            add(left, right)
        }
        (Ok(interval), Ok(timestamp))
            if SparkTimestampAddInterval::accepts(&timestamp, &interval) =>
        {
            add(right, left)
        }
        (Ok(DataType::Timestamp(TimeUnit::Microsecond, _)), Ok(DataType::Null)) => {
            add(left, null_interval(right))
        }
        (Ok(DataType::Null), Ok(DataType::Timestamp(TimeUnit::Microsecond, _))) => {
            add(right, null_interval(left))
        }
        (Ok(DataType::Date32), Ok(DataType::Null)) => date_plus_null_interval(
            left,
            right,
            SparkTimestampAddInterval::try_add(),
            &function_context.plan_config.session_timezone,
        ),
        (Ok(DataType::Null), Ok(DataType::Date32)) => date_plus_null_interval(
            right,
            left,
            SparkTimestampAddInterval::try_add(),
            &function_context.plan_config.session_timezone,
        ),
        (Ok(DataType::Date32), Ok(DataType::Duration(TimeUnit::Microsecond))) => {
            shift_date_by_interval_days(left, right, Operator::Plus)
        }
        (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(DataType::Date32)) => {
            shift_date_by_interval_days(right, left, Operator::Plus)
        }
        _ => ScalarUDF::from(SparkTryAdd::new()).call(vec![left, right]),
    })
}

/// Spark's TRY_SUBTRACT: an interval from a TIMESTAMP or TIMESTAMP_NTZ; a TIMESTAMP and a
/// TIMESTAMP, TIMESTAMP_NTZ, DATE or untyped NULL; two TIMESTAMP_NTZ values; a DATE and a
/// TIMESTAMP_NTZ; and two DATE values, or an untyped NULL and a DATE, subtract like `-` and give
/// NULL where it fails. The caller handles numeric operands with the same coercion as `-` and
/// returns NULL on overflow.
fn try_subtract(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (left, right) = two_arguments(arguments, "try_subtract")?;
    let schema = function_context.schema;
    let (left, right) = try_eval_operands(
        vec![left, right],
        schema,
        function_context.plan_config.ansi_mode,
    )?
    .two()?;
    let timezone = &function_context.plan_config.session_timezone;
    let ntz = |data_type: &DataType| {
        matches!(data_type, DataType::Timestamp(TimeUnit::Microsecond, None))
    };
    let difference = |end, end_type: &DataType, start, start_type: &DataType| {
        subtract_timestamps(
            SparkSubtractTimestamps::try_subtract(),
            (end, end_type),
            (start, start_type),
            timezone,
        )
    };
    Ok(match (left.get_type(schema), right.get_type(schema)) {
        (Ok(timestamp), Ok(interval))
            if SparkTimestampAddInterval::accepts(&timestamp, &interval) =>
        {
            ScalarUDF::from(SparkTimestampAddInterval::try_subtract()).call(vec![left, right])
        }
        (Ok(end_type), Ok(start_type))
            if is_ltz_subtraction(&end_type, &start_type)
                || (ntz(&end_type) && ntz(&start_type)) =>
        {
            difference(left, &end_type, right, &start_type)
        }
        // TRY catches an overflowing DATE cast at run time. Spark also folds a constant DATE
        // cast while optimizing, outside TRY, where its optimizer sees a constant beside a
        // non-constant operand; DAR returns NULL there (#1133).
        (Ok(end_type), Ok(start_type)) if is_date_ntz_subtraction(&end_type, &start_type) => {
            subtract_date_and_timestamp_ntz(true, (left, &end_type), (right, &start_type))
        }
        (Ok(end_type), Ok(start_type)) if is_date_subtraction(&end_type, &start_type) => {
            subtract_dates(
                SparkSubtractDates::try_subtract(),
                (left, &end_type),
                (right, &start_type),
            )
        }
        // Spark reads an untyped NULL beside a TIMESTAMP as a value of its type.
        (Ok(end_type @ DataType::Timestamp(TimeUnit::Microsecond, _)), Ok(DataType::Null)) => {
            let start = cast(right, end_type.clone());
            difference(left, &end_type, start, &end_type)
        }
        (Ok(DataType::Null), Ok(start_type @ DataType::Timestamp(TimeUnit::Microsecond, _))) => {
            let end = cast(left, start_type.clone());
            difference(end, &start_type, right, &start_type)
        }
        (Ok(DataType::Date32), Ok(DataType::Duration(TimeUnit::Microsecond))) => {
            shift_date_by_interval_days(left, right, Operator::Minus)
        }
        _ => ScalarUDF::from(SparkTrySubtract::new()).call(vec![left, right]),
    })
}

/// Subtract numbers or supported pairs of DATE, TIMESTAMP, and INTERVAL
/// operands. A STRING can pair with a number in either order.
///
/// Returns:
///   - A number and a STRING use the promoted numeric type.
///   - For two numbers, the common numeric type.
///   - If left is a DATE and right is a day-time interval the result is a TIMESTAMP.
///   - If left is a TIMESTAMP and right is an interval the result is a TIMESTAMP.
///   - If left and right are DATEs the result is an INTERVAL DAYS.
///   - If left or right are TIMESTAMP the result is an INTERVAL DAY TO SECOND.
///   - If both expressions are interval they must be of the same class.
///   - Otherwise, the result type matches left.
fn spark_minus(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    if arguments.len() < 2 {
        let arg = arguments.one()?;
        Ok(spark_unary_negate(
            arg,
            function_context.plan_config.ansi_mode,
            function_context.schema,
        ))
    } else {
        let (left, right) = arguments.two()?;
        let (left_type, right_type) = (
            left.get_type(function_context.schema),
            right.get_type(function_context.schema),
        );
        Ok(match (left_type, right_type) {
            // A TIMESTAMP_NTZ keeps DataFusion's arithmetic, which is Spark's UTC arithmetic
            // within Chrono's years (#1104).
            (Ok(timestamp), Ok(interval))
                if is_ltz(&timestamp)
                    && SparkTimestampAddInterval::accepts(&timestamp, &interval) =>
            {
                ScalarUDF::from(SparkTimestampAddInterval::subtract(
                    function_context.plan_config.ansi_mode,
                ))
                .call(vec![left, right])
            }
            (Ok(end_type), Ok(start_type)) if is_ltz_subtraction(&end_type, &start_type) => {
                subtract_timestamps(
                    SparkSubtractTimestamps::new(),
                    (left, &end_type),
                    (right, &start_type),
                    &function_context.plan_config.session_timezone,
                )
            }
            (Ok(end_type), Ok(start_type)) if is_date_ntz_subtraction(&end_type, &start_type) => {
                subtract_date_and_timestamp_ntz(false, (left, &end_type), (right, &start_type))
            }
            (Ok(end_type), Ok(start_type)) if is_date_subtraction(&end_type, &start_type) => {
                subtract_dates(
                    SparkSubtractDates::new(),
                    (left, &end_type),
                    (right, &start_type),
                )
            }
            (Ok(left_type), Ok(right_type))
                if SparkIntervalArithmetic::accepts(&left_type, &right_type) =>
            {
                ScalarUDF::from(SparkIntervalArithmetic::subtract()).call(vec![left, right])
            }
            (Ok(DataType::Date32), Ok(DataType::Duration(TimeUnit::Microsecond))) => {
                shift_date_by_interval_days(left, right, Operator::Minus)
            }
            (Ok(DataType::Date32), Ok(right_type)) if right_type.is_numeric() => {
                cast(cast(left, DataType::Int32) - right, DataType::Date32)
            }
            // TODO: In case getting the type fails, we don't want to fail the query.
            //  Future work is needed here, ideally we create something like `Operator::SparkMinus`.
            (Ok(left_type), Ok(right_type)) => spark_arithmetic(
                left,
                right,
                &left_type,
                &right_type,
                Operator::Minus,
                &function_context,
                false,
            )?,
            (Err(_), _) | (_, Err(_)) => left - right,
        })
    }
}

/// Multiply two numbers or scale an INTERVAL by a number. A STRING can pair
/// with a number in either order.
///
/// Returns:
///   - A number and a STRING use the promoted numeric type.
///   - If both left and right are DECIMAL, the result is DECIMAL.
///   - If left or right is an INTERVAL, the result is of the same type.
///   - If both left and right are integral numeric types, the result is the larger of the two types.
///   - In all other cases the result is a DOUBLE.
fn spark_multiply(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (left, right) = arguments.two()?;
    let (left_type, right_type) = (
        left.get_type(function_context.schema),
        right.get_type(function_context.schema),
    );
    Ok(match (left_type, right_type) {
        (Ok(interval), Ok(number)) if SparkIntervalScale::scales(&interval, &number) => {
            ScalarUDF::from(SparkIntervalScale::new(Operator::Multiply)).call(vec![left, right])
        }
        // Spark evaluates the interval first whatever the operand order.
        (Ok(number), Ok(interval)) if SparkIntervalScale::scales(&interval, &number) => {
            ScalarUDF::from(SparkIntervalScale::new(Operator::Multiply)).call(vec![right, left])
        }
        // Only day-time operands that `SparkIntervalScale::scales` rejects, such as STRING
        // numbers (#976), reach this native multiplication.
        // TODO: Casting DataType::Interval(_) to DataType::Int64 is not supported yet.
        //  Seems to be a bug in DataFusion.
        (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(_)) => {
            // Match duration because we cast Spark's DayTime interval to Duration.
            cast(
                cast(left, DataType::Int64) * right,
                DataType::Duration(TimeUnit::Microsecond),
            )
        }
        (Ok(_), Ok(DataType::Duration(TimeUnit::Microsecond))) => {
            // Match duration because we cast Spark's DayTime interval to Duration.
            cast(
                left * cast(right, DataType::Int64),
                DataType::Duration(TimeUnit::Microsecond),
            )
        }
        // TODO: In case getting the type fails, we don't want to fail the query.
        //  Future work is needed here, ideally we create something like `Operator::SparkMultiply`.
        (Ok(left_type), Ok(right_type)) => spark_arithmetic(
            left,
            right,
            &left_type,
            &right_type,
            Operator::Multiply,
            &function_context,
            false,
        )?,
        (Err(_), _) | (_, Err(_)) => left * right,
    })
}

/// Check if an expression represents a zero literal value.
/// Handles both direct literals and CAST expressions wrapping literals.
fn is_zero_literal(expr: &Expr) -> bool {
    // Helper to check if a ScalarValue is zero
    fn is_scalar_zero(scalar: &ScalarValue) -> bool {
        match scalar {
            ScalarValue::Int8(Some(0))
            | ScalarValue::Int16(Some(0))
            | ScalarValue::Int32(Some(0))
            | ScalarValue::Int64(Some(0))
            | ScalarValue::UInt8(Some(0))
            | ScalarValue::UInt16(Some(0))
            | ScalarValue::UInt32(Some(0))
            | ScalarValue::UInt64(Some(0))
            | ScalarValue::Decimal128(Some(0), _, _) => true,
            ScalarValue::Float32(Some(v)) if *v == 0.0 => true,
            ScalarValue::Float64(Some(v)) if *v == 0.0 => true,
            ScalarValue::Float16(Some(f)) if *f == f16::from_f32(0.0) => true,
            ScalarValue::Decimal256(Some(v), _, _) if *v == i256::ZERO => true,
            _ => false,
        }
    }

    match without_metadata_annotations(expr) {
        // Direct literal
        Expr::Literal(scalar, _) => is_scalar_zero(scalar),
        // CAST(literal AS type) - unwrap the cast and check the inner literal
        Expr::Cast(cast_expr) => {
            if let Expr::Literal(scalar, _) = without_metadata_annotations(&cast_expr.expr) {
                is_scalar_zero(scalar)
            } else {
                false
            }
        }
        // TryCast is similar to Cast
        Expr::TryCast(try_cast_expr) => {
            if let Expr::Literal(scalar, _) = without_metadata_annotations(&try_cast_expr.expr) {
                is_scalar_zero(scalar)
            } else {
                false
            }
        }
        Expr::ScalarFunction(f)
            if f.func.inner().is::<SparkDecimalCast>()
                || f.func.inner().is::<SparkCastNumericToInteger>() =>
        {
            matches!(f.args.as_slice(), [Expr::Literal(scalar, _)] if is_scalar_zero(scalar))
        }
        _ => false,
    }
}

/// Returns a guarded divisor expression that handles division by zero at runtime.
///
/// In non-ANSI mode: returns `nullif(divisor, 0)` — evaluates to NULL when divisor is zero.
/// In ANSI mode: returns `CASE WHEN divisor = 0 THEN raise_error(msg) ELSE divisor END`.
///
/// This wraps the divisor itself (not the entire division expression) to avoid
/// duplicating complex divisor expressions (e.g., window functions) in the plan.
fn make_safe_divisor(
    divisor: Expr,
    divisor_type: &DataType,
    ansi_mode: bool,
    error_message: &str,
) -> Expr {
    // Skip wrapping for Interval/Duration types (cannot be compared to lit(0)).
    if matches!(divisor_type, DataType::Interval(_) | DataType::Duration(_)) {
        return divisor;
    }

    if ansi_mode {
        let zero_check = divisor.clone().eq(lit(0));
        let raise = Expr::ScalarFunction(expr::ScalarFunction {
            func: Arc::new(ScalarUDF::from(RaiseError::new())),
            args: vec![lit(error_message)],
        });
        Expr::Case(expr::Case {
            expr: None,
            when_then_expr: vec![(Box::new(zero_check), Box::new(raise))],
            else_expr: Some(Box::new(divisor)),
        })
    } else if divisor_type.is_floating() {
        ScalarUDF::from(SparkNullIfZero::default()).call(vec![divisor])
    } else {
        let zero = match divisor_type {
            DataType::Decimal128(p, s) => lit(ScalarValue::Decimal128(Some(0), *p, *s)),
            DataType::Decimal256(p, s) => lit(ScalarValue::Decimal256(Some(i256::ZERO), *p, *s)),
            DataType::Null => lit(0),
            _ => cast(lit(0), divisor_type.clone()),
        };
        expr_fn::nullif(divisor, zero)
    }
}

/// Arguments:
///   - dividend: A numeric or INTERVAL expression.
///   - divisor: A numeric expression.
///
/// Returns:
///   - If both dividend and divisor are DECIMAL, the result is DECIMAL.
///   - If dividend is a year-month interval, the result is an INTERVAL YEAR TO MONTH.
///   - If dividend is a day-time interval, the result is an INTERVAL DAY TO SECOND.
///   - In all other cases, a DOUBLE.
///
/// All of the above conditions should be handled by the DataFusion.
/// If there is a discrepancy in parity, check the link below and adjust Sail's logic accordingly:
///   https://github.com/apache/datafusion/blob/a28f2834c6969a0c0eb26165031f8baa1e1156a5/datafusion/expr-common/src/type_coercion/binary.rs#L194
// Experimental subset of Sail PR 2225 at c9fda1f3281d383ee0efbd371d2b43d957d01939.
// Decimal division with numeric/NULL peers; Spark's default decimal settings are used.
const SPARK_MINIMUM_ADJUSTED_SCALE: i32 = 6;
const SPARK_MAX_SCALE: i32 = 38;
const ARROW_DIV_SCALE_INCREMENT: i8 = 4;

fn narrow(precision: i32, scale: i32) -> (u8, i8) {
    (
        precision.clamp(1, DECIMAL128_MAX_PRECISION as i32) as u8,
        scale.clamp(-SPARK_MAX_SCALE, SPARK_MAX_SCALE) as i8,
    )
}

fn adjust_precision_scale(precision: i32, scale: i32) -> (u8, i8) {
    let max_precision = DECIMAL128_MAX_PRECISION as i32;
    if precision <= max_precision {
        narrow(precision, scale)
    } else if scale < 0 {
        // Spark keeps a negative scale unchanged here (DecimalType.scala:182), reachable only
        // with `spark.sql.legacy.allowNegativeScaleOfDecimal` (negative-scale decimals). Mirror it
        // exactly for faithfulness; with non-negative operand scales the `+ - * %` result scale
        // stays `>= 0` (`*` uses `s1 + s2`), so this branch is not hit in practice.
        narrow(max_precision, scale)
    } else {
        let int_digits = precision - scale;
        let min_scale = scale.min(SPARK_MINIMUM_ADJUSTED_SCALE);
        let adjusted_scale = (max_precision - int_digits).max(min_scale);
        narrow(max_precision, adjusted_scale)
    }
}

fn spark_decimal_divide_type(p1: u8, s1: i8, p2: u8, s2: i8) -> (u8, i8) {
    let scale = max(SPARK_MINIMUM_ADJUSTED_SCALE, s1 as i32 + p2 as i32 + 1);
    let precision = (p1 as i32 - s1 as i32) + s2 as i32 + scale;
    adjust_precision_scale(precision, scale)
}

fn is_decimal_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _)
    )
}

fn is_float_decimal_pair(a: &DataType, b: &DataType) -> bool {
    (a.is_floating() && is_decimal_type(b)) || (is_decimal_type(a) && b.is_floating())
}

fn spark_integer_decimal_type(data_type: &DataType) -> Option<DataType> {
    let precision = match data_type {
        DataType::Int8 | DataType::UInt8 => 3,
        DataType::Int16 | DataType::UInt16 => 5,
        DataType::Int32 | DataType::UInt32 => 10,
        DataType::Int64 | DataType::UInt64 => 20,
        _ => return None,
    };
    Some(DataType::Decimal128(precision, 0))
}

fn coerce_decimal_peer_operand(left: Expr, right: Expr, schema: &DFSchemaRef) -> (Expr, Expr) {
    fn peer_decimal_type(data_type: &DataType, decimal_type: &DataType) -> Option<DataType> {
        match data_type {
            DataType::Null => Some(decimal_type.clone()),
            _ => spark_integer_decimal_type(data_type),
        }
    }
    match (left.get_type(schema), right.get_type(schema)) {
        (Ok(left_type), Ok(right_type)) if is_decimal_type(&right_type) => {
            match peer_decimal_type(&left_type, &right_type) {
                Some(target) => (cast(left, target), right),
                None => (left, right),
            }
        }
        (Ok(left_type), Ok(right_type)) if is_decimal_type(&left_type) => {
            match peer_decimal_type(&right_type, &left_type) {
                Some(target) => (left, cast(right, target)),
                None => (left, right),
            }
        }
        _ => (left, right),
    }
}

fn coerce_spark_divide_null_operand(
    dividend: Expr,
    divisor: Expr,
    dividend_type: &DataType,
    divisor_type: &DataType,
) -> (Expr, Expr) {
    match (dividend_type, divisor_type) {
        (DataType::Decimal128(_, _) | DataType::Decimal256(_, _), DataType::Null) => {
            let divisor = cast(divisor, dividend_type.clone());
            (dividend, divisor)
        }
        (DataType::Null, DataType::Decimal128(_, _) | DataType::Decimal256(_, _)) => (
            cast(dividend, DataType::Float64),
            cast(divisor, DataType::Float64),
        ),
        _ => (dividend, divisor),
    }
}

fn spark_decimal_literal_datatype(expr: &Expr, other_type: &DataType) -> Option<DataType> {
    let is_256 = match other_type {
        DataType::Decimal128(_, _) => false,
        DataType::Decimal256(_, _) => true,
        _ => return None,
    };
    let scalar = match expr {
        Expr::Literal(scalar, _) => scalar,
        // A negative integer literal can appear as `Negative(Literal)` in the plan;
        // the digit count is sign-agnostic so only the magnitude matters.
        Expr::Negative(inner) => match inner.as_ref() {
            Expr::Literal(scalar, _) => scalar,
            _ => return None,
        },
        _ => return None,
    };
    let value = scalar_integer_value(scalar)?;
    let precision = integer_digit_count(value);
    Some(if is_256 {
        DataType::Decimal256(precision, 0)
    } else {
        DataType::Decimal128(precision, 0)
    })
}

fn scalar_integer_value(scalar: &ScalarValue) -> Option<i128> {
    Some(match scalar {
        ScalarValue::Int16(Some(v)) => i128::from(*v),
        ScalarValue::Int32(Some(v)) => i128::from(*v),
        ScalarValue::Int64(Some(v)) => i128::from(*v),
        ScalarValue::UInt16(Some(v)) => i128::from(*v),
        ScalarValue::UInt32(Some(v)) => i128::from(*v),
        ScalarValue::UInt64(Some(v)) => i128::from(*v),
        _ => return None,
    })
}

fn integer_digit_count(value: i128) -> u8 {
    // `checked_ilog10` is `None` only for zero, which Spark counts as one digit.
    value.unsigned_abs().checked_ilog10().unwrap_or(0) as u8 + 1
}

// Numeric/NULL operand coercion for `/` and TRY_DIVIDE, from Sail PR 2225.
// Spark's default literal.pickMinimumPrecision=true applies.
fn coerce_decimal_divide_operands(
    left: Expr,
    right: Expr,
    schema: &DFSchemaRef,
    ansi_mode: bool,
) -> (Expr, Expr) {
    let (Ok(left_type), Ok(right_type)) = (left.get_type(schema), right.get_type(schema)) else {
        return (left, right);
    };
    if !is_decimal_type(&left_type) && !is_decimal_type(&right_type) {
        return (left, right);
    }
    if is_float_decimal_pair(&left_type, &right_type) {
        return (
            cast(left, DataType::Float64),
            cast(right, DataType::Float64),
        );
    }
    let left = match spark_decimal_literal_datatype(&left, &right_type) {
        Some(target) => cast_integer_literal_to_decimal(left, target, ansi_mode),
        None => left,
    };
    let right = match spark_decimal_literal_datatype(&right, &left_type) {
        Some(target) => cast_integer_literal_to_decimal(right, target, ansi_mode),
        None => right,
    };
    let (left, right) = coerce_spark_divide_null_operand(left, right, &left_type, &right_type);
    coerce_decimal_peer_operand(left, right, schema)
}

fn cast_integer_literal_to_decimal(expr: Expr, target: DataType, ansi_mode: bool) -> Expr {
    if let DataType::Decimal128(precision, scale) = target {
        let mode = if ansi_mode {
            DecimalCastMode::Ansi
        } else {
            DecimalCastMode::Legacy
        };
        ScalarUDF::from(SparkDecimalCast::to_decimal(precision, scale, mode)).call(vec![expr])
    } else {
        cast(expr, target)
    }
}

// Research prototype: compute Spark's final-scale coefficient in one array pass.
// Valid inputs are Decimal128 with nonnegative scales. No Python runtime is used.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct FusedDecimalDivide {
    signature: datafusion_expr::Signature,
    precision: u8,
    scale: i8,
    factor: i256,
    factor128: Option<i128>,
    limit: i128,
    ansi: bool,
}

// The denominator is nonzero. If scaled multiplication overflows i256, the
// quotient cannot fit 38 digits: a representable quotient times a <=38-digit
// denominator (plus its remainder) needs at most 76 digits.
// Keep wide arithmetic outside the hot array loop and its register allocation.
#[inline(never)]
fn fused_decimal_wide_value(a: i128, b: i128, factor: i256) -> Option<i128> {
    let numerator = i256::from_i128(a).checked_mul(factor)?;
    let denominator = i256::from_i128(b);
    let quotient = numerator.checked_div(denominator)?;
    // Truncating division gives |q*b| <= |numerator| and |remainder| < |b|,
    // so this product and subtraction cannot overflow after checked_div succeeds.
    let remainder = numerator
        .wrapping_sub(quotient.wrapping_mul(denominator))
        .to_i128()?;
    // Rounding moves away from zero and cannot recover a quotient outside i128.
    let quotient = quotient.to_i128()?;
    let threshold = b.unsigned_abs().div_ceil(2);
    let step = if (a < 0) == (b < 0) { 1 } else { -1 };
    quotient.checked_add(if remainder.unsigned_abs() >= threshold {
        step
    } else {
        0
    })
}

fn fused_decimal_value(a: i128, b: i128, factor128: Option<i128>, factor: i256) -> Option<i128> {
    if let Some(numerator) = factor128.and_then(|factor| a.checked_mul(factor)) {
        let quotient = numerator.checked_div(b)?;
        let remainder = numerator - quotient * b;
        let threshold = b.unsigned_abs().div_ceil(2);
        let step = if (a < 0) == (b < 0) { 1 } else { -1 };
        quotient.checked_add(if remainder.unsigned_abs() >= threshold {
            step
        } else {
            0
        })
    } else {
        fused_decimal_wide_value(a, b, factor)
    }
}

impl datafusion_expr::ScalarUDFImpl for FusedDecimalDivide {
    fn name(&self) -> &str {
        "fused_decimal_divide"
    }

    fn signature(&self) -> &datafusion_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::Decimal128(self.precision, self.scale))
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        _info: &datafusion_expr::simplify::SimplifyContext,
    ) -> datafusion_common::Result<datafusion_expr::simplify::ExprSimplifyResult> {
        use datafusion_expr::simplify::ExprSimplifyResult;
        // Scalar NULL propagation precedes fallible CAST folding. Subqueries
        // retain their analyzer checks; keep the decorrelator's untyped sentinel.
        let sentinel = args
            .iter()
            .any(|arg| matches!(arg, Expr::Literal(ScalarValue::Null, _)));
        let scalar_null = args
            .iter()
            .any(|arg| matches!(arg, Expr::Literal(value, _) if value.is_null()))
            && !args.iter().any(Expr::contains_scalar_subquery);
        if sentinel || scalar_null {
            return Ok(ExprSimplifyResult::Simplified(lit(
                ScalarValue::Decimal128(None, self.precision, self.scale),
            )));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(
        &self,
        input: datafusion_expr::ScalarFunctionArgs,
    ) -> datafusion_common::Result<datafusion_expr::ColumnarValue> {
        use datafusion::arrow::array::{AsArray, Decimal128Builder};
        use datafusion::arrow::datatypes::Decimal128Type;
        use datafusion_expr::ColumnarValue;
        let arrays = ColumnarValue::values_to_arrays(&input.args)?;
        let [a, b] = arrays.as_slice() else {
            return Err(datafusion_common::DataFusionError::Internal(
                "expected two operands".into(),
            ));
        };
        let a = a.as_primitive::<Decimal128Type>();
        let b = b.as_primitive::<Decimal128Type>();
        let mut result = Decimal128Builder::with_capacity(a.len());
        for (a, b) in a.iter().zip(b.iter()) {
            let (Some(a), Some(b)) = (a, b) else {
                result.append_null();
                continue;
            };
            if b == 0 {
                if self.ansi {
                    return Err(ArrowError::DivideByZero.into());
                }
                result.append_null();
                continue;
            }
            match fused_decimal_value(a, b, self.factor128, self.factor)
                .filter(|v| *v >= -self.limit && *v <= self.limit)
            {
                Some(value) => result.append_value(value),
                None if self.ansi => {
                    return Err(ArrowError::ArithmeticOverflow(
                        "Spark decimal division result exceeds its precision".into(),
                    )
                    .into());
                }
                None => result.append_null(),
            }
        }
        let result = result
            .finish()
            .with_precision_and_scale(self.precision, self.scale)?;
        if input
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
        {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
    }
}

#[cfg(test)]
mod fused_null_tests {
    use super::*;
    use datafusion::optimizer::simplify_expressions::ExprSimplifier;
    use datafusion_expr::{LogicalPlanBuilder, scalar_subquery, simplify::SimplifyContext};

    #[test]
    fn fused_division_simplifies_empty_aggregate_null_only() -> datafusion_common::Result<()> {
        let info = SimplifyContext::builder().build();
        let simplifier = ExprSimplifier::new(info);
        for (precision, scale) in [(18, 4), (38, 38)] {
            let subquery = scalar_subquery(Arc::new(
                LogicalPlanBuilder::empty(true)
                    .project([lit(ScalarValue::Decimal128(Some(4), precision, scale))])?
                    .build()?,
            ));
            for ansi in [true, false] {
                let udf = ScalarUDF::from(FusedDecimalDivide {
                    signature: datafusion_expr::Signature::exact(
                        vec![DataType::Decimal128(precision, scale); 2],
                        datafusion_expr::Volatility::Immutable,
                    ),
                    precision: 38,
                    scale: 6,
                    factor: i256::from_i128(1_000_000),
                    factor128: Some(1_000_000),
                    limit: 10_i128.pow(38) - 1,
                    ansi,
                });
                let null = lit(ScalarValue::Null);
                for args in [
                    vec![null.clone(), subquery.clone()],
                    vec![subquery.clone(), null],
                ] {
                    assert_eq!(
                        simplifier.simplify(udf.call(args))?,
                        lit(ScalarValue::Decimal128(None, 38, 6)),
                    );
                }
                // SQL NULL must retain subquery errors; COUNT's zero retains
                // the divisor so it can still raise divide-by-zero in ANSI mode.
                for value in [None, Some(0)] {
                    let literal = lit(ScalarValue::Decimal128(value, precision, scale));
                    for args in [
                        vec![literal.clone(), subquery.clone()],
                        vec![subquery.clone(), literal],
                    ] {
                        let expr = udf.call(args);
                        assert_eq!(simplifier.simplify(expr.clone())?, expr);
                    }
                }
            }
        }
        Ok(())
    }
}

// Keep Arrow's vectorized float division, checking zero only on non-NULL rows.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkCheckedDivide {
    signature: datafusion_expr::Signature,
}

impl datafusion_expr::ScalarUDFImpl for SparkCheckedDivide {
    fn name(&self) -> &str {
        "spark_checked_divide"
    }

    fn signature(&self) -> &datafusion_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::Float64)
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        _info: &datafusion_expr::simplify::SimplifyContext,
    ) -> datafusion_common::Result<datafusion_expr::simplify::ExprSimplifyResult> {
        use datafusion_expr::simplify::ExprSimplifyResult;
        // Preserve the NULL propagation of the BinaryExpr this replaces, including
        // the untyped NULL sentinel used while decorrelating empty aggregates.
        if args
            .iter()
            .any(|arg| matches!(arg, Expr::Literal(value, _) if value.is_null()))
        {
            return Ok(ExprSimplifyResult::Simplified(lit(ScalarValue::Float64(
                None,
            ))));
        }
        // A proven nonzero constant needs no runtime zero check. Keep the native
        // expression so nullable arrays retain Arrow's vectorized scalar division.
        if matches!(&args[1], Expr::Literal(ScalarValue::Float64(Some(b)), _) if *b != 0.0) {
            let (left, right) = args.two()?;
            return Ok(ExprSimplifyResult::Simplified(left / right));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(
        &self,
        input: datafusion_expr::ScalarFunctionArgs,
    ) -> datafusion_common::Result<datafusion_expr::ColumnarValue> {
        use datafusion::arrow::compute::kernels::numeric::div;
        use datafusion::arrow::datatypes::Float64Type;
        use datafusion::physical_expr_common::datum::apply;
        let [left, right] = input.args.as_slice() else {
            return datafusion_common::internal_err!("spark_checked_divide requires two arguments");
        };
        apply(left, right, |left, right| {
            check_float_divisor::<Float64Type>(left, right)?;
            div(left, right)
        })
    }
}

// Division and remainder share this validity-aware zero check. It preserves
// scalar broadcasting and combines both array masks before rejecting a zero.
fn check_float_divisor<T: datafusion::arrow::datatypes::ArrowPrimitiveType>(
    left: &dyn datafusion::arrow::array::Datum,
    right: &dyn datafusion::arrow::array::Datum,
) -> Result<(), ArrowError> {
    use datafusion::arrow::array::{Array, ArrowNativeTypeOp, AsArray, BooleanArray};
    let (a, a_scalar) = left.get();
    let (b, b_scalar) = right.get();
    let a = a.as_primitive::<T>();
    let b = b.as_primitive::<T>();
    let has_zero = if b_scalar {
        b.is_valid(0) && b.value(0).is_zero() && a.null_count() != a.len()
    } else if a_scalar {
        a.is_valid(0) && BooleanArray::from_unary(b, |b| b.is_zero()).has_true()
    } else {
        if a.len() != b.len() {
            return Err(ArrowError::ComputeError(
                "division array lengths differ".into(),
            ));
        }
        const BLOCK_ROWS: usize = 64;
        if b.len() < BLOCK_ROWS {
            BooleanArray::from_binary(a, b, |_, b| b.is_zero()).has_true()
        } else {
            b.values()
                .chunks(BLOCK_ROWS)
                .enumerate()
                .any(|(block, values)| {
                    // The reduction lets full nonzero blocks skip validity checks.
                    values
                        .iter()
                        .fold(false, |found, value| found | value.is_zero())
                        && values.iter().enumerate().any(|(offset, value)| {
                            let row = block * BLOCK_ROWS + offset;
                            value.is_zero() && a.is_valid(row) && b.is_valid(row)
                        })
                })
        }
    };
    if has_zero {
        Err(ArrowError::DivideByZero)
    } else {
        Ok(())
    }
}

#[test]
fn checked_float_divisor_blocks_match_the_arrow_mask() {
    use datafusion::arrow::array::{ArrowNativeTypeOp, BooleanArray, PrimitiveArray};
    use datafusion::arrow::buffer::NullBuffer;
    use datafusion::arrow::datatypes::{ArrowPrimitiveType, Float32Type, Float64Type};

    fn compare<T: ArrowPrimitiveType>(nan: T::Native, negative_zero: T::Native) {
        for len in [63, 64, 65, 129] {
            for row in [0, 62, 63, 64, len - 1]
                .into_iter()
                .filter(|row| *row < len)
            {
                for zero in [T::Native::ZERO, negative_zero] {
                    for (left_valid, right_valid) in [(true, true), (true, false), (false, true)] {
                        let mut left_mask = vec![true; len + 2];
                        let mut right_mask = left_mask.clone();
                        let mut divisors = vec![T::Native::ONE; len + 2];
                        left_mask[row + 1] = left_valid;
                        right_mask[row + 1] = right_valid;
                        divisors[0] = T::Native::ZERO;
                        divisors[len + 1] = T::Native::ZERO;
                        divisors[(row + 1) % len + 1] = nan;
                        divisors[row + 1] = zero;
                        let left = PrimitiveArray::<T>::new(
                            vec![T::Native::ONE; len + 2].into(),
                            Some(NullBuffer::from(left_mask)),
                        )
                        .slice(1, len);
                        let right = PrimitiveArray::<T>::new(
                            divisors.into(),
                            Some(NullBuffer::from(right_mask)),
                        )
                        .slice(1, len);
                        let old_has_zero =
                            BooleanArray::from_binary(&left, &right, |_, b| b.is_zero()).has_true();
                        let new = check_float_divisor::<T>(&left, &right);
                        assert_eq!(old_has_zero, matches!(new, Err(ArrowError::DivideByZero)));
                        assert_eq!(old_has_zero, left_valid && right_valid);
                    }
                }
            }
        }
    }
    compare::<Float32Type>(f32::NAN, -0.0);
    compare::<Float64Type>(f64::NAN, -0.0);
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkCheckedModulo {
    signature: datafusion_expr::Signature,
}

impl SparkCheckedModulo {
    fn new() -> Self {
        Self {
            signature: datafusion_expr::Signature::user_defined(
                datafusion_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion_expr::ScalarUDFImpl for SparkCheckedModulo {
    fn name(&self) -> &str {
        "spark_checked_modulo"
    }
    fn signature(&self) -> &datafusion_expr::Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> datafusion_common::Result<Vec<DataType>> {
        let [left, right] = types else {
            return datafusion_common::internal_err!("spark_checked_modulo requires two arguments");
        };
        let (left, right) =
            datafusion_expr::binary::BinaryTypeCoercer::new(left, &Operator::Modulo, right)
                .get_input_types()?;
        Ok(vec![left, right])
    }
    fn return_type(&self, types: &[DataType]) -> datafusion_common::Result<DataType> {
        let [left, right] = types else {
            return datafusion_common::internal_err!("spark_checked_modulo requires two arguments");
        };
        datafusion_expr::binary::BinaryTypeCoercer::new(left, &Operator::Modulo, right)
            .get_result_type()
    }
    fn simplify(
        &self,
        args: Vec<Expr>,
        info: &datafusion_expr::simplify::SimplifyContext,
    ) -> datafusion_common::Result<datafusion_expr::simplify::ExprSimplifyResult> {
        use datafusion_expr::simplify::ExprSimplifyResult;
        if args
            .iter()
            .any(|arg| matches!(arg, Expr::Literal(value, _) if value.is_null()))
        {
            let types = args
                .iter()
                .map(|arg| info.get_data_type(arg))
                .collect::<datafusion_common::Result<Vec<_>>>()?;
            return Ok(ExprSimplifyResult::Simplified(lit(ScalarValue::try_from(
                &self.return_type(&types)?,
            )?)));
        }
        // Keep the nullable UDF boundary even for a nonzero constant divisor.
        Ok(ExprSimplifyResult::Original(args))
    }
    fn invoke_with_args(
        &self,
        input: datafusion_expr::ScalarFunctionArgs,
    ) -> datafusion_common::Result<datafusion_expr::ColumnarValue> {
        use datafusion::arrow::compute::kernels::numeric::rem;
        use datafusion::arrow::datatypes::{Float32Type, Float64Type};
        use datafusion::physical_expr_common::datum::apply;
        let [left, right] = input.args.as_slice() else {
            return datafusion_common::internal_err!("spark_checked_modulo requires two arguments");
        };
        apply(left, right, |left, right| {
            let check = match left.get().0.data_type() {
                DataType::Float32 => check_float_divisor::<Float32Type>(left, right),
                DataType::Float64 => check_float_divisor::<Float64Type>(left, right),
                // Arrow checks integer and Decimal zeros using both validity masks.
                _ => Ok(()),
            };
            check.and_then(|()| rem(left, right)).map_err(|error| {
                if matches!(error, ArrowError::DivideByZero) {
                    ArrowError::ComputeError("[REMAINDER_BY_ZERO] Remainder by zero".into())
                } else {
                    error
                }
            })
        })
    }
}

#[test]
fn checked_divide_masks_and_scalar_positions() -> datafusion_common::Result<()> {
    use datafusion::arrow::array::{AsArray, Float64Array};
    use datafusion::arrow::datatypes::{Field, Float64Type};
    use datafusion_common::config::ConfigOptions;
    use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
    let udf = SparkCheckedDivide {
        signature: datafusion_expr::Signature::exact(
            vec![DataType::Float64, DataType::Float64],
            datafusion_expr::Volatility::Immutable,
        ),
    };
    let run = |left, right, rows| {
        udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields: vec![Arc::new(Field::new("arg", DataType::Float64, true)); 2],
            number_rows: rows,
            return_field: Arc::new(Field::new("r", DataType::Float64, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
    };
    let array = |v| ColumnarValue::Array(Arc::new(Float64Array::from(v)));
    let scalar = |v| ColumnarValue::Scalar(ScalarValue::Float64(v));
    for (a, b, expected) in [
        (
            array(vec![None, Some(2.0), Some(4.0)]),
            array(vec![Some(0.0), None, Some(2.0)]),
            vec![None, None, Some(2.0)],
        ),
        (
            array(vec![None, Some(4.0)]),
            scalar(Some(2.0)),
            vec![None, Some(2.0)],
        ),
        (
            scalar(Some(4.0)),
            array(vec![None, Some(2.0)]),
            vec![None, Some(2.0)],
        ),
        (
            array(vec![None, None]),
            scalar(Some(-0.0)),
            vec![None, None],
        ),
        (
            scalar(None),
            array(vec![Some(-0.0), Some(0.0)]),
            vec![None, None],
        ),
        (array(vec![]), scalar(Some(0.0)), vec![]),
        (scalar(Some(4.0)), array(vec![]), vec![]),
    ] {
        let out = run(a, b, expected.len())?.into_array(expected.len())?;
        assert_eq!(
            out.as_primitive::<Float64Type>().iter().collect::<Vec<_>>(),
            expected
        );
    }
    assert!(matches!(
        run(scalar(None), scalar(Some(0.0)), 1)?,
        ColumnarValue::Scalar(ScalarValue::Float64(None))
    ));
    assert!(
        matches!(run(scalar(Some(4.0)), scalar(Some(2.0)), 1)?, ColumnarValue::Scalar(ScalarValue::Float64(Some(v))) if v == 2.0)
    );
    for zero in [0.0, -0.0] {
        for a in [0.0, 2.0, f64::NAN, f64::INFINITY] {
            assert!(
                run(scalar(Some(a)), scalar(Some(zero)), 1)
                    .unwrap_err()
                    .to_string()
                    .contains("Divide by zero")
            );
            assert!(
                run(
                    array(vec![None, Some(a)]),
                    array(vec![Some(zero), Some(zero)]),
                    2
                )
                .is_err()
            );
        }
    }
    Ok(())
}

// Spark promotes strings before operator-specific division/remainder coercion.
// DIV and pairs without a numeric peer retain their existing rules.
fn coerce_string_div_rem_operands(
    left: Expr,
    right: Expr,
    schema: &DFSchemaRef,
    ansi: bool,
    integral: bool,
    try_mode: bool,
) -> PlanResult<(Expr, Expr)> {
    let (Ok(left_type), Ok(right_type)) = (left.get_type(schema), right.get_type(schema)) else {
        return Ok((left, right));
    };
    if !left_type.is_string() && !right_type.is_string() {
        return Ok((left, right));
    }
    let peer = if left_type.is_string() {
        &right_type
    } else {
        &left_type
    };
    let target = if ansi && peer.is_signed_integer() {
        DataType::Int64
    } else {
        DataType::Float64
    };
    // The existing ANSI BIGINT cast already uses Spark's strict integer
    // syntax. DOUBLE needs Spark's parser for hexadecimal and suffix forms.
    if try_mode || !integral && peer.is_numeric() && target == DataType::Float64 {
        let (left, right, _) =
            promote_string_numeric_operands(left, right, &left_type, &right_type, ansi, try_mode)?;
        return Ok((left, right));
    }
    let wrong_type =
        ansi && (peer.is_string() || peer.is_null()) || integral && target == DataType::Float64;
    if wrong_type {
        // Legacy DIV widens integer peers but not FLOAT/NULL peers. Decimal
        // peers promote to DOUBLE. Preserve Spark's two distinct type errors.
        let condition = if !ansi
            && integral
            && (peer.is_signed_integer() || *peer == DataType::Float32 || peer.is_null())
        {
            "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES"
        } else {
            "DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE"
        };
        return Err(PlanError::invalid(format!(
            "[{condition}] unsupported string division/remainder operands"
        )));
    }
    if !(peer.is_numeric() || peer.is_string() || peer.is_null()) {
        return Ok((left, right));
    }
    let convert = |expr, data_type: &DataType| {
        if data_type.is_string() {
            // Long accepts ASCII control/space bytes and DEL. Ordinary DOUBLE
            // parsing trims only bytes through SPACE.
            let mut trim: String = (0_u8..=32).map(char::from).collect();
            if target == DataType::Int64 {
                trim.push('\u{7f}');
            }
            let expr = expr_fn::btrim(vec![expr, lit(trim)]);
            if ansi {
                cast(expr, target.clone())
            } else {
                try_cast(expr, target.clone())
            }
        } else if data_type != &target {
            cast(expr, target.clone())
        } else {
            expr
        }
    };
    Ok((convert(left, &left_type), convert(right, &right_type)))
}

fn spark_divide(input: ScalarFunctionInput, try_mode: bool) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (dividend, divisor) = arguments.two()?;

    let ansi_mode = function_context.plan_config.ansi_mode;
    let fail_on_error = ansi_mode && !try_mode;
    let (dividend, divisor) = coerce_string_div_rem_operands(
        dividend,
        divisor,
        function_context.schema,
        ansi_mode,
        false,
        try_mode,
    )?;
    let (dividend, divisor) =
        coerce_decimal_divide_operands(dividend, divisor, function_context.schema, ansi_mode);
    let dividend_type = dividend.get_type(function_context.schema);
    let divisor_type = divisor.get_type(function_context.schema);

    // Spark rejects a zero divisor of an interval in both ANSI modes.
    if let (Ok(interval), Ok(number)) = (&dividend_type, &divisor_type)
        && SparkIntervalScale::scales(interval, number)
    {
        return Ok(ScalarUDF::from(SparkIntervalScale::new(Operator::Divide))
            .call(vec![dividend, divisor]));
    }

    if let (Ok(DataType::Decimal128(p1, s1)), Ok(DataType::Decimal128(p2, s2))) =
        (&dividend_type, &divisor_type)
        && *s1 >= 0
        && *s2 >= 0
    {
        let (precision, scale) = spark_decimal_divide_type(*p1, *s1, *p2, *s2);
        let exponent = u32::try_from(i32::from(scale) + i32::from(*s2) - i32::from(*s1))
            .map_err(|_| PlanError::internal("negative decimal division exponent"))?;
        let factor = i256::from_i128(10)
            .checked_pow(exponent)
            .ok_or_else(|| PlanError::internal("decimal division scale factor overflow"))?;
        let udf = FusedDecimalDivide {
            signature: datafusion_expr::Signature::exact(
                vec![
                    DataType::Decimal128(*p1, *s1),
                    DataType::Decimal128(*p2, *s2),
                ],
                datafusion_expr::Volatility::Immutable,
            ),
            precision,
            scale,
            factor,
            factor128: 10_i128.checked_pow(exponent),
            limit: 10_i128.pow(u32::from(precision)) - 1,
            ansi: fail_on_error,
        };
        return Ok(ScalarUDF::from(udf).call(vec![dividend, divisor]));
    }

    // For a BIGINT dividend, the floating division result and zero check
    // are identical when the INT divisor is converted directly to DOUBLE.
    let (divisor, divisor_type) = if !try_mode
        && matches!(dividend_type, Ok(DataType::Int64))
        && let Expr::Cast(widening) = without_inherited_column_metadata(&divisor)
        && widening.field.data_type() == &DataType::Int64
        && matches!(
            without_inherited_column_metadata(&widening.expr),
            Expr::Column(_)
        )
        && widening
            .expr
            .get_type(function_context.schema)
            .is_ok_and(|ty| ty == DataType::Int32)
    {
        (widening.expr.as_ref().clone(), Ok(DataType::Int32))
    } else {
        (divisor, divisor_type)
    };

    if fail_on_error
        && [&dividend_type, &divisor_type].iter().all(|t| {
            t.as_ref()
                .is_ok_and(|t| t.is_integer() || t.is_floating() || *t == DataType::Null)
        })
    {
        return Ok(ScalarUDF::from(SparkCheckedDivide {
            signature: datafusion_expr::Signature::exact(
                vec![DataType::Float64, DataType::Float64],
                datafusion_expr::Volatility::Immutable,
            ),
        })
        .call(vec![
            cast(dividend, DataType::Float64),
            cast(divisor, DataType::Float64),
        ]));
    }

    // Apply runtime zero-divisor guard to the divisor before building the division expression.
    let effective_divisor_type = divisor_type.as_ref().cloned().unwrap_or(DataType::Int32);
    let divisor = if fail_on_error
        && matches!(dividend_type, Ok(DataType::Decimal128(_, _)))
        && matches!(divisor_type, Ok(DataType::Decimal128(_, _)))
    {
        // Arrow decimal division skips NULL rows and rejects non-NULL zero divisors.
        // A separate raise_error on the divisor would incorrectly reject NULL / 0.
        divisor
    } else {
        make_safe_divisor(
            divisor,
            &effective_divisor_type,
            fail_on_error,
            "Division by zero",
        )
    };

    let div_expr = match (&dividend_type, &divisor_type) {
        (Ok(DataType::Decimal128(p1, s1)), Ok(DataType::Decimal128(p2, s2))) => {
            let (result_precision, result_scale) = spark_decimal_divide_type(*p1, *s1, *p2, *s2);
            // Rescale the dividend so Arrow's quotient carries at least one digit past
            // Spark's scale. One guard digit is exactly enough for HALF_UP over a
            // truncating divide: the digit at `result_scale + 1` survives truncation, so
            // it decides the carry the same way the exact quotient would.
            let dividend_scale = (*s1).max(result_scale - (ARROW_DIV_SCALE_INCREMENT - 1));
            // Arrow's decimal `div` rescales the numerator to
            // `(p1 - s1) + dividend_scale + ARROW_DIV_SCALE_INCREMENT + s2` digits. When that
            // fits Decimal128 the quotient is computed in i128 (2-4x cheaper per row);
            // otherwise it widens to i256. The two are value-identical whenever the
            // intermediate does not overflow, so this is a pure performance gate.
            let intermediate_digits = i32::from(*p1) - i32::from(*s1)
                + i32::from(dividend_scale)
                + i32::from(ARROW_DIV_SCALE_INCREMENT)
                + i32::from(*s2);
            let (dividend_target, divisor_target) =
                if intermediate_digits <= i32::from(DECIMAL128_MAX_PRECISION) {
                    (
                        DataType::Decimal128(DECIMAL128_MAX_PRECISION, dividend_scale),
                        DataType::Decimal128(DECIMAL128_MAX_PRECISION, *s2),
                    )
                } else {
                    (
                        DataType::Decimal256(DECIMAL256_MAX_PRECISION, dividend_scale),
                        DataType::Decimal256(DECIMAL256_MAX_PRECISION, *s2),
                    )
                };
            let quotient = cast(dividend, dividend_target) / cast(divisor, divisor_target);
            let rounded = expr_fn::round(vec![quotient, lit(result_scale as i32)]);
            if fail_on_error {
                cast(
                    rounded,
                    DataType::Decimal128(result_precision, result_scale),
                )
            } else {
                try_cast(
                    rounded,
                    DataType::Decimal128(result_precision, result_scale),
                )
            }
        }
        // TODO: Casting DataType::Interval(_) to DataType::Int64 is not supported yet.
        //  Seems to be a bug in DataFusion.
        // TODO: Cast the precision and scale that matches the Spark's behavior after the division.
        //  See `test_divide` in python/pysail/tests/spark/test_math.py
        (Ok(DataType::Decimal128(_, _)), Ok(_))
        | (Ok(_), Ok(DataType::Decimal128(_, _)))
        | (Ok(DataType::Decimal256(_, _)), Ok(_))
        | (Ok(_), Ok(DataType::Decimal256(_, _)))
        | (Ok(DataType::Interval(IntervalUnit::YearMonth)), Ok(_))
        | (Ok(DataType::Interval(IntervalUnit::DayTime)), Ok(_)) => dividend / divisor,
        // Only divisors that `SparkIntervalScale::scales` rejects reach this native division.
        (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(_)) => {
            // Match duration because we cast Spark's DayTime interval to Duration.
            cast(
                cast(dividend, DataType::Int64) / divisor,
                DataType::Duration(TimeUnit::Microsecond),
            )
        }
        (Ok(_), Ok(_)) => cast(dividend, DataType::Float64) / cast(divisor, DataType::Float64),
        // TODO: In case getting the type fails, we don't want to fail the query.
        //  Future work is needed here, ideally we create something like `Operator::SparkDivide`.
        (Err(_), _) | (_, Err(_)) => dividend / divisor,
    };

    Ok(div_expr)
}

// The resolver decodes dictionary STRING columns before a numeric cast reads them.
fn is_dictionary_string_decode(expr: &Expr, schema: &DFSchemaRef) -> bool {
    let Expr::Cast(decode) = without_metadata_annotations(expr) else {
        return false;
    };
    matches!(without_metadata_annotations(&decode.expr), Expr::Column(_))
        && decode
            .expr
            .get_type(schema)
            .is_ok_and(|source| dictionary_string_type(&source) == Some(decode.field.data_type()))
}

// Spark evaluates the divisor first when converting local VALUES. Restrict
// the added check to strict string/numeric-column casts, including integer widening.
// Non-ANSI DIV lowers its divisor through NULLIF and does not match this shape.
pub(crate) fn column_cast(expr: &Expr, schema: &DFSchemaRef) -> bool {
    match without_metadata_annotations(expr) {
        Expr::Cast(cast) if cast.field.data_type().is_numeric() => {
            // Preserve the same local-column boundary after the CAST resolver
            // adds its native whitespace normalization. Do not unwrap other functions.
            let input = match cast.expr.as_ref() {
                Expr::ScalarFunction(f)
                    if f.func
                        .inner()
                        .is::<datafusion::functions::string::btrim::BTrimFunc>()
                        && matches!(f.args.as_slice(), [_, Expr::Literal(
                            ScalarValue::Utf8(Some(trim))
                            | ScalarValue::LargeUtf8(Some(trim))
                            | ScalarValue::Utf8View(Some(trim)), _)]
                            if trim.bytes().eq(0_u8..=32)
                                || trim.bytes().eq((0_u8..=32).chain([127]))) =>
                {
                    if is_dictionary_string_decode(&f.args[0], schema) {
                        return true;
                    }
                    &f.args[0]
                }
                expr => expr,
            };
            match without_metadata_annotations(input) {
                Expr::Column(_) => input
                    .get_type(schema)
                    .is_ok_and(|t| t.is_string() || t.is_numeric()),
                expr => column_cast(expr, schema),
            }
        }
        Expr::ScalarFunction(f)
            if f.func.inner().downcast_ref::<SparkDecimalCast>()
                .is_some_and(|cast| cast.mode() == DecimalCastMode::Ansi)
                || f.func.inner().downcast_ref::<SparkCastStringToInteger>()
                    .is_some_and(|cast| cast.mode() == StringIntegerCastMode::Ansi)
                || f.func.inner().downcast_ref::<SparkCastNumericToInteger>()
                    .is_some_and(|cast| !cast.is_try()) =>
        {
            matches!(f.args.as_slice(), [input]
                if matches!(without_metadata_annotations(input), Expr::Column(_))
                    || column_cast(input, schema)
                    || (f.func.inner().is::<SparkCastStringToInteger>()
                        && is_dictionary_string_decode(input, schema)))
        }
        Expr::ScalarFunction(f) if f.func.inner().is::<SparkCastStringToFloat>() => {
            matches!(f.args.as_slice(), [input]
                if matches!(without_metadata_annotations(input), Expr::Column(_))
                    || is_dictionary_string_decode(input, schema))
        }
        Expr::ScalarFunction(f)
            if f.func.inner().is::<sail_function::scalar::spark_cast_string_to_decimal::SparkCastStringToDecimal>() =>
        {
            matches!(f.args.as_slice(), [expr] if matches!(without_metadata_annotations(expr), Expr::Column(_)))
        }
        _ => false,
    }
}

fn is_infallible_scan_operand(expr: &Expr, input: &LogicalPlan, schema: &DFSchemaRef) -> bool {
    let expr = without_inherited_column_metadata(expr);
    match expr {
        Expr::Column(column) => passthrough_column_origin(input, column).is_ok_and(
            |(origin, _)| matches!(origin, LogicalPlan::TableScan(scan) if scan.source.get_logical_plan().is_none()),
        ),
        Expr::Cast(cast) => {
            matches!(
                (cast.expr.get_type(schema).ok(), cast.field.data_type()),
                (Some(DataType::Int32), DataType::Int64 | DataType::Float64)
                    | (Some(DataType::Int64), DataType::Float64)
            ) && is_infallible_scan_operand(&cast.expr, input, schema)
        }
        Expr::ScalarFunction(function) if function.func.inner().is::<SparkDecimalCast>() => {
            let [value] = function.args.as_slice() else {
                return false;
            };
            let fits = match (value.get_type(schema).ok(), expr.get_type(schema).ok()) {
                (
                    Some(DataType::Decimal128(source_precision, source_scale)),
                    Some(DataType::Decimal128(precision, scale)),
                ) => source_scale == scale && source_precision <= precision
                    && precision <= DECIMAL128_MAX_PRECISION,
                (Some(DataType::Int32), Some(DataType::Decimal128(precision, scale))) => {
                    scale >= 0 && precision <= DECIMAL128_MAX_PRECISION
                        && i16::from(precision) - i16::from(scale) >= 10
                }
                _ => false,
            };
            fits && is_infallible_scan_operand(value, input, schema)
        }
        _ => false,
    }
}

// Division/remainder evaluate the divisor first; other arithmetic evaluates
// the left operand first. Guard fallible column CASTs with native CASE.
pub(crate) fn guard_cast_arithmetic(
    expr: Expr,
    schema: &DFSchemaRef,
    projection_input: Option<&LogicalPlan>,
) -> datafusion_common::Result<datafusion_common::tree_node::Transformed<Expr>> {
    use datafusion_common::tree_node::Transformed;
    fn simple(expr: &Expr) -> bool {
        match without_metadata_annotations(expr) {
            Expr::Column(_) | Expr::Literal(_, _) => true,
            Expr::Cast(cast) => simple(&cast.expr),
            Expr::TryCast(cast) => simple(&cast.expr),
            Expr::Alias(alias) => simple(&alias.expr),
            Expr::ScalarFunction(f)
                if f.func.inner().is::<SparkDecimalCast>()
                    || f.func.inner().is::<SparkCastNumericToInteger>() =>
            {
                matches!(f.args.as_slice(), [expr] if simple(expr))
            }
            _ => false,
        }
    }
    if let Expr::ScalarFunction(function) = &expr
        && let Some(checked) = function
            .func
            .inner()
            .downcast_ref::<SparkCheckedArithmetic>()
        && function.func.inner().short_circuits_on_null_first_arg()
        && let [left, right] = function.args.as_slice()
        && projection_input.is_some_and(|input| {
            [left, right].iter().all(|operand| {
                is_infallible_scan_operand(without_metadata_annotations(operand), input, schema)
            })
        })
    {
        // The checked kernel already combines the operand validity masks.
        let checked = ScalarUDF::from(checked.with_infallible_right());
        return Ok(Transformed::yes(checked.call(function.args.clone())));
    }
    let args = match &expr {
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::Divide | Operator::Modulo) => {
            Some((
                binary.left.as_ref(),
                binary.right.as_ref(),
                binary.op == Operator::Divide,
            ))
        }
        Expr::BinaryExpr(binary)
            if matches!(
                binary.op,
                Operator::Plus | Operator::Minus | Operator::Multiply
            ) =>
        {
            Some((binary.right.as_ref(), binary.left.as_ref(), true))
        }
        Expr::ScalarFunction(f)
            if f.func.inner().is::<SparkCheckedDivide>()
                || f.func.inner().is::<FusedDecimalDivide>()
                || f.func.inner().is::<SparkCheckedModulo>()
                || f.func.inner().is::<SparkIntegerDivide>() =>
        {
            Some((
                &f.args[0],
                &f.args[1],
                f.func.inner().is::<SparkCheckedDivide>()
                    || f.func.inner().is::<FusedDecimalDivide>(),
            ))
        }
        _ => None,
    };
    if let Some((left, right, supports_scan_guard_elision)) = args {
        let cast = column_cast(left, schema);
        if cast && (simple(right) || column_cast(right, schema)) && right.nullable(schema)? {
            // A scan column and a widening cast cannot hide a deferred expression error.
            if supports_scan_guard_elision
                && projection_input.is_some_and(|input| {
                    is_infallible_scan_operand(left, input, schema)
                        && is_infallible_scan_operand(right, input, schema)
                })
            {
                return Ok(Transformed::no(expr));
            }
            let data_type = expr.get_type(schema)?;
            // ponytail: live rows repeat the simple divisor; a physical selection
            // node can avoid that copy if the recorded CAST cost warrants it.
            return Ok(Transformed::yes(
                datafusion_expr::expr_fn::when(
                    right.clone().is_null(),
                    lit(ScalarValue::try_new_null(&data_type)?),
                )
                .otherwise(expr)?,
            ));
        }
    }
    Ok(Transformed::no(expr))
}

pub(crate) fn integer_divide_args<'a>(
    expr: &'a Expr,
    schema: &DFSchemaRef,
) -> Option<(&'a Expr, &'a Expr, bool)> {
    match without_metadata_annotations(expr) {
        Expr::ScalarFunction(f) if f.func.inner().is::<SparkIntegerDivide>() => Some((
            &f.args[0],
            &f.args[1],
            f.func
                .inner()
                .downcast_ref::<SparkIntegerDivide>()
                .unwrap()
                .ansi,
        )),
        Expr::BinaryExpr(binary)
            if binary.op == Operator::Divide
                && [&binary.left, &binary.right]
                    .iter()
                    .all(|arg| arg.get_type(schema).is_ok_and(|t| t.is_signed_integer())) =>
        {
            Some((&binary.left, &binary.right, true))
        }
        _ => None,
    }
}

/// Returns the integral part of the division of dividend by divisor.
///
/// Arguments:
///   - dividend: An expression that evaluates to a numeric or interval.
///   - divisor: A matching interval type if dividend is an interval, a numeric otherwise.
///
/// Returns:
///   A BIGINT
///
fn spark_div(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (dividend, divisor) = arguments.two()?;
    let (dividend, divisor) = coerce_string_div_rem_operands(
        dividend,
        divisor,
        function_context.schema,
        function_context.plan_config.ansi_mode,
        true,
        false,
    )?;

    let dividend_type = dividend.get_type(function_context.schema);
    let divisor_type = divisor.get_type(function_context.schema);
    // Spark rejects floating DIV before constant folding or zero handling.
    if [&dividend_type, &divisor_type]
        .iter()
        .any(|data_type| data_type.as_ref().is_ok_and(DataType::is_floating))
    {
        return Err(PlanError::invalid(
            "DIV does not accept floating-point operands",
        ));
    }

    let integer_operands = matches!((&dividend_type, &divisor_type), (Ok(left), Ok(right))
        if [left, right].iter().all(|t| t.is_signed_integer() || **t == DataType::Null));
    let decimal_operands = matches!(
        (&dividend_type, &divisor_type),
        (
            Ok(DataType::Decimal128(_, _)),
            Ok(DataType::Decimal128(_, _))
        )
    );
    // Native integer/Decimal kernels check zero only on live rows. Keep the
    // existing lowering for intervals and unresolved operands.
    if !integer_operands && !decimal_operands && is_zero_literal(&divisor) {
        if function_context.plan_config.ansi_mode {
            return Err(PlanError::ArrowError(ArrowError::DivideByZero));
        } else {
            return Ok(Expr::Literal(ScalarValue::Null, None));
        }
    }

    if integer_operands {
        // Keep equal small widths for the widening kernel; mixed widths use BIGINT.
        let input_type = match (&dividend_type, &divisor_type) {
            (Ok(left), Ok(right)) if left == right && left.is_signed_integer() => left.clone(),
            _ => DataType::Int64,
        };
        let coerce = |expr, data_type: &datafusion_common::Result<DataType>| {
            if data_type
                .as_ref()
                .is_ok_and(|data_type| *data_type == input_type)
            {
                expr
            } else {
                cast(expr, input_type.clone())
            }
        };
        let dividend = coerce(dividend, &dividend_type);
        let divisor = coerce(divisor, &divisor_type);
        let divisor = if function_context.plan_config.ansi_mode {
            divisor
        } else {
            expr_fn::nullif(divisor, lit(ScalarValue::new_zero(&input_type)?))
        };
        return Ok(ScalarUDF::from(SparkIntegerDivide {
            ansi: function_context.plan_config.ansi_mode,
            signature: datafusion_expr::Signature::exact(
                vec![input_type; 2],
                datafusion_expr::Volatility::Immutable,
            ),
        })
        .call(vec![dividend, divisor]));
    }

    let ansi_mode = function_context.plan_config.ansi_mode;

    // Native Decimal division, like integer division, checks only live zeros.
    // A separate divisor CASE hides a NULL divisor from scalar CAST pruning.
    let effective_divisor_type = divisor_type.as_ref().cloned().unwrap_or(DataType::Int32);
    let divisor = if ansi_mode && decimal_operands {
        divisor
    } else {
        make_safe_divisor(
            divisor,
            &effective_divisor_type,
            ansi_mode,
            "Division by zero",
        )
    };

    let div_expr = match (&dividend_type, &divisor_type) {
        // TODO: Casting DataType::Interval(_) to DataType::Int64 is not supported yet.
        //  Seems to be a bug in DataFusion.
        (Ok(DataType::Duration(_)), Ok(DataType::Duration(_))) => {
            // Match duration because we cast Spark's DayTime interval to Duration.
            cast(dividend, DataType::Int64) / cast(divisor, DataType::Int64)
        }
        // Handle Interval / Interval division using custom UDF
        (Ok(DataType::Interval(_)), Ok(DataType::Interval(_))) => {
            let interval_div = Arc::new(ScalarUDF::from(SparkIntervalDiv::new()));
            Expr::ScalarFunction(expr::ScalarFunction {
                func: interval_div,
                args: vec![dividend, divisor],
            })
        }
        // TODO: In case getting the type fails, we don't want to fail the query.
        //  Future work is needed here, ideally we create something like `Operator::SparkDivide`.
        (Ok(_), Ok(_)) | (Err(_), _) | (_, Err(_)) => dividend / divisor,
    };

    Ok(cast(div_expr, DataType::Int64))
}

#[tokio::test]
async fn div_rejects_floating_types_before_zero_folding() {
    use crate::config::PlanConfig;
    use crate::function::common::FunctionContextInput;
    use datafusion::prelude::SessionContext;
    use datafusion_common::DFSchema;

    let ctx = SessionContext::new();
    let schema = Arc::new(DFSchema::empty());
    for ansi_mode in [true, false] {
        let config = Arc::new(PlanConfig {
            ansi_mode,
            ..Default::default()
        });
        let resolve = |left, right| {
            spark_div(ScalarFunctionInput {
                arguments: vec![left, right],
                function_context: FunctionContextInput {
                    argument_display_names: &[],
                    plan_config: &config,
                    session_context: &ctx,
                    schema: &schema,
                },
            })
        };
        for data_type in [DataType::Float16, DataType::Float32, DataType::Float64] {
            for (left, right) in [
                (cast(lit(7), data_type.clone()), lit(0)),
                (lit(7), cast(lit(0), data_type.clone())),
                (cast(lit(ScalarValue::Null), data_type.clone()), lit(0)),
                (lit(0), cast(lit(2), data_type)),
            ] {
                assert!(
                    matches!(resolve(left, right), Err(PlanError::InvalidArgument(message))
                    if message == "DIV does not accept floating-point operands")
                );
            }
        }
        for (value, expected) in [
            (ScalarValue::Int8(Some(i8::MIN)), 128_i64),
            (ScalarValue::Int16(Some(i16::MIN)), 32768),
            (ScalarValue::Int32(Some(i32::MIN)), 2147483648),
        ] {
            let data_type = value.data_type();
            for divisor in [-3, -2, -1, 1, 2, 3] {
                let expr =
                    resolve(lit(value.clone()), cast(lit(divisor), data_type.clone())).unwrap();
                let batches = ctx
                    .sql("SELECT 1")
                    .await
                    .unwrap()
                    .select(vec![expr])
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let values = batches[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .unwrap();
                assert_eq!(values.value(0), -expected / i64::from(divisor));
            }
        }
        for data_type in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
        ] {
            for right_type in [data_type.clone(), DataType::Int64] {
                for (left, right) in [(None, Some(0)), (Some(7), Some(0)), (Some(7), None)] {
                    let expr = resolve(
                        cast(lit(ScalarValue::Int64(left)), data_type.clone()),
                        cast(lit(ScalarValue::Int64(right)), right_type.clone()),
                    )
                    .unwrap();
                    assert_eq!(expr.get_type(&schema).unwrap(), DataType::Int64);
                    let result = ctx
                        .sql("SELECT 1")
                        .await
                        .unwrap()
                        .select(vec![expr])
                        .unwrap()
                        .collect()
                        .await;
                    if ansi_mode && left.is_some() && right == Some(0) {
                        assert!(result.unwrap_err().to_string().contains("Divide by zero"));
                    } else {
                        let batches = result.unwrap();
                        assert_eq!(
                            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
                            ScalarValue::Int64(None),
                        );
                    }
                }
            }
        }
        assert!(resolve(lit(7), lit(2)).is_ok());
        assert!(
            resolve(
                lit(ScalarValue::Decimal128(Some(750), 12, 2)),
                lit(ScalarValue::Decimal128(Some(200), 12, 2)),
            )
            .is_ok()
        );
    }
}

fn power(base: Expr, exponent: Expr) -> Expr {
    cast(expr_fn::power(base, exponent), DataType::Float64)
}

fn hypot(expr1: Expr, expr2: Expr) -> Expr {
    let sum_squared = expr1.clone() * expr1 + expr2.clone() * expr2;
    cast(expr_fn::sqrt(sum_squared), DataType::Float64)
}

fn positive(expr: Expr) -> Expr {
    expr
}

fn rint(expr: Expr) -> Expr {
    cast(expr_fn::round(vec![expr]), DataType::Float64)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct PositiveDoubleOrNull;

impl ScalarUDFImpl for PositiveDoubleOrNull {
    fn name(&self) -> &str {
        "spark_positive_double_or_null"
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: std::sync::LazyLock<Signature> = std::sync::LazyLock::new(|| {
            Signature::exact(vec![DataType::Float64], Volatility::Immutable)
        });
        &SIGNATURE
    }

    fn return_type(&self, _args: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        let [value] = datafusion_common::utils::take_function_args(self.name(), args.args)?;
        let zero = ColumnarValue::Scalar(ScalarValue::Float64(Some(0.0)));
        match (apply_cmp(Operator::Gt, &value, &zero)?, value) {
            (ColumnarValue::Array(positive), ColumnarValue::Array(value)) => {
                let positive = NullBuffer::new(positive.as_boolean().values().clone());
                if positive.null_count() == 0 {
                    return Ok(ColumnarValue::Array(value));
                }
                let value = value.as_primitive::<Float64Type>();
                let nulls = NullBuffer::union(value.nulls(), Some(&positive));
                Ok(ColumnarValue::Array(Arc::new(Float64Array::new(
                    value.values().clone(),
                    nulls,
                ))))
            }
            (ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))), value) => Ok(value),
            (ColumnarValue::Scalar(ScalarValue::Boolean(_)), _) => {
                Ok(ColumnarValue::Scalar(ScalarValue::Float64(None)))
            }
            _ => datafusion_common::internal_err!(
                "{} got an unexpected comparison result",
                self.name()
            ),
        }
    }
}

fn log_argument(value: Expr, schema: &DFSchema, adjust: impl FnOnce(Expr) -> Expr) -> Expr {
    let plain_double_column = matches!(&value, Expr::Column(_))
        && matches!(value.get_type(schema), Ok(DataType::Float64));
    let expr = adjust(cast(value, DataType::Float64));
    if plain_double_column {
        // Use the same comparison as CASE and share the existing values buffer.
        return ScalarUDF::from(PositiveDoubleOrNull).call(vec![expr]);
    }
    Expr::Case(expr::Case {
        expr: None,
        when_then_expr: vec![(Box::new(expr.clone().gt(lit(0_f64))), Box::new(expr))],
        else_expr: None,
    })
}

#[inline]
fn eulers_constant() -> Expr {
    lit(std::f64::consts::E)
}

fn ceil_floor(input: ScalarFunctionInput, name: &str) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let ansi_mode = function_context.plan_config.ansi_mode;
    // DataFusion bug: `ReturnTypeArgs.scalar_arguments` is None if scalar argument is nested
    let arguments = if arguments.len() == 2 {
        let (arg, target_scale) = arguments.two()?;
        let target_scale = match target_scale {
            Expr::Literal(_, _) => Ok(target_scale),
            Expr::Negative(negative) => {
                if let Expr::Literal(scalar, metadata) = *negative {
                    match scalar {
                        ScalarValue::Int8(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -v as i32)),
                            metadata,
                        )),
                        ScalarValue::Int16(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -v as i32)),
                            metadata,
                        )),
                        ScalarValue::Int32(v) => {
                            Ok(Expr::Literal(ScalarValue::Int32(v.map(|v| -v)), metadata))
                        }
                        ScalarValue::Int64(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt8(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt16(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt32(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt64(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        other => Err(generic_exec_err(
                            "ceil",
                            format!("Target scale must be Integer literal, got {other}").as_str(),
                        )),
                    }
                } else {
                    Err(generic_exec_err(
                        "ceil",
                        format!("Target scale must be Integer literal, got {negative}").as_str(),
                    ))
                }
            }
            _ => Err(generic_exec_err(
                "ceil",
                format!("Target scale must be Integer literal, got {target_scale}").as_str(),
            )),
        }?;
        vec![arg, target_scale]
    } else {
        arguments
    };
    let func = if matches!(name.to_lowercase().trim(), "ceil") {
        Arc::new(ScalarUDF::from(SparkCeil::new(ansi_mode)))
    } else {
        Arc::new(ScalarUDF::from(SparkFloor::new(ansi_mode)))
    };
    Ok(Expr::ScalarFunction(expr::ScalarFunction {
        func,
        args: arguments,
    }))
}

fn unary_log(input: ScalarFunctionInput, function: impl FnOnce(Expr) -> Expr) -> PlanResult<Expr> {
    Ok(function(log_argument(
        input.arguments.one()?,
        input.function_context.schema,
        std::convert::identity,
    )))
}

fn log(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let (base, value) = input.arguments.two()?;
    Ok(expr_fn::log(
        cast(base, DataType::Float64),
        log_argument(value, input.function_context.schema, std::convert::identity),
    ))
}

fn log1p(input: ScalarFunctionInput) -> PlanResult<Expr> {
    Ok(expr_fn::ln(log_argument(
        input.arguments.one()?,
        input.function_context.schema,
        |value| value + lit(1.0_f64),
    )))
}

fn double(func: impl Fn(Expr) -> Expr) -> impl Fn(Expr) -> Expr {
    move |arg: Expr| func(cast(arg, DataType::Float64))
}

fn double2(func: impl Fn(Expr, Expr) -> Expr) -> impl Fn(Expr, Expr) -> Expr {
    move |arg1: Expr, arg2| func(cast(arg1, DataType::Float64), cast(arg2, DataType::Float64))
}

#[test]
fn checked_modulo_respects_slices_nulls_and_scalar_positions() -> datafusion_common::Result<()> {
    use datafusion::arrow::array::{Array, Float64Array};
    use datafusion::arrow::buffer::NullBuffer;
    use datafusion::arrow::compute::cast as cast_array;
    use datafusion::arrow::datatypes::Field;
    use datafusion_common::config::ConfigOptions;
    use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
    for data_type in [DataType::Float32, DataType::Float64] {
        let udf = SparkCheckedModulo::new();
        let scalar = |v| -> datafusion_common::Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(
                ScalarValue::Float64(v).cast_to(&data_type)?,
            ))
        };
        let array = |values: Vec<f64>,
                     valid: Vec<bool>,
                     offset,
                     len|
         -> datafusion_common::Result<ColumnarValue> {
            let a =
                Float64Array::new(values.into(), Some(NullBuffer::from(valid))).slice(offset, len);
            Ok(ColumnarValue::Array(cast_array(&a, &data_type)?))
        };
        let run = |left: ColumnarValue, right: ColumnarValue, len, host_ansi| {
            let mut config = ConfigOptions::default();
            config.execution.enable_ansi_mode = host_ansi;
            udf.invoke_with_args(ScalarFunctionArgs {
                args: vec![left, right],
                number_rows: len,
                arg_fields: vec![
                    Arc::new(Field::new("a", data_type.clone(), true)),
                    Arc::new(Field::new("b", data_type.clone(), true)),
                ],
                return_field: Arc::new(Field::new("r", data_type.clone(), true)),
                config_options: Arc::new(config),
            })
        };
        for host_ansi in [false, true] {
            for (a, b, n, expected) in [
                (scalar(None)?, scalar(Some(-0.0))?, 1, vec![None]),
                (scalar(Some(-5.0))?, scalar(Some(2.0))?, 1, vec![Some(-1.0)]),
                (
                    array(vec![99.0, 5.0, 5.0], vec![true, false, true], 1, 2)?,
                    array(vec![1.0, -0.0, 2.0], vec![true, true, true], 1, 2)?,
                    2,
                    vec![None, Some(1.0)],
                ),
                (
                    array(vec![99.0, 5.0, 5.0], vec![true, false, false], 1, 2)?,
                    scalar(Some(0.0))?,
                    2,
                    vec![None, None],
                ),
                (
                    scalar(None)?,
                    array(vec![0.0, -0.0], vec![true, true], 0, 2)?,
                    2,
                    vec![None, None],
                ),
                (
                    scalar(Some(5.0))?,
                    array(vec![0.0, 2.0], vec![false, true], 0, 2)?,
                    2,
                    vec![None, Some(1.0)],
                ),
                (array(vec![], vec![], 0, 0)?, scalar(Some(0.0))?, 0, vec![]),
            ] {
                let result = run(a, b, n, host_ansi)?.into_array(n)?;
                assert_eq!(result.data_type(), &data_type);
                let values = cast_array(&result, &DataType::Float64)?;
                assert_eq!(
                    values
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .iter()
                        .collect::<Vec<_>>(),
                    expected
                );
            }
            assert!(matches!(
                run(scalar(Some(5.0))?, scalar(Some(2.0))?, 1, host_ansi)?,
                ColumnarValue::Scalar(_)
            ));
            for zero in [0.0, -0.0] {
                for value in [0.0, 5.0, f64::NAN, f64::INFINITY] {
                    let error = run(scalar(Some(value))?, scalar(Some(zero))?, 1, host_ansi)
                        .unwrap_err()
                        .to_string();
                    assert!(error.contains("[REMAINDER_BY_ZERO]"), "{error}");
                    assert!(
                        run(
                            array(vec![0.0, value], vec![false, true], 0, 2)?,
                            array(vec![zero, zero], vec![true, true], 0, 2)?,
                            2,
                            host_ansi
                        )
                        .is_err()
                    );
                }
            }
        }
    }
    Ok(())
}

/// Modulo checks zero only after NULL propagation, and preserves native kernels.
fn spark_modulo(input: ScalarFunctionInput, try_mode: bool) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (dividend, divisor) = arguments.two()?;
    let ansi_mode = function_context.plan_config.ansi_mode;
    let fail_on_error = ansi_mode && !try_mode;
    let (dividend, divisor) = coerce_string_div_rem_operands(
        dividend,
        divisor,
        function_context.schema,
        ansi_mode,
        false,
        try_mode,
    )?;
    let (dividend, divisor) = match (
        dividend.get_type(function_context.schema),
        divisor.get_type(function_context.schema),
    ) {
        (Ok(DataType::Null), Ok(DataType::Null)) => (
            cast(dividend, DataType::Float64),
            cast(divisor, DataType::Float64),
        ),
        (Ok(left_type), Ok(right_type)) => {
            let (dividend, divisor) = coerce_spark_arithmetic_operands(
                dividend,
                divisor,
                &left_type,
                &right_type,
                ansi_mode,
            );
            if is_decimal_type(&left_type) || is_decimal_type(&right_type) {
                coerce_decimal_peer_operand(dividend, divisor, function_context.schema)
            } else {
                (dividend, divisor)
            }
        }
        _ => (dividend, divisor),
    };
    let modulo = |left, right| {
        spark_decimal_arithmetic(
            left,
            right,
            Operator::Modulo,
            function_context.schema,
            fail_on_error,
        )
    };
    let data_type = modulo(dividend.clone(), divisor.clone()).get_type(function_context.schema)?;
    if !fail_on_error && is_zero_literal(&divisor) {
        // A zero divisor in legacy and TRY mode skips the dividend, but
        // still has the declared remainder result type.
        return Ok(lit(ScalarValue::try_from(&data_type)?));
    }
    if fail_on_error {
        return Ok(modulo(dividend, divisor));
    }
    let divisor_type = divisor.get_type(function_context.schema)?;
    let divisor = make_safe_divisor(divisor, &divisor_type, false, "Remainder by zero");
    Ok(modulo(dividend, divisor))
}

fn spark_abs(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = SparkAbs::new(ansi_mode);
    let argument_types = input
        .arguments
        .iter()
        .map(|argument| argument.get_type(input.function_context.schema))
        .collect::<Result<Vec<_>, _>>()?;
    udf.coerce_types(&argument_types).map_err(|error| {
        let condition = if argument_types.len() != 1 {
            "WRONG_NUM_ARGS.WITHOUT_SUGGESTION"
        } else {
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"
        };
        PlanError::invalid(format!("[{condition}] {error}"))
    })?;
    let udf = ScalarUDF::from(udf);
    // Expose the implicit string CAST's nullable field before native type coercion.
    let arguments = if argument_types[0].is_string() {
        vec![
            ScalarUDF::from(SparkCastStringToFloat::try_new(
                DataType::Float64,
                !ansi_mode,
            )?)
            .call(input.arguments),
        ]
    } else {
        input.arguments
    };
    Ok(udf.call(arguments))
}

fn spark_bin(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(SparkBin::new(ansi_mode));
    Ok(udf.call(input.arguments))
}

fn spark_pmod(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(SparkPmod::new(ansi_mode));
    Ok(udf.call(input.arguments))
}

/// Negate a numeric literal at planning time so a constant operand stays a
/// literal (some functions, e.g. `ceil`/`floor` target scale, require a literal
/// argument and run before the optimizer would fold a `SparkNegative` call).
/// Returns `None` when the value is not a foldable numeric literal or the
/// negation overflows (e.g. `-INT_MIN`), leaving such cases to the runtime UDF.
fn negate_literal(arg: &Expr) -> Option<Expr> {
    let Expr::Literal(value, _) = arg else {
        return None;
    };
    let negated = match value {
        ScalarValue::Int8(Some(v)) => ScalarValue::Int8(Some(v.checked_neg()?)),
        ScalarValue::Int16(Some(v)) => ScalarValue::Int16(Some(v.checked_neg()?)),
        ScalarValue::Int32(Some(v)) => ScalarValue::Int32(Some(v.checked_neg()?)),
        ScalarValue::Int64(Some(v)) => ScalarValue::Int64(Some(v.checked_neg()?)),
        ScalarValue::Float32(Some(v)) => ScalarValue::Float32(Some(-v)),
        ScalarValue::Float64(Some(v)) => ScalarValue::Float64(Some(-v)),
        _ => return None,
    };
    Some(lit(negated))
}

/// Spark unary minus / `negative(x)`. ANSI intervals go through `SparkIntervalNegate`,
/// other durations through `NegateDuration`; everything else uses `SparkNegative`, which
/// honors the ANSI overflow semantics with `ansi_mode` baked at planning time.
fn spark_unary_negate(arg: Expr, ansi_mode: bool, schema: &DFSchemaRef) -> Expr {
    match arg.get_type(schema) {
        // Spark raises the same interval overflow for the minimum in both ANSI modes.
        Ok(data_type) if SparkIntervalNegate::negates(&data_type) => {
            ScalarUDF::from(SparkIntervalNegate::new()).call(vec![arg])
        }
        // DataFusion's `Negative` doesn't support Duration types, so route those
        // to the dedicated UDF.
        Ok(DataType::Duration(_)) => ScalarUDF::from(NegateDuration::new()).call(vec![arg]),
        // Spark's unary minus coerces strings to DOUBLE before negating. The
        // cast honors ANSI mode: an invalid string is NULL under ANSI off and
        // errors under ANSI on. (Without this, the `SparkNegative` signature
        // would coerce the string to an interval instead.)
        Ok(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => {
            let casted = if ansi_mode {
                cast(arg, DataType::Float64)
            } else {
                try_cast(arg, DataType::Float64)
            };
            ScalarUDF::from(SparkNegative::new(ansi_mode)).call(vec![casted])
        }
        // Floating-point negation never overflows and is identical in both ANSI
        // modes, so use the native (vectorized, foldable) operator.
        Ok(DataType::Float16 | DataType::Float32 | DataType::Float64) => {
            Expr::Negative(Box::new(arg))
        }
        // A negated numeric literal folds to a literal so constant-arg functions
        // (e.g. `ceil`/`floor` target scale) still see a constant; overflow
        // (`-INT_MIN`) can't fold and falls through to the runtime UDF.
        _ => match negate_literal(&arg) {
            Some(folded) => folded,
            None => ScalarUDF::from(SparkNegative::new(ansi_mode)).call(vec![arg]),
        },
    }
}

fn spark_negative(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;
    Ok(spark_unary_negate(
        arg,
        function_context.plan_config.ansi_mode,
        function_context.schema,
    ))
}

fn spark_round_scale(
    name: &str,
    target: Expr,
    function_context: &FunctionContextInput,
) -> PlanResult<ScalarValue> {
    let target_type = target.get_type(function_context.schema)?;
    if !(target_type.is_numeric() || target_type.is_null() || target_type.is_string()) {
        return Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] {name} scale requires INT",
        )));
    }
    if target.is_volatile() || !target.column_refs().is_empty() {
        return Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] {name} scale must be constant",
        )));
    }
    let value = match target {
        Expr::Literal(value, _) => value,
        expression => {
            let context = SimplifyContextBuilder::default()
                .with_schema(function_context.schema.clone())
                .build();
            let coerced =
                ExprSimplifier::new(context).coerce(expression, function_context.schema)?;
            LiteralEvaluator::new().evaluate(&coerced)?
        }
    };
    let ansi = function_context.plan_config.ansi_mode;
    let target = if value.is_null() {
        ScalarValue::Int32(None)
    } else {
        match &value {
            ScalarValue::Int64(Some(v)) if !ansi => ScalarValue::Int32(Some(*v as i32)),
            ScalarValue::Float32(Some(v)) if !ansi => ScalarValue::Int32(Some(*v as i32)),
            ScalarValue::Float64(Some(v)) if !ansi => ScalarValue::Int32(Some(*v as i32)),
            ScalarValue::Decimal128(Some(v), _, s) if !ansi && *s >= 0 => {
                ScalarValue::Int32(Some((v / 10_i128.pow(*s as u32)) as i32))
            }
            ScalarValue::Utf8(Some(value))
            | ScalarValue::LargeUtf8(Some(value))
            | ScalarValue::Utf8View(Some(value))
                if ansi =>
            {
                // Spark's UTF8String.toIntExact trims ASCII whitespace/control bytes.
                let value = value.trim_matches(|c| c <= ' ' || c == '\u{7f}');
                ScalarValue::Int32(Some(value.parse::<i32>().map_err(|e| {
                    PlanError::invalid(format!("[CAST_INVALID_INPUT] {name} scale: {e}"))
                })?))
            }
            _ if target_type.is_string() && !ansi => {
                use sail_function::scalar::spark_cast_string_to_integer::{
                    SparkCastStringToInteger, StringIntegerCastMode,
                };
                LiteralEvaluator::new().evaluate(
                    &ScalarUDF::from(SparkCastStringToInteger::try_new(
                        DataType::Int32,
                        StringIntegerCastMode::Legacy,
                    )?)
                    .call(vec![lit(value)]),
                )?
            }
            _ => value.cast_to(&DataType::Int32).map_err(|e| {
                PlanError::invalid(format!(
                    "[{}] {name} scale: {e}",
                    if target_type.is_string() {
                        "CAST_INVALID_INPUT"
                    } else {
                        "CAST_OVERFLOW"
                    },
                ))
            })?,
        }
    };
    Ok(target)
}

fn spark_bround(input: ScalarFunctionInput, udf: &ScalarUDF) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    if !(1..=2).contains(&arguments.len())
        || !matches!(
            arguments[0].get_type(function_context.schema)?,
            DataType::Decimal128(_, _)
        )
    {
        return Ok(udf.call(arguments));
    }
    let target = arguments.get(1).cloned().unwrap_or_else(|| lit(0_i32));
    let target = spark_round_scale("BROUND", target, &function_context)?;
    let null_scale = target.is_null();
    let call = udf.call(vec![arguments.remove(0), lit(target)]);
    if null_scale && !call.contains_scalar_subquery() {
        // Spark checks NULL scale before evaluating the input, even when it would fail.
        return Ok(lit(ScalarValue::try_from(
            &call.get_type(function_context.schema)?,
        )?));
    }
    Ok(call)
}

fn spark_decimal_round(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    if !(1..=2).contains(&arguments.len()) {
        return Err(PlanError::invalid(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] ROUND requires one or two arguments",
        ));
    }
    let mut value = arguments.remove(0);
    let value_type = value.get_type(function_context.schema)?;
    if !(value_type.is_numeric() || value_type.is_null() || value_type.is_string()) {
        return Err(PlanError::invalid(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] ROUND input requires a numeric value",
        ));
    }
    let target = arguments.pop().unwrap_or_else(|| lit(0_i32));
    if target.contains_scalar_subquery() {
        return Err(PlanError::invalid(
            "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] ROUND scale must be constant",
        ));
    }
    let target = spark_round_scale("ROUND", target, &function_context)?;
    let ScalarValue::Int32(scale) = target else {
        return Err(PlanError::internal("ROUND scale was not resolved to INT"));
    };
    // The analyzer prepares subqueries before discarding the outer value at NULL scale.
    let has_subquery = value.contains_scalar_subquery();
    if value_type.is_string() {
        value = if function_context.plan_config.ansi_mode {
            cast(value, DataType::Float64)
        } else {
            try_cast(value, DataType::Float64)
        };
    }
    let call = if value_type == DataType::Float32 {
        ScalarUDF::from(SparkFloatRound::new(scale)).call(vec![value])
    } else if value_type.is_signed_integer() {
        ScalarUDF::from(SparkIntegerRound::new(
            scale,
            function_context.plan_config.ansi_mode,
        ))
        .call(vec![value])
    } else if let DataType::Decimal128(precision, input_scale) = value_type {
        ScalarUDF::from(SparkDecimalRound::new(
            precision,
            input_scale,
            scale.unwrap_or(0),
        ))
        .call(vec![value, lit(target)])
    } else {
        expr_fn::round(vec![value, lit(target)])
    };
    if scale.is_none() && !has_subquery {
        return Ok(lit(ScalarValue::try_from(
            &call.get_type(function_context.schema)?,
        )?));
    }
    Ok(call)
}

fn spark_rand_with_validated_seed(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let random = Random::new();
    let argument_types = arguments
        .iter()
        .map(|argument| argument.get_type(function_context.schema))
        .collect::<datafusion_common::Result<Vec<_>>>()?;
    random.coerce_types(&argument_types)?;
    // Check admission before pruning without evaluating a seed that may be discarded.
    if let [seed] = arguments.as_slice()
        && !is_locally_evaluable(seed, false)?
    {
        return Err(PlanError::invalid(
            "[SEED_EXPRESSION_IS_UNFOLDABLE] RAND seed must be a foldable expression",
        ));
    }
    Ok(ScalarUDF::from(random).call(arguments))
}

/// GREATEST and LEAST. Spark widens arguments that mix DATE, TIMESTAMP and TIMESTAMP_NTZ to
/// their common temporal type, reading DATE and TIMESTAMP_NTZ in the session time zone like
/// CAST. Other arguments keep DataFusion's coercion.
fn extremum_with_temporal_widening(
    input: ScalarFunctionInput,
    function_name: &str,
    extremum: fn(Vec<Expr>) -> Expr,
) -> PlanResult<Expr> {
    // Spark checks the argument count before the argument types.
    if input.arguments.len() < 2 {
        return Err(PlanError::invalid(format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{function_name}` requires > 1 parameters but the actual number is {}.",
            input.arguments.len()
        )));
    }
    let schema = input.function_context.schema;
    let types = input
        .arguments
        .iter()
        .map(|argument| argument.get_type(schema))
        .collect::<Result<Vec<_>, _>>()?;
    reject_calendar_interval_ordering(&types, function_name, "DATATYPE_MISMATCH.DATA_DIFF_TYPES")?;
    let temporal = types
        .iter()
        .all(|data_type| is_temporal_type(data_type) || *data_type == DataType::Null);
    let mixed = types.windows(2).any(|pair| pair[0] != pair[1]);
    let target = common_temporal_type(&types, &input.function_context.plan_config.session_timezone);
    let arguments = match target {
        Some(target) if temporal && mixed => input
            .arguments
            .into_iter()
            .zip(&types)
            .map(|(argument, data_type)| coerce_to_temporal(argument, data_type, &target))
            .collect::<PlanResult<Vec<_>>>()?,
        _ => input.arguments,
    };
    Ok(extremum(arguments))
}

pub(super) fn list_built_in_math_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("%", F::custom(|input| spark_modulo(input, false))),
        ("*", F::custom(spark_multiply)),
        ("+", F::custom(spark_plus)),
        ("-", F::custom(spark_minus)),
        ("/", F::custom(|input| spark_divide(input, false))),
        ("abs", F::custom(spark_abs)),
        ("acos", F::unary(double(expr_fn::acos))),
        ("acosh", F::unary(double(expr_fn::acosh))),
        ("asin", F::unary(double(expr_fn::asin))),
        ("asinh", F::unary(double(expr_fn::asinh))),
        ("atan", F::unary(double(expr_fn::atan))),
        ("atan2", F::binary(double2(expr_fn::atan2))),
        ("atanh", F::unary(double(expr_fn::atanh))),
        ("bin", F::custom(spark_bin)),
        ("bround", {
            let udf = ScalarUDF::from(SparkBRound::new());
            F::custom(move |input| spark_bround(input, &udf))
        }),
        ("cbrt", F::unary(double(expr_fn::cbrt))),
        ("ceil", F::custom(|arg| ceil_floor(arg, "ceil"))),
        ("ceiling", F::custom(|arg| ceil_floor(arg, "ceil"))),
        ("conv", F::udf(SparkConv::new())),
        ("cos", F::unary(double(expr_fn::cos))),
        ("cosh", F::unary(double(expr_fn::cosh))),
        ("cot", F::unary(double(expr_fn::cot))),
        ("csc", F::unary(double(|arg| lit(1.0) / expr_fn::sin(arg)))),
        ("degrees", F::unary(double(expr_fn::degrees))),
        ("div", F::custom(spark_div)),
        ("e", F::nullary(eulers_constant)),
        ("exp", F::unary(double(expr_fn::exp))),
        ("expm1", F::unary(math_fn::expm1)),
        ("factorial", F::unary(expr_fn::factorial)),
        ("floor", F::custom(|arg| ceil_floor(arg, "floor"))),
        (
            "greatest",
            F::custom(|input| {
                extremum_with_temporal_widening(input, "greatest", expr_fn::greatest)
            }),
        ),
        ("hex", F::custom(hex)),
        ("hypot", F::binary(hypot)),
        (
            "least",
            F::custom(|input| extremum_with_temporal_widening(input, "least", expr_fn::least)),
        ),
        ("ln", F::custom(|input| unary_log(input, expr_fn::ln))),
        ("log", F::custom(log)),
        ("log10", F::custom(|input| unary_log(input, expr_fn::log10))),
        ("log1p", F::custom(log1p)),
        ("log2", F::custom(|input| unary_log(input, expr_fn::log2))),
        ("mod", F::custom(|input| spark_modulo(input, false))),
        ("negative", F::custom(spark_negative)),
        ("pi", F::nullary(expr_fn::pi)),
        ("pmod", F::custom(spark_pmod)),
        ("positive", F::unary(positive)),
        ("pow", F::binary(power)),
        ("power", F::binary(power)),
        ("radians", F::unary(double(expr_fn::radians))),
        ("rand", F::custom(spark_rand_with_validated_seed)),
        ("random_poisson", F::udf(RandPoisson::new())),
        ("randn", F::udf(Randn::new())),
        ("random", F::custom(spark_rand_with_validated_seed)),
        ("rint", F::unary(rint)),
        ("round", F::custom(spark_decimal_round)),
        ("sec", F::unary(double(|arg| lit(1.0) / expr_fn::cos(arg)))),
        ("sign", F::udf(SparkSignum::new())),
        ("signum", F::udf(SparkSignum::new())),
        ("sin", F::unary(double(expr_fn::sin))),
        ("sinh", F::unary(double(expr_fn::sinh))),
        ("sqrt", F::unary(double(expr_fn::sqrt))),
        ("tan", F::unary(double(expr_fn::tan))),
        ("tanh", F::unary(double(expr_fn::tanh))),
        (
            "try_add",
            try_arithmetic_with_fallback(Operator::Plus, F::custom(try_add)),
        ),
        (
            "try_divide",
            try_arithmetic_with_fallback(
                Operator::Divide,
                udf_with_try_eval_operands(SparkTryDiv::new()),
            ),
        ),
        (
            "try_multiply",
            try_arithmetic_with_fallback(
                Operator::Multiply,
                udf_with_try_eval_operands(SparkTryMult::new()),
            ),
        ),
        (
            "try_mod",
            try_arithmetic_with_fallback(Operator::Modulo, F::udf(SparkTryMod::new())),
        ),
        (
            "try_subtract",
            try_arithmetic_with_fallback(Operator::Minus, F::custom(try_subtract)),
        ),
        ("unhex", F::udf(SparkUnHex::new())),
        ("uniform", F::udf(SparkUniform::new())),
        ("width_bucket", F::quaternary(math_fn::width_bucket)),
    ]
}

#[cfg(test)]
#[test]
fn hex_non_byte_inputs_keep_native_udf_selection() -> PlanResult<()> {
    use crate::config::PlanConfig;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::prelude::SessionContext;
    use datafusion_common::ToDFSchema;
    use datafusion_expr::col;

    let session = SessionContext::new();
    for ansi_mode in [true, false] {
        let config = Arc::new(PlanConfig {
            ansi_mode,
            ..Default::default()
        });
        for data_type in [
            DataType::Null,
            DataType::Boolean,
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float16,
            DataType::Float32,
            DataType::Float64,
            DataType::Decimal32(8, 2),
            DataType::Decimal64(16, 2),
            DataType::Decimal128(38, 2),
            DataType::Decimal256(76, 2),
            DataType::Date32,
        ] {
            let schema = Schema::new(vec![Field::new("value", data_type.clone(), true)])
                .to_dfschema_ref()?;
            let value = col("value");
            let expression = hex(ScalarFunctionInput {
                arguments: vec![value.clone()],
                function_context: FunctionContextInput {
                    argument_display_names: &[],
                    plan_config: &config,
                    session_context: &session,
                    schema: &schema,
                },
            })?;
            assert_eq!(expression, math_fn::hex(value), "{data_type:?}");
        }
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn arithmetic_coercion_preserves_literal_precision_and_ansi_float_width() -> PlanResult<()> {
    use crate::config::PlanConfig;
    use crate::resolver::PlanResolver;
    use arrow::array::{Array, Decimal128Array, Float64Array};
    use datafusion::prelude::SessionContext;
    for ansi in [true, false] {
        let ctx = SessionContext::new();
        let mut config = PlanConfig::default();
        config.ansi_mode = ansi;
        let resolver = PlanResolver::new(&ctx, Arc::new(config));
        for (operator, expected, decimal_type, coefficient, mixed) in [
            (
                "+",
                16777218.5,
                DataType::Decimal128(9, 2),
                325,
                [3.75, 3.75],
            ),
            (
                "-",
                -16777215.5,
                DataType::Decimal128(9, 2),
                125,
                [-0.75, 0.75],
            ),
            (
                "*",
                25165825.5,
                DataType::Decimal128(10, 2),
                225,
                [3.375, 3.375],
            ),
            ("%", 1.5, DataType::Decimal128(3, 2), 25, [1.5, 0.75]),
        ] {
            let sql = format!(
                "SELECT f {operator} i AS r,d {operator} 1 AS d,f {operator} d AS fd,d {operator} f AS df FROM (VALUES(CAST(1.5 AS FLOAT),16777217,CAST(2.25 AS DECIMAL(8,2))),(CAST(NULL AS FLOAT),1,CAST(NULL AS DECIMAL(8,2)))) t(f,i,d)"
            );
            let ast = sail_sql_analyzer::parser::parse_one_statement(&sql)?;
            let spec = sail_sql_analyzer::statement::from_ast_statement(ast)?;
            let named = resolver.resolve_named_plan(spec).await?;
            let batches = ctx
                .execute_logical_plan(named.plan)
                .await?
                .collect()
                .await?;
            let batch = &batches[0];
            assert_eq!(
                batch.column(0).data_type(),
                if ansi {
                    &DataType::Float64
                } else {
                    &DataType::Float32
                }
            );
            if ansi {
                assert_eq!(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .value(0),
                    expected
                );
            }
            let decimal = batch
                .column(1)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap();
            assert_eq!(decimal.data_type(), &decimal_type);
            assert_eq!(decimal.value(0), coefficient);
            assert!(decimal.is_null(1) && batch.column(0).is_null(1));
            for (index, expected) in mixed.into_iter().enumerate() {
                let values = batch
                    .column(index + 2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                assert_eq!(values.value(0), expected);
                assert!(values.is_null(1));
            }
        }
    }
    Ok(())
}
#[cfg(test)]
mod checked_integer_tests {
    use crate::{config::PlanConfig, resolver::PlanResolver};
    use arrow::array::{Array, ArrayRef, Int32Array, Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::ScalarValue;
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    async fn frame(
        ctx: &SessionContext,
        ansi: bool,
        sql: &str,
    ) -> datafusion::dataframe::DataFrame {
        let config = PlanConfig {
            ansi_mode: ansi,
            ..Default::default()
        };
        let ast = sail_sql_analyzer::parser::parse_one_statement(sql).unwrap();
        let spec = sail_sql_analyzer::statement::from_ast_statement(ast).unwrap();
        let plan = PlanResolver::new(ctx, Arc::new(config))
            .resolve_named_plan(spec)
            .await
            .unwrap();
        ctx.execute_logical_plan(plan.plan).await.unwrap()
    }

    #[tokio::test]
    async fn string_division_uses_query_coercion_on_native_tables() {
        use arrow::array::{Float64Array, LargeStringArray, StringArray, StringViewArray};
        use datafusion::prelude::SessionConfig;
        for host_ansi in [false, true] {
            let mut settings = SessionConfig::new();
            settings.options_mut().execution.enable_ansi_mode = host_ansi;
            let ctx = SessionContext::new_with_config(settings);
            let strings = vec![Some(" \t+7\n"), Some("-9"), None];
            for input in [
                Arc::new(StringArray::from(strings.clone())) as ArrayRef,
                Arc::new(LargeStringArray::from(strings.clone())) as ArrayRef,
                Arc::new(StringViewArray::from(strings.clone())) as ArrayRef,
            ] {
                let schema = Arc::new(Schema::new(vec![
                    Field::new("a", input.data_type().clone(), true),
                    Field::new("b", DataType::Int32, false),
                ]));
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![input, Arc::new(Int32Array::from(vec![2, 2, 0]))],
                )
                .unwrap();
                ctx.deregister_table("strings").unwrap();
                ctx.register_table(
                    "strings",
                    Arc::new(
                        MemTable::try_new(
                            schema.clone(),
                            vec![vec![RecordBatch::new_empty(schema), batch]],
                        )
                        .unwrap(),
                    ),
                )
                .unwrap();
                for query_ansi in [false, true] {
                    for sql in [
                        "SELECT a / b AS r FROM strings",
                        "SELECT `/`(a,b) AS r FROM strings",
                    ] {
                        let out = frame(&ctx, query_ansi, sql).await.collect().await.unwrap();
                        let actual = out
                            .iter()
                            .flat_map(|batch| {
                                batch
                                    .column(0)
                                    .as_any()
                                    .downcast_ref::<Float64Array>()
                                    .unwrap()
                                    .iter()
                            })
                            .collect::<Vec<_>>();
                        assert_eq!(actual, vec![Some(3.5), Some(-4.5), None]);
                    }
                    for sql in [
                        "SELECT a DIV b AS r FROM strings",
                        "SELECT div(a,b) AS r FROM strings",
                    ] {
                        let ast = sail_sql_analyzer::parser::parse_one_statement(sql).unwrap();
                        let spec = sail_sql_analyzer::statement::from_ast_statement(ast).unwrap();
                        let plan = PlanResolver::new(
                            &ctx,
                            Arc::new(PlanConfig {
                                ansi_mode: query_ansi,
                                ..Default::default()
                            }),
                        )
                        .resolve_named_plan(spec)
                        .await;
                        if query_ansi {
                            let out = ctx
                                .execute_logical_plan(plan.unwrap().plan)
                                .await
                                .unwrap()
                                .collect()
                                .await
                                .unwrap();
                            let actual = out
                                .iter()
                                .flat_map(|batch| {
                                    batch
                                        .column(0)
                                        .as_any()
                                        .downcast_ref::<Int64Array>()
                                        .unwrap()
                                        .iter()
                                })
                                .collect::<Vec<_>>();
                            assert_eq!(actual, vec![Some(3), Some(-4), None]);
                        } else {
                            assert!(
                                plan.err()
                                    .unwrap()
                                    .to_string()
                                    .contains("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES]")
                            );
                        }
                    }
                }
            }
            // Explicit per-query casts must stay independent of host ANSI mode.
            let sql = "SELECT 'bad' / CAST(2 AS DECIMAL(10,2)) AS r";
            let out = frame(&ctx, false, sql).await.collect().await.unwrap();
            assert!(out[0].column(0).is_null(0));
            let ast = sail_sql_analyzer::parser::parse_one_statement(sql).unwrap();
            let spec = sail_sql_analyzer::statement::from_ast_statement(ast).unwrap();
            let plan = PlanResolver::new(
                &ctx,
                Arc::new(PlanConfig {
                    ansi_mode: true,
                    ..Default::default()
                }),
            )
            .resolve_named_plan(spec)
            .await
            .unwrap();
            let failure = async { ctx.execute_logical_plan(plan.plan).await?.collect().await }
                .await
                .unwrap_err();
            assert!(failure.to_string().contains("Cannot cast"));
            assert_eq!(
                ctx.state().config_options().execution.enable_ansi_mode,
                host_ansi
            );
        }
    }

    #[tokio::test]
    async fn legacy_bigint_divide_is_query_scoped() {
        use datafusion::prelude::SessionConfig;
        for host_ansi in [false, true] {
            let mut settings = SessionConfig::new();
            settings.options_mut().execution.enable_ansi_mode = host_ansi;
            let ctx = SessionContext::new_with_config(settings);
            let schema = Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Int64, true),
            ]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![
                        Some(i64::MIN),
                        Some(i64::MIN + 1),
                        None,
                        Some(7),
                    ])),
                    Arc::new(Int64Array::from(vec![Some(-1), Some(-1), Some(0), Some(2)])),
                ],
            )
            .unwrap();
            ctx.register_table(
                "bounds",
                Arc::new(
                    MemTable::try_new(
                        schema.clone(),
                        vec![vec![RecordBatch::new_empty(schema), batch]],
                    )
                    .unwrap(),
                ),
            )
            .unwrap();
            for sql in [
                "SELECT a DIV b AS q FROM bounds",
                "SELECT div(a,b) AS q FROM bounds",
            ] {
                for _ in 0..2 {
                    let ansi = frame(&ctx, true, sql).await;
                    let legacy = frame(&ctx, false, sql).await;
                    let (error, result) = tokio::join!(ansi.collect(), legacy.collect());
                    assert!(
                        error
                            .unwrap_err()
                            .to_string()
                            .contains("Overflow happened on: -9223372036854775808 / -1")
                    );
                    let values = result
                        .unwrap()
                        .iter()
                        .flat_map(|batch| {
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .iter()
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(values, vec![Some(i64::MIN), Some(i64::MAX), None, Some(3)]);
                    assert_eq!(
                        ctx.state().config_options().execution.enable_ansi_mode,
                        host_ansi
                    );
                }
            }
            let constant_divisor = frame(&ctx, false, "SELECT a DIV 2L AS q FROM bounds").await;
            assert!(constant_divisor.schema().field(0).is_nullable());
            let values = constant_divisor.collect().await.unwrap();
            let values = values
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                })
                .collect::<Vec<_>>();
            assert_eq!(
                values,
                vec![Some(i64::MIN / 2), Some((i64::MIN + 1) / 2), None, Some(3)]
            );
            for query_ansi in [false, true] {
                for sql in [
                    "SELECT a DIV b AS q FROM bounds WHERE a=7",
                    "SELECT CASE WHEN a=7 THEN a DIV b ELSE 0L END AS q FROM bounds",
                    "SELECT a DIV b AS q FROM bounds WHERE false",
                ] {
                    frame(&ctx, query_ansi, sql).await.collect().await.unwrap();
                }
            }
        }
    }

    #[tokio::test]
    async fn checked_integer_columns_and_query_isolation() {
        let ctx = SessionContext::new_with_state(
            datafusion::execution::SessionStateBuilder::new()
                .with_default_features()
                .with_analyzer_rule(Arc::new(crate::expression_errors::PrepareSparkExpressions))
                .build(),
        );
        let host_ansi = ctx.state().config_options().execution.enable_ansi_mode;
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![
                    Some(i32::MAX),
                    Some(i32::MIN),
                    None,
                    Some(0),
                ])),
                Arc::new(Int32Array::from(vec![
                    Some(1),
                    Some(-1),
                    Some(i32::MAX),
                    Some(1),
                ])),
            ],
        )
        .unwrap();
        // Empty partitions/batches must not raise an overflow or change types.
        let empty = RecordBatch::new_empty(schema.clone());
        ctx.register_table(
            "bounds",
            Arc::new(MemTable::try_new(schema, vec![vec![empty], vec![batch]]).unwrap()),
        )
        .unwrap();
        for (op, rhs, wrapped) in [("+", "b", i32::MIN), ("-", "-b", i32::MIN), ("*", "2", -2)] {
            let sql = format!("SELECT a {op} {rhs} AS r FROM bounds");
            for _ in 0..2 {
                let ansi = frame(&ctx, true, &sql).await;
                let legacy = frame(&ctx, false, &sql).await;
                assert!(
                    ansi.logical_plan()
                        .display_indent()
                        .to_string()
                        .contains("spark_checked_")
                );
                assert!(
                    !legacy
                        .logical_plan()
                        .display_indent()
                        .to_string()
                        .contains("spark_checked_")
                );
                let (error, result) = tokio::join!(ansi.collect(), legacy.collect());
                assert!(
                    error
                        .unwrap_err()
                        .to_string()
                        .contains("[ARITHMETIC_OVERFLOW]")
                );
                let result = result.unwrap();
                let values = result
                    .iter()
                    .flat_map(|b| {
                        b.column(0)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .unwrap()
                            .iter()
                    })
                    .collect::<Vec<_>>();
                assert!(values.contains(&Some(wrapped)));
                assert!(values.contains(&None));
                assert_eq!(
                    ctx.state().config_options().execution.enable_ansi_mode,
                    host_ansi
                );
            }
            for sql in [
                format!("SELECT a {op} {rhs} AS r FROM bounds WHERE a = 0"),
                format!("SELECT CASE WHEN a = 0 THEN a {op} {rhs} ELSE 0 END AS r FROM bounds"),
                format!("SELECT a {op} {rhs} AS r FROM bounds WHERE false"),
            ] {
                frame(&ctx, true, &sql).await.collect().await.unwrap();
            }
        }
        // NULL on the left suppresses a failing right child, without evaluating
        // even a volatile left operand twice.
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        ctx.register_udf(datafusion_expr::create_udf(
            "counted",
            vec![DataType::Int32],
            DataType::Int32,
            datafusion_expr::Volatility::Volatile,
            Arc::new(move |args| {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(args[0].clone())
            }),
        ));
        ctx.register_batch(
            "guarded",
            RecordBatch::try_from_iter(vec![
                (
                    "n",
                    Arc::new(Int32Array::from(vec![None, Some(1)])) as ArrayRef,
                ),
                (
                    "a",
                    Arc::new(Int32Array::from(vec![i32::MAX, 0])) as ArrayRef,
                ),
            ])
            .unwrap(),
        )
        .unwrap();
        let output = frame(&ctx, true, "SELECT counted(n) + (a + 1) AS r FROM guarded")
            .await
            .collect()
            .await
            .unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let values = output[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert!(values.is_null(0));
        assert_eq!(values.value(1), 2);
        let output = frame(
            &ctx,
            true,
            "SELECT CAST(NULL AS INT) + (a + 1) AS r FROM guarded",
        )
        .await
        .collect()
        .await
        .unwrap();
        assert!(
            output
                .iter()
                .all(|b| b.column(0).null_count() == b.num_rows())
        );

        // Logical projection collapse can replace a RHS column with a fallible
        // expression. NULL propagation still differs for eagerly evaluated VALUES.
        for (op, bound, step) in [
            ("+", 2147483647i64, 1),
            ("-", -2147483648, 1),
            ("*", 1073741824, 2),
        ] {
            for (source, fails) in [("range(2)", false), ("(VALUES(0),(1)) t(id)", true)] {
                let sql = format!(
                    "SELECT n {op} r AS r FROM (SELECT CAST(NULL AS INT) AS n, CAST({bound} AS INT) {op} CAST(id+{step} AS INT) AS r FROM {source}) q"
                );
                let result = frame(&ctx, true, &sql).await.collect().await;
                if fails {
                    assert!(
                        result
                            .unwrap_err()
                            .to_string()
                            .contains("[ARITHMETIC_OVERFLOW]")
                    );
                } else {
                    assert!(
                        result
                            .unwrap()
                            .iter()
                            .all(|b| b.column(0).null_count() == b.num_rows())
                    );
                }
            }
            let sql = format!("SELECT ({bound} {op} {step}) {op} CAST(NULL AS INT) AS r");
            let result = frame(&ctx, true, &sql).await.collect().await.unwrap();
            assert!(result[0].column(0).is_null(0));
        }

        // Real arrays at each signed width, with a masked overflowing payload.
        for (ty, max) in [
            (DataType::Int8, i8::MAX as i64),
            (DataType::Int16, i16::MAX as i64),
            (DataType::Int32, i32::MAX as i64),
            (DataType::Int64, i64::MAX),
        ] {
            let a = Int64Array::new(vec![max, 1].into(), Some(vec![false, true].into()));
            let a = arrow::compute::cast(&a, &ty).unwrap();
            let b: ArrayRef = arrow::compute::cast(&Int64Array::from(vec![1, 1]), &ty).unwrap();
            let schema = Arc::new(Schema::new(vec![
                Field::new("a", ty.clone(), true),
                Field::new("b", ty.clone(), false),
            ]));
            let batch = RecordBatch::try_new(schema.clone(), vec![a, b]).unwrap();
            ctx.deregister_table("masked").unwrap();
            ctx.register_table(
                "masked",
                Arc::new(
                    MemTable::try_new(
                        schema.clone(),
                        vec![vec![RecordBatch::new_empty(schema), batch]],
                    )
                    .unwrap(),
                ),
            )
            .unwrap();
            for (op, value) in [("+", 2), ("-", 0), ("*", 1)] {
                for sql in [
                    format!("SELECT a {op} b AS r FROM masked"),
                    format!(
                        "SELECT a {op} CAST(1 AS {ty_name}) AS r FROM masked",
                        ty_name = match ty {
                            DataType::Int8 => "TINYINT",
                            DataType::Int16 => "SMALLINT",
                            DataType::Int32 => "INT",
                            _ => "BIGINT",
                        }
                    ),
                ] {
                    let batches = frame(&ctx, true, &sql).await.collect().await.unwrap();
                    let batch = batches.iter().find(|b| b.num_rows() > 0).unwrap();
                    assert_eq!(batch.column(0).data_type(), &ty);
                    assert!(batch.column(0).is_null(0));
                    let scalar = ScalarValue::try_from_array(batch.column(0), 1)
                        .unwrap()
                        .cast_to(&DataType::Int64)
                        .unwrap();
                    assert_eq!(scalar, ScalarValue::Int64(Some(value)));
                }
            }
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn round_arguments_preserve_coercion_and_null_scale() -> PlanResult<()> {
    use crate::{config::PlanConfig, resolver::PlanResolver};
    use datafusion::arrow::{array::Array, util::display::array_value_to_string};
    use datafusion::prelude::SessionContext;
    for ansi in [true, false] {
        let ctx = SessionContext::new();
        let config = PlanConfig {
            ansi_mode: ansi,
            ..Default::default()
        };
        let resolver = PlanResolver::new(&ctx, Arc::new(config));
        for (expression, expected_type, expected) in [
            (
                "ROUND(CAST(1.255 AS DECIMAL(10,3)), ' 2 ')",
                DataType::Decimal128(10, 2),
                Some("1.26"),
            ),
            (
                "ROUND(CAST(1.255 AS DECIMAL(10,3)), 2.9)",
                DataType::Decimal128(10, 2),
                Some("1.26"),
            ),
            ("ROUND('1.25', 1)", DataType::Float64, Some("1.3")),
            (
                "ROUND(CAST('bad' AS DECIMAL(10,3)), NULL)",
                DataType::Decimal128(8, 0),
                None,
            ),
            (
                "BROUND(CAST(2.345 AS DECIMAL(6,3)), ' 2 ')",
                DataType::Decimal128(6, 2),
                Some("2.34"),
            ),
        ] {
            let ast = sail_sql_analyzer::parser::parse_one_statement(&format!(
                "SELECT {expression} AS r"
            ))?;
            let spec = sail_sql_analyzer::statement::from_ast_statement(ast)?;
            let plan = resolver.resolve_named_plan(spec).await?;
            let batches = ctx.execute_logical_plan(plan.plan).await?.collect().await?;
            assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
            let column = batches[0].column(0);
            assert_eq!(column.data_type(), &expected_type);
            let actual = if column.is_null(0) {
                None
            } else {
                Some(array_value_to_string(column, 0)?)
            };
            assert_eq!(actual.as_deref(), expected, "{expression}, ANSI {ansi}");
        }
        for (scale, error) in [
            ("'bad'", "CAST_INVALID_INPUT"),
            ("2147483648L", "CAST_OVERFLOW"),
        ] {
            let ast = sail_sql_analyzer::parser::parse_one_statement(&format!(
                "SELECT ROUND(CAST(0 AS DECIMAL(10,3)), {scale}) AS r"
            ))?;
            let spec = sail_sql_analyzer::statement::from_ast_statement(ast)?;
            let plan = resolver.resolve_named_plan(spec).await;
            if ansi {
                assert!(plan.err().unwrap().to_string().contains(error));
            } else {
                let batches = ctx
                    .execute_logical_plan(plan?.plan)
                    .await?
                    .collect()
                    .await?;
                let column = batches[0].column(0);
                assert_eq!(column.data_type(), &DataType::Decimal128(8, 0));
                assert_eq!(column.is_null(0), scale == "'bad'");
            }
        }
        for (scale, condition) in [
            ("true", "UNEXPECTED_INPUT_TYPE"),
            ("(SELECT 2)", "NON_FOLDABLE_INPUT"),
        ] {
            let ast = sail_sql_analyzer::parser::parse_one_statement(&format!(
                "SELECT ROUND(CAST(1.255 AS DECIMAL(10,3)), {scale}) AS r"
            ))?;
            let spec = sail_sql_analyzer::statement::from_ast_statement(ast)?;
            assert!(
                resolver
                    .resolve_named_plan(spec)
                    .await
                    .err()
                    .unwrap()
                    .to_string()
                    .contains(condition)
            );
        }
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn integer_round_uses_query_ansi_and_preserves_types() -> PlanResult<()> {
    use crate::{config::PlanConfig, resolver::PlanResolver};
    use datafusion::arrow::{array::Array, util::display::array_value_to_string};
    use datafusion::prelude::{SessionConfig, SessionContext};
    for host_ansi in [false, true] {
        let mut settings = SessionConfig::new();
        settings.options_mut().execution.enable_ansi_mode = host_ansi;
        let ctx = SessionContext::new_with_config(settings);
        for ansi in [false, true] {
            let resolver = PlanResolver::new(
                &ctx,
                Arc::new(PlanConfig {
                    ansi_mode: ansi,
                    ..Default::default()
                }),
            );
            for (expression, data_type, expected) in [
                (
                    "ROUND(CAST(127 AS TINYINT), -1)",
                    DataType::Int8,
                    if ansi { None } else { Some("-126") },
                ),
                (
                    "ROUND(9007199254740993L, 2)",
                    DataType::Int64,
                    Some("9007199254740993"),
                ),
                (
                    "ROUND(5000000000000000000L, -19)",
                    DataType::Int64,
                    if ansi {
                        None
                    } else {
                        Some("-8446744073709551616")
                    },
                ),
                (
                    "ROUND(CAST(25 AS SMALLINT), NULL)",
                    DataType::Int16,
                    Some("NULL"),
                ),
            ] {
                let actual: PlanResult<_> = async {
                    let ast = sail_sql_analyzer::parser::parse_one_statement(&format!(
                        "SELECT {expression} AS r"
                    ))?;
                    let spec = sail_sql_analyzer::statement::from_ast_statement(ast)?;
                    let plan = resolver.resolve_named_plan(spec).await?;
                    Ok(ctx.execute_logical_plan(plan.plan).await?.collect().await?)
                }
                .await;
                if let Some(expected) = expected {
                    let batches = actual?;
                    let column = batches[0].column(0);
                    assert_eq!(column.data_type(), &data_type);
                    if expected == "NULL" {
                        assert!(column.is_null(0));
                    } else {
                        assert_eq!(array_value_to_string(column, 0)?, expected);
                    }
                } else {
                    assert!(
                        actual
                            .unwrap_err()
                            .to_string()
                            .contains("[ARITHMETIC_OVERFLOW]")
                    );
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn decimal_arithmetic_keeps_exact_intermediates_and_spark_result_types() -> PlanResult<()> {
    use crate::config::PlanConfig;
    use crate::resolver::PlanResolver;
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::Decimal128Type;
    use datafusion::prelude::SessionContext;
    for ansi in [true, false] {
        let ctx = SessionContext::new();
        let mut config = PlanConfig::default();
        config.ansi_mode = ansi;
        let resolver = PlanResolver::new(&ctx, Arc::new(config));
        for (a, b, op, precision, scale, expected) in [
            (
                "CAST(0.123456789012345675 AS DECIMAL(38,18))",
                "1",
                "+",
                38,
                17,
                "112345678901234568",
            ),
            (
                "CAST(0.123456789012345675 AS DECIMAL(38,18))",
                "1",
                "-",
                38,
                17,
                "-87654321098765433",
            ),
            (
                "CAST(0.123456789012345675 AS DECIMAL(38,18))",
                "1",
                "*",
                38,
                7,
                "1234568",
            ),
            (
                "CAST(0.99999999999999999999999999999999999999 AS DECIMAL(38,38))",
                "CAST(0.99999999999999999999999999999999999999 AS DECIMAL(38,38))",
                "*",
                38,
                37,
                "10000000000000000000000000000000000000",
            ),
            (
                "CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))",
                "CAST(0.12345678901234567890123456789012345678 AS DECIMAL(38,38))",
                "%",
                38,
                38,
                "8271507798827209828883258328793215726",
            ),
            (
                "CAST(2.25 AS DECIMAL(8,2))",
                "CAST(1 AS DECIMAL(1,0))",
                "%",
                3,
                2,
                "25",
            ),
        ] {
            let sql = format!("SELECT a {op} b AS r FROM VALUES ({a},{b}),(NULL,NULL) t(a,b)");
            let ast = sail_sql_analyzer::parser::parse_one_statement(&sql)?;
            let spec = sail_sql_analyzer::statement::from_ast_statement(ast)?;
            let named = resolver.resolve_named_plan(spec).await?;
            assert_eq!(
                named.plan.schema().field(0).data_type(),
                &DataType::Decimal128(precision, scale),
                "{sql}"
            );
            let batches = ctx
                .execute_logical_plan(named.plan)
                .await?
                .collect()
                .await?;
            let values = batches[0].column(0).as_primitive::<Decimal128Type>();
            assert_eq!(values.data_type(), &DataType::Decimal128(precision, scale));
            assert_eq!(values.value(0), expected.parse::<i128>().unwrap(), "{sql}");
            assert!(values.is_null(1), "{sql}");
        }
        for op in ["+", "-", "*"] {
            let b = if op == "-" { "-2" } else { "2" };
            let sql = format!(
                "SELECT a {op} b AS r FROM VALUES (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0)),{b}),(NULL,NULL) t(a,b)"
            );
            let ast = sail_sql_analyzer::parser::parse_one_statement(&sql)?;
            let spec = sail_sql_analyzer::statement::from_ast_statement(ast)?;
            let named = resolver.resolve_named_plan(spec).await?;
            let result = ctx.execute_logical_plan(named.plan).await?.collect().await;
            if ansi {
                assert!(result.is_err(), "{sql}");
            } else {
                let batches = result?;
                assert_eq!(
                    batches[0].column(0).data_type(),
                    &DataType::Decimal128(38, 0)
                );
                assert_eq!(batches[0].column(0).null_count(), 2);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn modulo_one_simplifies_only_integer_operands() -> datafusion_common::Result<()> {
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion_common::ToDFSchema;
    use datafusion_expr::{col, simplify::SimplifyContext};
    for data_type in [
        DataType::Decimal32(8, 2),
        DataType::Decimal64(12, 2),
        DataType::Decimal128(18, 4),
        DataType::Decimal256(39, 4),
        DataType::Float32,
        DataType::Float64,
        DataType::Int64,
    ] {
        let schema =
            Schema::new(vec![Field::new("a", data_type.clone(), false)]).to_dfschema_ref()?;
        let simplifier =
            ExprSimplifier::new(SimplifyContext::builder().with_schema(schema).build());
        let expression = col("a") % lit(ScalarValue::new_one(&data_type)?);
        let simplified = simplifier.simplify(expression.clone())?;
        if data_type.is_integer() {
            assert_eq!(simplified, lit(0_i64));
        } else {
            assert_eq!(simplified, expression, "{data_type:?}");
        }
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn string_modulo_reuses_spark_coercion_and_null_ordering() -> PlanResult<()> {
    use crate::{
        config::PlanConfig, expression_errors::PrepareSparkExpressions,
        physical_plan::SparkQueryPlanner, resolver::PlanResolver,
    };
    use datafusion::{execution::SessionStateBuilder, prelude::SessionContext};
    let ctx = SessionContext::new_with_state(
        SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(SparkQueryPlanner))
            .with_analyzer_rule(Arc::new(PrepareSparkExpressions))
            .build(),
    );
    for ansi in [true, false, true] {
        for token in ["%", "MOD"] {
            for (peer, integral) in [
                ("BIGINT", true),
                ("DOUBLE", false),
                ("DECIMAL(10,2)", false),
            ] {
                for (rows, cast_error, expected) in [
                    (
                        format!("(0,'bad',CAST(NULL AS {peer})),(1,'-7',CAST(2 AS {peer}))"),
                        false,
                        vec![None, Some(-1.0)],
                    ),
                    (format!("(0,'bad',CAST(2 AS {peer}))"), true, vec![None]),
                    (format!("(0,CAST(NULL AS {peer}),'bad')"), true, vec![None]),
                ] {
                    let expr = if token == "%" { "a % b" } else { "MOD(a,b)" };
                    let sql = format!("SELECT {expr} AS r FROM VALUES {rows} t(k,a,b) ORDER BY k");
                    let result = async {
                        let ast = sail_sql_analyzer::parser::parse_one_statement(&sql)?;
                        let spec = sail_sql_analyzer::statement::from_ast_statement(ast)?;
                        let config = PlanConfig {
                            ansi_mode: ansi,
                            ..Default::default()
                        };
                        let named = PlanResolver::new(&ctx, Arc::new(config))
                            .resolve_named_plan(spec)
                            .await?;
                        let typ = if ansi && integral {
                            DataType::Int64
                        } else {
                            DataType::Float64
                        };
                        assert_eq!(named.plan.schema().field(0).data_type(), &typ, "{sql}");
                        let batches = ctx
                            .execute_logical_plan(named.plan)
                            .await?
                            .collect()
                            .await?;
                        let mut values = vec![];
                        for batch in batches {
                            for row in 0..batch.num_rows() {
                                let value = ScalarValue::try_from_array(batch.column(0), row)?
                                    .cast_to(&DataType::Float64)?;
                                let ScalarValue::Float64(value) = value else {
                                    unreachable!()
                                };
                                values.push(value);
                            }
                        }
                        Ok::<_, PlanError>(values)
                    }
                    .await;
                    if ansi && cast_error {
                        assert!(
                            result
                                .unwrap_err()
                                .to_string()
                                .contains("Cannot cast string"),
                            "{sql}"
                        );
                    } else {
                        assert_eq!(result?, expected, "ANSI {ansi}: {sql}");
                    }
                }
            }
        }
    }
    Ok(())
}

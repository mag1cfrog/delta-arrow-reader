// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::functions::expr_fn;
use datafusion::functions::math::iszero::IsZeroFunc;
use datafusion_common::ScalarValue;
use datafusion_expr::{ExprSchemable, ScalarUDF, ScalarUDFImpl, expr, lit};
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    ScalarFunction, ScalarFunctionInput, reject_calendar_interval_ordering,
    without_inherited_column_metadata,
};
use crate::function::numeric_coercion::common_numeric_type;
use crate::function::result_coercion::{
    coerce_coalesce_result_values, coerce_if_result_values, coerce_result_values,
    common_result_type_with_strings, is_nested_result_type, is_temporal_type,
};

mod nanvl;
mod nullif;
pub(crate) use nullif::SparkNullIf;

fn case(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let mut conditions = Vec::new();
    let mut branch_values = Vec::new();
    let mut iter = arguments.into_iter();
    while let Some(condition) = iter.next() {
        match iter.next() {
            Some(result) => {
                let condition_type = condition.get_type(function_context.schema)?;
                if condition_type != DataType::Boolean {
                    return Err(PlanError::InvalidArgument(format!(
                        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] CASE WHEN condition must be BOOLEAN, got {condition_type:?}"
                    )));
                }
                conditions.push(condition);
                branch_values.push(result);
            }
            _ => {
                branch_values.push(condition);
                break;
            }
        }
    }
    let mut branch_values = coerce_result_values(branch_values, &function_context)?;
    let else_expr = if branch_values.len() > conditions.len() {
        branch_values.pop().map(Box::new)
    } else {
        None
    };
    let when_then_expr = conditions
        .into_iter()
        .zip(branch_values)
        .map(|(condition, value)| (Box::new(condition), Box::new(value)))
        .collect::<Vec<_>>();
    let schema = function_context.schema;
    if let [(condition, value)] = when_then_expr.as_slice()
        && matches!(condition.as_ref(), expr::Expr::Column(_))
        && matches!(value.as_ref(), expr::Expr::Column(_))
        && value.get_type(schema)? == DataType::Int64
    {
        let uses_native_case = match else_expr.as_deref().map(without_inherited_column_metadata) {
            None => true,
            Some(expr::Expr::Cast(widening))
                if widening.field.data_type() == &DataType::Int64
                    && matches!(widening.expr.as_ref(), expr::Expr::Column(_)) =>
            {
                widening.expr.get_type(schema)? == DataType::Int32
            }
            _ => false,
        };
        if uses_native_case {
            // Both arms already have the declared BIGINT type and widening cannot fail.
            return Ok(expr::Expr::Case(expr::Case::new(
                None,
                when_then_expr,
                else_expr,
            )));
        }
    }
    Ok(expr::Expr::Case(expr::Case::new_spark_searched(
        when_then_expr,
        else_expr,
    )))
}

#[tokio::test]
async fn case_retains_branches_and_validates_conditions_before_results() -> PlanResult<()> {
    use crate::config::PlanConfig;
    use crate::function::common::FunctionContextInput;
    use datafusion::prelude::SessionContext;
    use datafusion_common::DFSchema;
    use datafusion_expr::{cast, col};

    let context = SessionContext::new();
    let schema = Arc::new(DFSchema::empty());
    let config = Arc::new(PlanConfig::default());
    let resolve = |arguments| {
        case(ScalarFunctionInput {
            arguments,
            function_context: FunctionContextInput {
                argument_display_names: &[],
                plan_config: &config,
                session_context: &context,
                schema: &schema,
            },
        })
    };
    for explicit_else in [false, true] {
        let mut arguments = vec![
            lit(false),
            lit(1_i32),
            lit(true),
            lit(2_i64),
            lit(false),
            lit(3_i32),
        ];
        if explicit_else {
            arguments.push(lit(4_i32));
        }
        let expr::Expr::Case(resolved) = resolve(arguments)? else {
            panic!("expected CASE")
        };
        assert!(resolved.is_spark_searched());
        assert_eq!(
            resolved.when_then_expr,
            vec![
                (
                    Box::new(lit(false)),
                    Box::new(cast(lit(1_i32), DataType::Int64))
                ),
                (Box::new(lit(true)), Box::new(lit(2_i64))),
                (
                    Box::new(lit(false)),
                    Box::new(cast(lit(3_i32), DataType::Int64))
                ),
            ]
        );
        assert_eq!(
            resolved.else_expr,
            explicit_else.then(|| Box::new(cast(lit(4_i32), DataType::Int64)))
        );
    }
    assert!(matches!(
        resolve(vec![lit(true), col("unresolved_result"), lit(1_i32), lit(2_i32), lit(3_i32)]),
        Err(PlanError::InvalidArgument(message))
            if message == "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] CASE WHEN condition must be BOOLEAN, got Int32"
    ));
    Ok(())
}

#[test]
fn bigint_column_when_matches_the_spark_case_path() -> PlanResult<()> {
    use arrow::array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
    use datafusion::prelude::SessionContext;
    use datafusion_common::DFSchema;
    use datafusion_expr::{cast, col};

    use crate::config::PlanConfig;
    use crate::function::common::FunctionContextInput;

    let session = SessionContext::new();
    let batch = RecordBatch::try_from_iter([
        (
            "flag",
            Arc::new(BooleanArray::from(vec![
                None,
                Some(false),
                Some(true),
                Some(true),
            ])) as ArrayRef,
        ),
        (
            "value",
            Arc::new(Int64Array::from(vec![Some(1), Some(2), None, Some(7)])),
        ),
        (
            "raw",
            Arc::new(StringArray::from(vec!["bad", "bad", "3", "7"])),
        ),
    ])?;
    let schema = Arc::new(DFSchema::try_from(batch.schema())?);
    for ansi_mode in [false, true] {
        let config = Arc::new(PlanConfig {
            ansi_mode,
            ..Default::default()
        });
        for (value, uses_spark_case) in [
            (col("value"), false),
            (cast(col("raw"), DataType::Int64), true),
        ] {
            let current = case(ScalarFunctionInput {
                arguments: vec![col("flag"), value],
                function_context: FunctionContextInput {
                    argument_display_names: &[],
                    plan_config: &config,
                    session_context: &session,
                    schema: &schema,
                },
            })?;
            let expr::Expr::Case(resolved) = &current else {
                panic!("expected CASE")
            };
            assert_eq!(resolved.is_spark_searched(), uses_spark_case);
            let original = expr::Expr::Case(expr::Case::new_spark_searched(
                resolved.when_then_expr.clone(),
                None,
            ));
            let actual = session.create_physical_expr(current, &schema)?;
            let expected = session.create_physical_expr(original, &schema)?;
            for input in [batch.clone(), batch.slice(0, 0)] {
                let rows = input.num_rows();
                let actual = actual.evaluate(&input)?.into_array(rows)?;
                let expected = expected.evaluate(&input)?.into_array(rows)?;
                assert_eq!(actual.data_type(), &DataType::Int64);
                assert_eq!(actual.as_ref(), expected.as_ref());
            }
        }
    }
    Ok(())
}

fn if_expr(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (when_expr, then_expr, else_expr) = arguments.three()?;
    let (then_expr, else_expr) =
        coerce_if_result_values(vec![then_expr, else_expr], &function_context)?.two()?;
    Ok(expr::Expr::Case(expr::Case {
        expr: None,
        when_then_expr: vec![(Box::new(when_expr), Box::new(then_expr))],
        else_expr: Some(Box::new(else_expr)),
    }))
}

/// NVL2, which Spark rewrites to `IF(expr1 IS NOT NULL, expr2, expr3)`, with IF's result
/// coercion for every type, where DataFusion's own coerced differently, such as a DATE beside a
/// TIMESTAMP_NTZ through nanoseconds, which failed outside 1677 to 2262 (#1191). A result whose
/// type is not known yet, such as GROUPING_ID() before the aggregation, keeps DataFusion's NVL2.
fn nvl2(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (value, then_expr, else_expr) = arguments.three()?;
    let schema = function_context.schema;
    if then_expr.get_type(schema).is_err() || else_expr.get_type(schema).is_err() {
        return Ok(expr_fn::nvl2(value, then_expr, else_expr));
    }
    if_expr(ScalarFunctionInput {
        arguments: vec![value.is_not_null(), then_expr, else_expr],
        function_context,
    })
}

fn coalesce(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arguments = coerce_coalesce_result_values(arguments, &function_context)?;
    Ok(expr_fn::coalesce(arguments))
}

fn ifnull(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (left, right) = input.arguments.two()?;
    let schema = input.function_context.schema;
    let data_types = [left.get_type(schema)?, right.get_type(schema)?];
    if data_types.iter().any(is_nested_result_type)
        || data_types.iter().any(is_temporal_type)
        || common_numeric_type(&data_types, input.function_context.plan_config.ansi_mode).is_some()
        || common_result_type_with_strings(
            &data_types,
            input.function_context.plan_config.ansi_mode,
        )?
        .is_some()
    {
        coalesce(ScalarFunctionInput {
            arguments: vec![left, right],
            function_context: input.function_context,
        })
    } else {
        Ok(expr_fn::nvl(left, right))
    }
}

pub(super) fn list_built_in_conditional_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("coalesce", F::custom(coalesce)),
        ("if", F::custom(if_expr)),
        ("ifnull", F::custom(ifnull)),
        (
            "nanvl",
            F::binary(|left, right| {
                ScalarUDF::from(nanvl::SparkNanvl::default()).call(vec![left, right])
            }),
        ),
        (
            "nullif",
            F::custom(|input| {
                let (left, right) = input.arguments.two()?;
                let schema = input.function_context.schema;
                // Spark's NULLIF compares its arguments with `=`.
                reject_calendar_interval_ordering(
                    &[left.get_type(schema)?, right.get_type(schema)?],
                    "=",
                    "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
                )?;
                // NULLIF comparison already widens INT to BIGINT. Exposing the
                // direct INT column lets physical evaluation skip NULL selection.
                let right = if left.get_type(schema)? == DataType::Int64
                    && let expr::Expr::Cast(widening) = without_inherited_column_metadata(&right)
                    && widening.field.data_type() == &DataType::Int64
                    && let column @ expr::Expr::Column(_) =
                        without_inherited_column_metadata(&widening.expr)
                    && column
                        .get_type(schema)
                        .is_ok_and(|ty| ty == DataType::Int32)
                {
                    column.clone()
                } else {
                    right
                };
                Ok(ScalarUDF::from(SparkNullIf::new(
                    input.function_context.plan_config.ansi_mode,
                    input.function_context.plan_config.session_timezone.clone(),
                ))
                .call(vec![left, right]))
            }),
        ),
        ("nullifzero", F::custom(nullifzero)),
        ("nvl", F::custom(ifnull)),
        ("nvl2", F::custom(nvl2)),
        ("zeroifnull", F::custom(zeroifnull)),
        ("when", F::custom(case)),
        ("case", F::custom(case)),
    ]
}

/// Create a zero literal with the same type as the input expression
fn create_zero_literal(data_type: &DataType) -> ScalarValue {
    match data_type {
        DataType::Int8 => ScalarValue::Int8(Some(0)),
        DataType::Int16 => ScalarValue::Int16(Some(0)),
        DataType::Int32 => ScalarValue::Int32(Some(0)),
        DataType::Int64 => ScalarValue::Int64(Some(0)),
        DataType::UInt8 => ScalarValue::UInt8(Some(0)),
        DataType::UInt16 => ScalarValue::UInt16(Some(0)),
        DataType::UInt32 => ScalarValue::UInt32(Some(0)),
        DataType::UInt64 => ScalarValue::UInt64(Some(0)),
        DataType::Float32 => ScalarValue::Float32(Some(0.0)),
        DataType::Float64 => ScalarValue::Float64(Some(0.0)),
        DataType::Decimal128(precision, scale) => {
            ScalarValue::Decimal128(Some(0), *precision, *scale)
        }
        DataType::Decimal256(precision, scale) => {
            ScalarValue::Decimal256(Some(0.into()), *precision, *scale)
        }
        // For non-numeric types, default to Int32
        _ => ScalarValue::Int32(Some(0)),
    }
}

// Reuse native zero detection and change validity only, preserving the input type.
#[derive(Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct SparkNullIfZero(IsZeroFunc);

fn mask_integer_zeros<T: arrow::datatypes::ArrowPrimitiveType>(
    values: &arrow::array::PrimitiveArray<T>,
) -> arrow::array::ArrayRef {
    use arrow::array::{Array, PrimitiveArray};
    use arrow::buffer::{BooleanBuffer, NullBuffer};

    let nonzero =
        BooleanBuffer::collect_bool(values.len(), |i| values.value(i) != T::Native::default());
    let valid = match values.nulls() {
        Some(input) => input.inner() & &nonzero,
        None => nonzero,
    };
    Arc::new(PrimitiveArray::<T>::new(
        values.values().clone(),
        Some(NullBuffer::new(valid)),
    ))
}

impl ScalarUDFImpl for SparkNullIfZero {
    fn name(&self) -> &str {
        "spark_nullifzero"
    }

    fn signature(&self) -> &datafusion_expr::Signature {
        self.0.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(
        &self,
        input: datafusion_expr::ScalarFunctionArgs,
    ) -> datafusion_common::Result<datafusion_expr::ColumnarValue> {
        use arrow::array::AsArray;
        use arrow::compute::kernels::nullif::nullif;
        use datafusion_expr::ColumnarValue;
        let [value] =
            datafusion_common::utils::take_function_args(self.name(), input.args.as_slice())?;
        if let ColumnarValue::Array(array) = value {
            use arrow::datatypes::{Int32Type, Int64Type};

            match array.data_type() {
                DataType::Int32 => {
                    return Ok(ColumnarValue::Array(mask_integer_zeros(
                        array.as_primitive::<Int32Type>(),
                    )));
                }
                DataType::Int64 => {
                    return Ok(ColumnarValue::Array(mask_integer_zeros(
                        array.as_primitive::<Int64Type>(),
                    )));
                }
                _ => {}
            }
        }
        let value = value.clone();
        let zero = self
            .0
            .invoke_with_args(datafusion_expr::ScalarFunctionArgs {
                return_field: Arc::new(
                    input
                        .return_field
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::Boolean),
                ),
                ..input
            })?;
        match (value, zero) {
            (ColumnarValue::Array(value), ColumnarValue::Array(zero)) => Ok(ColumnarValue::Array(
                nullif(value.as_ref(), zero.as_boolean())?,
            )),
            (
                ColumnarValue::Scalar(value),
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))),
            ) => Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(
                &value.data_type(),
            )?)),
            (ColumnarValue::Scalar(value), ColumnarValue::Scalar(ScalarValue::Boolean(_))) => {
                Ok(ColumnarValue::Scalar(value))
            }
            _ => datafusion_common::internal_err!("iszero returned an unexpected value shape"),
        }
    }
}

#[test]
fn integer_divisor_mask_matches_nullif_zero_on_sliced_inputs() -> datafusion_common::Result<()> {
    use arrow::array::{Array, ArrayRef, Int32Array, Int64Array};
    use arrow::buffer::NullBuffer;
    use arrow::datatypes::Field;
    use datafusion::functions::core::nullif::NullIfFunc;
    use datafusion_expr::{ColumnarValue, ScalarFunctionArgs};

    let mask = NullBuffer::from(vec![
        false, true, false, true, true, false, true, false, true,
    ]);
    let arrays: [ArrayRef; 4] = [
        Arc::new(Int32Array::from(vec![
            0,
            1,
            -1,
            0,
            i32::MAX,
            i32::MIN,
            0,
            4,
            5,
        ])),
        Arc::new(Int64Array::from(vec![
            1,
            -1,
            2,
            i64::MAX,
            i64::MIN,
            3,
            4,
            5,
            6,
        ])),
        Arc::new(Int32Array::new(
            vec![0, i32::MIN, 0, 0, -1, i32::MAX, 12, -6, 0].into(),
            Some(mask.clone()),
        )),
        Arc::new(Int64Array::new(
            vec![0, i64::MIN, 0, 0, -1, i64::MAX, 12, -6, 0].into(),
            Some(mask),
        )),
    ];
    for input in arrays {
        for (offset, len) in [(0, 9), (1, 7), (1, 1), (2, 1), (3, 1), (3, 0)] {
            let array = input.slice(offset, len);
            let f = Arc::new(Field::new("x", array.data_type().clone(), true));
            let v = ColumnarValue::Array(array.clone());
            let z = ColumnarValue::Scalar(ScalarValue::new_zero(array.data_type())?);
            let args = |values: Vec<ColumnarValue>| ScalarFunctionArgs {
                arg_fields: vec![f.clone(); values.len()],
                args: values,
                number_rows: len,
                return_field: f.clone(),
                config_options: Arc::new(Default::default()),
            };
            let original = NullIfFunc::new()
                .invoke_with_args(args(vec![v.clone(), z]))?
                .into_array(len)?;
            let candidate = SparkNullIfZero::default()
                .invoke_with_args(args(vec![v]))?
                .into_array(len)?;
            assert_eq!(original.to_data(), candidate.to_data());
            assert_eq!(
                array.to_data().buffers()[0].as_ptr(),
                candidate.to_data().buffers()[0].as_ptr()
            );
        }
    }
    for value in [
        ScalarValue::Int32(Some(0)),
        ScalarValue::Int32(Some(-5)),
        ScalarValue::Int32(None),
        ScalarValue::Int64(Some(0)),
        ScalarValue::Int64(Some(i64::MIN)),
        ScalarValue::Int64(None),
    ] {
        let f = Arc::new(Field::new("x", value.data_type(), true));
        let z = ColumnarValue::Scalar(ScalarValue::new_zero(&value.data_type())?);
        let typed = ColumnarValue::Scalar(value);
        let args = |values: Vec<ColumnarValue>| ScalarFunctionArgs {
            arg_fields: vec![f.clone(); values.len()],
            args: values,
            number_rows: 1,
            return_field: f.clone(),
            config_options: Arc::new(Default::default()),
        };
        let old = NullIfFunc::new()
            .invoke_with_args(args(vec![typed.clone(), z]))?
            .into_array(1)?;
        let new = SparkNullIfZero::default()
            .invoke_with_args(args(vec![typed]))?
            .into_array(1)?;
        assert_eq!(old.to_data(), new.to_data());
    }
    Ok(())
}

#[test]
fn nullifzero_preserves_type_and_value_buffers() -> datafusion_common::Result<()> {
    use arrow::array::{Array, ArrayRef, Float16Array, Float32Array, Float64Array};
    use arrow::datatypes::Field;
    use datafusion_common::config::ConfigOptions;
    use datafusion_expr::{ColumnarValue, ScalarFunctionArgs};
    let run = |value: ColumnarValue, rows| {
        let field = Arc::new(Field::new("x", value.data_type(), true));
        SparkNullIfZero::default().invoke_with_args(ScalarFunctionArgs {
            args: vec![value],
            arg_fields: vec![field.clone()],
            number_rows: rows,
            return_field: field,
            config_options: Arc::new(ConfigOptions::default()),
        })
    };
    let values = [
        Some(-0.0),
        Some(0.0),
        None,
        Some(-2.0),
        Some(2.0),
        Some(f64::INFINITY),
        Some(f64::NAN),
    ];
    let arrays: [ArrayRef; 3] = [
        Arc::new(Float16Array::from_iter(
            values.map(|v| v.map(half::f16::from_f64)),
        )),
        Arc::new(Float32Array::from_iter(values.map(|v| v.map(|v| v as f32)))),
        Arc::new(Float64Array::from_iter(values)),
    ];
    for input in arrays {
        for (offset, len) in [(0, 7), (1, 4), (0, 0)] {
            let input = input.slice(offset, len);
            let output = run(ColumnarValue::Array(input.clone()), len)?.into_array(len)?;
            assert_eq!(output.data_type(), input.data_type());
            assert_eq!(
                output.to_data().buffers()[0].as_ptr(),
                input.to_data().buffers()[0].as_ptr()
            );
            for i in 0..len {
                assert_eq!(output.is_null(i), offset + i < 3);
            }
        }
        for index in 0..input.len() {
            let value = ScalarValue::try_from_array(&input, index)?;
            let result = run(ColumnarValue::Scalar(value.clone()), 1)?;
            let ColumnarValue::Scalar(result) = result else {
                panic!("expected scalar")
            };
            assert_eq!(result.data_type(), value.data_type());
            assert_eq!(result.is_null(), index < 3);
            if index >= 3 {
                assert_eq!(format!("{result:?}"), format!("{value:?}"));
            }
        }
    }
    Ok(())
}

/// Implementation of nullifzero function with type-aware casting
fn nullifzero(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;

    // Get the data type of the input argument
    let data_type = arg.to_field(function_context.schema)?.1.data_type().clone();

    if data_type.is_floating() {
        return Ok(ScalarUDF::from(SparkNullIfZero::default()).call(vec![arg]));
    }

    // Create a zero literal with the same type as the input
    let zero_literal = lit(create_zero_literal(&data_type));

    // Return nullif(arg, zero_literal)
    Ok(expr_fn::nullif(arg, zero_literal))
}

/// Implementation of zeroifnull function with type-aware casting
fn zeroifnull(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;

    // Get the data type of the input argument
    let data_type = arg.to_field(function_context.schema)?.1.data_type().clone();

    // Create a zero literal with the same type as the input
    let zero_literal = lit(create_zero_literal(&data_type));

    // Return nvl(arg, zero_literal)
    Ok(expr_fn::nvl(arg, zero_literal))
}

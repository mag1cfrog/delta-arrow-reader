// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::functions::expr_fn;
use datafusion_common::ScalarValue;
use datafusion_expr::{ExprSchemable, Operator, ScalarUDF, cast, expr, lit, when};
use datafusion_spark::function::bitmap::expr_fn as bitmap_fn;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::misc::hll_sketch::{HllSketchEstimateFunction, HllUnionFunction};
use sail_function::scalar::misc::monotonically_increasing_id::SparkMonotonicallyIncreasingId;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::misc::spark_aes::{
    SparkAESDecrypt, SparkAESEncrypt, SparkTryAESDecrypt, SparkTryAESEncrypt,
};
use sail_function::scalar::misc::spark_partition_id::SparkPartitionId;
use sail_function::scalar::misc::theta_sketch::{
    ThetaDifferenceFunction, ThetaIntersectionFunction, ThetaSketchEstimateFunction,
    ThetaUnionFunction,
};
use sail_function::scalar::misc::version::SparkVersion;
use sail_function::sketch::DEFAULT_THETA_LG_NOM_ENTRIES;

use crate::error::{PlanError, PlanResult};
use crate::formatter::SparkPlanFormatter;
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

fn assert_true(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let (err_msg, col) = if arguments.len() == 1 {
        let col = arguments.one()?;
        let name = function_context
            .argument_display_names
            .first()
            .cloned()
            .unwrap_or_else(|| col.to_string());
        (lit(format!("'{name}' is not true!")), col)
    } else if arguments.len() == 2 {
        let (col, err_msg) = arguments.two()?;
        (err_msg, col)
    } else {
        return Err(PlanError::invalid(format!(
            "assert_true expects at most two arguments, got {}",
            arguments.len()
        )));
    };

    Ok(expr::Expr::Case(expr::Case {
        expr: None,
        when_then_expr: vec![(
            Box::new(expr::Expr::IsNotTrue(Box::new(col))),
            Box::new(expr::Expr::ScalarFunction(expr::ScalarFunction {
                func: Arc::new(ScalarUDF::from(RaiseError::new_user_error())),
                args: vec![err_msg],
            })),
        )],
        else_expr: Some(Box::new(lit(ScalarValue::Null))),
    }))
}

fn current_catalog(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments.zero()?;
    Ok(lit(input
        .function_context
        .session_context
        .state()
        .config()
        .options()
        .catalog
        .default_catalog
        .clone()))
}

fn current_database(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments.zero()?;
    Ok(lit(input
        .function_context
        .session_context
        .state()
        .config()
        .options()
        .catalog
        .default_schema
        .clone()))
}

fn current_user(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments.zero()?;
    Ok(lit(input
        .function_context
        .plan_config
        .session_user_id
        .clone()))
}

fn type_of(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let expr = arguments.one()?;
    let data_type = expr.get_type(function_context.schema)?;
    let type_of = SparkPlanFormatter.data_type_to_simple_string(&data_type)?;
    Ok(lit(type_of))
}

fn bitmap_coordinate_argument(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let value = input.arguments.one()?;
    Ok(match value.get_type(input.function_context.schema) {
        Ok(DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Null) => {
            cast(value, DataType::Int64)
        }
        _ => value,
    })
}

fn bitmap_bit_position(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let value = bitmap_coordinate_argument(input)?;
    let num_bits = 8 * 4 * 1024;
    Ok(when(
        value.clone().gt(lit(0)),
        (value.clone() - lit(1)) % lit(num_bits),
    )
    .when(lit(true), (-value) % lit(num_bits))
    .end()?)
}

fn bitmap_bucket_number(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let value = bitmap_coordinate_argument(input)?;
    let num_bits = 8 * 4 * 1024;
    Ok(when(
        value.clone().gt(lit(0)),
        lit(1) + (value.clone() - lit(1)) / lit(num_bits),
    )
    .when(lit(true), value / lit(num_bits))
    .end()?)
}

fn theta_union(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let arguments = match arguments.len() {
        2 => {
            let (first, second) = arguments.two()?;
            vec![first, second, lit(DEFAULT_THETA_LG_NOM_ENTRIES)]
        }
        3 => {
            let (first, second, lg_nom_entries) = arguments.three()?;
            vec![first, second, cast(lg_nom_entries, DataType::Int32)]
        }
        count => {
            return Err(PlanError::invalid(format!(
                "theta_union requires 2 or 3 arguments, got {count}"
            )));
        }
    };
    Ok(ScalarUDF::from(ThetaUnionFunction::new()).call(arguments))
}

fn hll_union(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let arguments = match arguments.len() {
        2 => {
            let (first, second) = arguments.two()?;
            vec![first, second, lit(false)]
        }
        3 => {
            let (first, second, allow_different_lg_config_k) = arguments.three()?;
            vec![
                first,
                second,
                cast(allow_different_lg_config_k, DataType::Boolean),
            ]
        }
        count => {
            return Err(PlanError::invalid(format!(
                "hll_union requires 2 or 3 arguments, got {count}"
            )));
        }
    };
    Ok(ScalarUDF::from(HllUnionFunction::new()).call(arguments))
}

pub(super) fn list_built_in_misc_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("aes_decrypt", F::udf(SparkAESDecrypt::new())),
        ("aes_encrypt", F::udf(SparkAESEncrypt::new())),
        ("assert_true", F::custom(assert_true)),
        ("bitmap_bit_position", F::custom(bitmap_bit_position)),
        ("bitmap_bucket_number", F::custom(bitmap_bucket_number)),
        ("bitmap_count", F::unary(bitmap_fn::bitmap_count)),
        ("current_catalog", F::custom(current_catalog)),
        ("current_database", F::custom(current_database)),
        ("current_path", F::unknown("current_path")),
        ("current_schema", F::custom(current_database)),
        ("current_user", F::custom(current_user)),
        ("from_avro", F::unknown("from_avro")),
        ("from_protobuf", F::unknown("from_protobuf")),
        ("equal_null", F::binary_op(Operator::IsNotDistinctFrom)),
        (
            "hll_sketch_estimate",
            F::udf(HllSketchEstimateFunction::new()),
        ),
        ("hll_union", F::custom(hll_union)),
        ("theta_difference", F::udf(ThetaDifferenceFunction::new())),
        (
            "theta_intersection",
            F::udf(ThetaIntersectionFunction::new()),
        ),
        (
            "theta_sketch_estimate",
            F::udf(ThetaSketchEstimateFunction::new()),
        ),
        ("theta_union", F::custom(theta_union)),
        (
            "tuple_difference_double",
            F::unknown("tuple_difference_double"),
        ),
        (
            "tuple_difference_integer",
            F::unknown("tuple_difference_integer"),
        ),
        (
            "tuple_difference_theta_double",
            F::unknown("tuple_difference_theta_double"),
        ),
        (
            "tuple_difference_theta_integer",
            F::unknown("tuple_difference_theta_integer"),
        ),
        (
            "tuple_intersection_double",
            F::unknown("tuple_intersection_double"),
        ),
        (
            "tuple_intersection_integer",
            F::unknown("tuple_intersection_integer"),
        ),
        (
            "tuple_intersection_theta_double",
            F::unknown("tuple_intersection_theta_double"),
        ),
        (
            "tuple_intersection_theta_integer",
            F::unknown("tuple_intersection_theta_integer"),
        ),
        (
            "tuple_sketch_estimate_double",
            F::unknown("tuple_sketch_estimate_double"),
        ),
        (
            "tuple_sketch_estimate_integer",
            F::unknown("tuple_sketch_estimate_integer"),
        ),
        (
            "tuple_sketch_summary_double",
            F::unknown("tuple_sketch_summary_double"),
        ),
        (
            "tuple_sketch_summary_integer",
            F::unknown("tuple_sketch_summary_integer"),
        ),
        (
            "tuple_sketch_theta_double",
            F::unknown("tuple_sketch_theta_double"),
        ),
        (
            "tuple_sketch_theta_integer",
            F::unknown("tuple_sketch_theta_integer"),
        ),
        ("tuple_union_double", F::unknown("tuple_union_double")),
        ("tuple_union_integer", F::unknown("tuple_union_integer")),
        (
            "tuple_union_theta_double",
            F::unknown("tuple_union_theta_double"),
        ),
        (
            "tuple_union_theta_integer",
            F::unknown("tuple_union_theta_integer"),
        ),
        (
            "input_file_block_length",
            F::unknown("input_file_block_length"),
        ),
        (
            "input_file_block_start",
            F::unknown("input_file_block_start"),
        ),
        ("input_file_name", F::unknown("input_file_name")),
        ("java_method", F::unknown("java_method")),
        (
            "monotonically_increasing_id",
            F::udf(SparkMonotonicallyIncreasingId::new()),
        ),
        ("raise_error", F::udf(RaiseError::new_user_error())),
        ("reflect", F::unknown("reflect")),
        ("schema_of_avro", F::unknown("schema_of_avro")),
        ("session_user", F::custom(current_user)),
        ("spark_partition_id", F::udf(SparkPartitionId::new())),
        ("to_avro", F::unknown("to_avro")),
        ("to_protobuf", F::unknown("to_protobuf")),
        ("try_aes_encrypt", F::udf(SparkTryAESEncrypt::new())),
        ("try_aes_decrypt", F::udf(SparkTryAESDecrypt::new())),
        ("try_reflect", F::unknown("try_reflect")),
        ("typeof", F::custom(type_of)),
        ("user", F::custom(current_user)),
        ("uuid", F::nullary(expr_fn::uuid)),
        ("version", F::udf(SparkVersion::new())),
    ]
}

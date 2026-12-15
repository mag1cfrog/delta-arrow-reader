// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
mod bigint_array_literal_index;

use crate::expression_errors::is_locally_evaluable;
use crate::function::concat::concat_function;
use datafusion::arrow::datatypes::DataType;
use datafusion_common::ScalarValue;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, when};
use datafusion_functions::math::expr_fn::abs;
use datafusion_functions_nested::expr_fn;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::collection::spark_collection_length::SparkCollectionLength;
use sail_function::scalar::collection::spark_reverse::SparkReverse;
use sail_function::scalar::misc::raise_error::RaiseError;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

use self::bigint_array_literal_index::BigIntArrayAtLiteralIndex;

fn size(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let value = input.arguments.one()?;

    let length = match value.get_type(input.function_context.schema)? {
        DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(..)
        | DataType::LargeList(_)
        | DataType::LargeListView(_) => cast(
            ScalarUDF::from(SparkCollectionLength::Array(Default::default())).call(vec![value]),
            DataType::Int32,
        ),
        DataType::Map(..) => cast(
            ScalarUDF::from(SparkCollectionLength::Map(Default::default())).call(vec![value]),
            DataType::Int32,
        ),
        DataType::Null => cast(value, DataType::Int32),
        wrong_type => {
            return Err(PlanError::InvalidArgument(format!(
                "size expects List or Map as argument, got {wrong_type:?}"
            )));
        }
    };
    let options = input.function_context.plan_config;
    if !options.ansi_mode && options.legacy_size_of_null {
        Ok(datafusion_functions::core::expr_fn::coalesce(vec![
            length,
            lit(-1i32),
        ]))
    } else {
        Ok(length)
    }
}

fn element_at(input: ScalarFunctionInput, is_try: bool) -> PlanResult<expr::Expr> {
    let (collection, element) = input.arguments.two()?;
    let collection_type = collection.get_type(input.function_context.schema)?;
    let name = if is_try {
        "try_element_at"
    } else {
        "element_at"
    };
    let field = match &collection_type {
        DataType::List(field)
        | DataType::ListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::LargeList(field)
        | DataType::LargeListView(field) => field,
        DataType::Map(..) => {
            return Ok(expr_fn::array_element(
                expr_fn::map_extract(collection, element),
                lit(1),
            ));
        }
        wrong_type => {
            return Ok(ScalarUDF::from(RaiseError::new()).call(vec![lit(format!(
                "{name} expects List or Map type as first argument, got {wrong_type:?}"
            ))]));
        }
    };
    let index_type = element.get_type(input.function_context.schema)?;
    if matches!(index_type, DataType::Int64 | DataType::Null) {
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] {name} requires an INT array index, got {index_type}"
        )));
    }
    let literal_index = match &element {
        expr::Expr::Literal(ScalarValue::Int32(index), _) => *index,
        _ => None,
    };
    let strict = !is_try && input.function_context.plan_config.ansi_mode;
    if matches!(&collection, expr::Expr::Column(_))
        && matches!(&collection_type, DataType::List(_) | DataType::LargeList(_))
        && let Some(index) = literal_index
        && field.data_type() == &DataType::Int64
        && index > 0
    {
        return Ok(ScalarUDF::from(BigIntArrayAtLiteralIndex {
            zero_based_index: index as usize - 1,
            error_out_of_bounds: strict,
        })
        .call(vec![collection]));
    }
    let zero = format!(
        "{name}: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)"
    );
    let bounds = "element_at: the index is out of bounds";
    // Only constant lookups participate in Spark's array error preparation.
    // Even ARRAY(z) with a known length needs an input row to fail.
    let constant =
        is_locally_evaluable(&collection, false)? && is_locally_evaluable(&element, false)?;
    let error = ScalarUDF::from(if constant {
        RaiseError::new_array_index_error()
    } else {
        RaiseError::new()
    });
    let missing = if strict {
        error.call(vec![lit(bounds)])
    } else {
        lit(ScalarValue::Null)
    };
    let length = expr_fn::array_length(collection.clone());
    Ok(when(collection.clone().is_null(), lit(ScalarValue::Null))
        .when(element.clone().eq(lit(0)), error.call(vec![lit(zero)]))
        .when(abs(element.clone()).not_between(lit(1), length), missing)
        .otherwise(expr_fn::array_element(collection, element))?)
}

pub(super) fn list_built_in_collection_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("cardinality", F::custom(size)),
        ("deep_size", F::unary(expr_fn::cardinality)),
        ("element_at", F::custom(|input| element_at(input, false))),
        ("size", F::custom(size)),
        ("concat", concat_function()),
        (
            "reverse",
            F::typed_null_result(F::udf(SparkReverse::new()), DataType::Utf8),
        ),
        ("try_element_at", F::custom(|input| element_at(input, true))),
    ]
}

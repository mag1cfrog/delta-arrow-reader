// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
mod bigint_array_literal_index;

use crate::function::SparkConcat;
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
use crate::function::common::{
    ScalarFunction, ScalarFunctionInput, drop_inherited_column_metadata,
};

use self::bigint_array_literal_index::BigIntArrayAtLiteralIndex;

pub(in crate::function) fn is_bigint_array_lookup(udf: &ScalarUDF) -> bool {
    udf.inner().is::<BigIntArrayAtLiteralIndex>()
}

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
    let literal_index = match &element {
        expr::Expr::Literal(ScalarValue::Int32(index), _) => *index,
        expr::Expr::Literal(ScalarValue::Int64(Some(index)), _) => i32::try_from(*index).ok(),
        _ => None,
    };
    if let (DataType::List(field) | DataType::LargeList(field), expr::Expr::Column(_), Some(index)) =
        (&collection_type, &collection, literal_index)
        && field.data_type() == &DataType::Int64
        && index > 0
    {
        return Ok(ScalarUDF::from(BigIntArrayAtLiteralIndex {
            zero_based_index: index as usize - 1,
            error_out_of_bounds: !is_try && input.function_context.plan_config.ansi_mode,
        })
        .call(vec![collection]));
    }
    let (name, null_or_out_of_bounds) = if is_try {
        ("try_element_at", lit(ScalarValue::Null))
    } else {
        (
            "element_at",
            if input.function_context.plan_config.ansi_mode {
                ScalarUDF::from(RaiseError::new())
                    .call(vec![lit("element_at: the index is out of bounds")])
            } else {
                lit(ScalarValue::Null)
            },
        )
    };

    Ok(match collection_type {
        DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(..)
        | DataType::LargeList(_)
        | DataType::LargeListView(_) => {
            when(element.clone().eq(lit(0)), ScalarUDF::from(RaiseError::new()).call(
            vec![lit(format!("{name}: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)"))]
                )).when( abs(element.clone()).not_between(lit(1), expr_fn::array_length(collection.clone())),
                null_or_out_of_bounds
                )
                .when(lit(true), expr_fn::array_element(collection, element)).end()?
        }
        DataType::Map(..) => {
            expr_fn::array_element(expr_fn::map_extract(collection, element), lit(1))
        }
        wrong_type => ScalarUDF::from(RaiseError::new()).call(vec![lit(format!(
            "{name} expects List or Map type as first argument, got {wrong_type:?}",
        ))]),
    })
}

pub(super) fn list_built_in_collection_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    let concat = SparkConcat::resolver(drop_inherited_column_metadata);
    vec![
        ("cardinality", F::custom(size)),
        ("deep_size", F::unary(expr_fn::cardinality)),
        ("element_at", F::custom(|input| element_at(input, false))),
        ("size", F::custom(size)),
        (
            "concat",
            F::custom(move |input| Ok(concat(input.arguments, input.function_context.schema))),
        ),
        (
            "reverse",
            F::typed_null_result(F::udf(SparkReverse::new()), DataType::Utf8),
        ),
        ("try_element_at", F::custom(|input| element_at(input, true))),
    ]
}

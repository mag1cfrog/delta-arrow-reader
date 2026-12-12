// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
use std::sync::{Arc, LazyLock};

use datafusion_common::ScalarValue;
use datafusion_common::arrow::datatypes::FieldRef;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::expr::{HigherOrderFunction, Lambda, LambdaVariable};
use datafusion_expr::{HigherOrderUDF, LambdaParametersProgress, ValueOrLambda, expr, lit};
use datafusion_functions_nested::expr_fn;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::spark_array_aggregate::SparkArrayAggregate;
use sail_function::scalar::array::spark_array_exists::SparkArrayExists;
use sail_function::scalar::array::spark_array_filter::SparkArrayFilter;
use sail_function::scalar::array::spark_array_forall::SparkArrayForall;
use sail_function::scalar::array::spark_array_sort::SparkArraySort;
use sail_function::scalar::array::spark_array_transform::SparkArrayTransform;

use sail_function::scalar::array::zip_with::{ZipMode, ZipWith};
use sail_function::scalar::map::map_lambda::{MapLambda, MapOperation};

use crate::config::MapKeyDedupPolicy;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

static SPARK_ZIP_WITH: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ZipWith::new(ZipMode::Array))));
static SPARK_MAP_ZIP_WITH: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(ZipWith::new(ZipMode::Map))));

static SPARK_MAP_FILTER: LazyLock<Arc<HigherOrderUDF>> = LazyLock::new(|| {
    Arc::new(HigherOrderUDF::new_from_impl(MapLambda::new(
        MapOperation::Filter,
    )))
});
static SPARK_TRANSFORM_VALUES: LazyLock<Arc<HigherOrderUDF>> = LazyLock::new(|| {
    Arc::new(HigherOrderUDF::new_from_impl(MapLambda::new(
        MapOperation::TransformValues,
    )))
});
static SPARK_TRANSFORM_KEYS: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| transform_keys_udf(false));
static SPARK_TRANSFORM_KEYS_LAST: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| transform_keys_udf(true));

fn transform_keys_udf(last_value_wins: bool) -> Arc<HigherOrderUDF> {
    Arc::new(HigherOrderUDF::new_from_impl(MapLambda::new(
        MapOperation::TransformKeys { last_value_wins },
    )))
}

static SPARK_ARRAY_FILTER_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(SparkArrayFilter::new())));

static SPARK_ARRAY_AGGREGATE_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(SparkArrayAggregate::new())));

static SPARK_ARRAY_AGGREGATE_ELEMENT_FIRST_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| {
        Arc::new(HigherOrderUDF::new_from_impl(
            SparkArrayAggregate::new_element_first(),
        ))
    });

static SPARK_ARRAY_FILTER_INDEX_FIRST_UDF: LazyLock<Arc<HigherOrderUDF>> = LazyLock::new(|| {
    Arc::new(HigherOrderUDF::new_from_impl(
        SparkArrayFilter::new_index_first(),
    ))
});

static SPARK_ARRAY_EXISTS_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(SparkArrayExists::new())));

static SPARK_ARRAY_FORALL_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(SparkArrayForall::new())));

static SPARK_ARRAY_TRANSFORM_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(SparkArrayTransform::new())));

static SPARK_ARRAY_TRANSFORM_INDEX_FIRST_UDF: LazyLock<Arc<HigherOrderUDF>> = LazyLock::new(|| {
    Arc::new(HigherOrderUDF::new_from_impl(
        SparkArrayTransform::new_index_first(),
    ))
});

static SPARK_ARRAY_SORT_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(SparkArraySort::new())));

static SPARK_ARRAY_SORT_SWAPPED_UDF: LazyLock<Arc<HigherOrderUDF>> =
    LazyLock::new(|| Arc::new(HigherOrderUDF::new_from_impl(SparkArraySort::new_swapped())));

pub(crate) fn is_higher_order_function(name: &str) -> bool {
    matches!(
        name.trim().to_lowercase().as_str(),
        "aggregate"
            | "reduce"
            | "filter"
            | "transform"
            | "exists"
            | "forall"
            | "array_sort"
            | "map_zip_with"
            | "zip_with"
            | "map_filter"
            | "transform_keys"
            | "transform_values"
    )
}

/// Returns the lambda parameter fields of a built-in higher-order function, one
/// set per lambda argument, given the fields of its arguments (`None` for the
/// lambda arguments themselves). Used by the resolver to type lambda variables
/// before resolving lambda bodies.
pub(crate) fn get_lambda_parameters(
    function_name: &str,
    fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
) -> PlanResult<Vec<Vec<FieldRef>>> {
    let udf = match function_name.trim().to_lowercase().as_str() {
        "aggregate" | "reduce" => &SPARK_ARRAY_AGGREGATE_UDF,
        "filter" => &SPARK_ARRAY_FILTER_UDF,
        "transform" => &SPARK_ARRAY_TRANSFORM_UDF,
        "exists" => &SPARK_ARRAY_EXISTS_UDF,
        "forall" => &SPARK_ARRAY_FORALL_UDF,
        "array_sort" => &SPARK_ARRAY_SORT_UDF,
        "map_zip_with" => &SPARK_MAP_ZIP_WITH,
        "zip_with" => &SPARK_ZIP_WITH,
        "map_filter" => &SPARK_MAP_FILTER,
        "transform_keys" => &SPARK_TRANSFORM_KEYS,
        "transform_values" => &SPARK_TRANSFORM_VALUES,
        other => {
            return Err(PlanError::internal(format!(
                "not a higher-order function: {other}"
            )));
        }
    };
    match udf.lambda_parameters(0, fields)? {
        LambdaParametersProgress::Complete(params) => Ok(params),
        LambdaParametersProgress::Partial(_) => Err(PlanError::internal(format!(
            "unresolved lambda parameters for function: {function_name}"
        ))),
    }
}

/// Returns whether the lambda body references the given lambda parameter,
/// ignoring occurrences shadowed by a nested lambda that redeclares it.
fn lambda_body_uses_param(body: &expr::Expr, param: &str) -> PlanResult<bool> {
    let mut found = false;
    body.apply(|e| {
        Ok(match e {
            expr::Expr::Lambda(inner) if inner.params.iter().any(|p| p == param) => {
                TreeNodeRecursion::Jump
            }
            expr::Expr::LambdaVariable(variable) if variable.name == param => {
                found = true;
                TreeNodeRecursion::Stop
            }
            _ => TreeNodeRecursion::Continue,
        })
    })?;
    Ok(found)
}

pub(super) fn lambda_with_fresh_parameter(body: expr::Expr, base: &str) -> PlanResult<expr::Expr> {
    let mut parameter = base.to_owned();
    while lambda_body_uses_param(&body, &parameter)? {
        parameter.push('_');
    }
    Ok(expr::Expr::Lambda(Lambda::new(vec![parameter], body)))
}

/// Builds a `(array, lambda)` higher-order function expression supporting Spark's
/// optional 0-based index parameter `(x, i) -> ...`.
///
/// An index-only lambda `(x, i) -> p(i)` is rewritten to `i -> p(i)` over
/// `udf_index_first`, whose parameters are `[index, element]`, so evaluating it
/// does not materialize the unused element parameter. Physical projections
/// preserve every declared parameter slot, including unused ones.
fn array_lambda_with_index(
    name: &str,
    input: ScalarFunctionInput,
    udf: &LazyLock<Arc<HigherOrderUDF>>,
    udf_index_first: &LazyLock<Arc<HigherOrderUDF>>,
) -> PlanResult<expr::Expr> {
    let (array, lambda) = input.arguments.two()?;
    let (func, lambda) = match lambda {
        expr::Expr::Lambda(lambda) if lambda.params.len() > 2 => {
            return Err(PlanError::AnalysisError(format!(
                "`{name}` expects a lambda function with 1 or 2 parameters, got {}",
                lambda.params.len()
            )));
        }
        expr::Expr::Lambda(lambda)
            if lambda.params.len() == 2
                && !lambda_body_uses_param(&lambda.body, &lambda.params[0])?
                && lambda_body_uses_param(&lambda.body, &lambda.params[1])? =>
        {
            let Lambda { params, body } = lambda;
            let (_element, index) = params.two()?;
            (
                Arc::clone(udf_index_first),
                expr::Expr::Lambda(Lambda {
                    params: vec![index],
                    body,
                }),
            )
        }
        lambda => (Arc::clone(udf), lambda),
    };
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![array, lambda],
    )))
}

fn filter(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    array_lambda_with_index(
        "filter",
        input,
        &SPARK_ARRAY_FILTER_UDF,
        &SPARK_ARRAY_FILTER_INDEX_FIRST_UDF,
    )
}

fn transform(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    array_lambda_with_index(
        "transform",
        input,
        &SPARK_ARRAY_TRANSFORM_UDF,
        &SPARK_ARRAY_TRANSFORM_INDEX_FIRST_UDF,
    )
}

fn zip_with(input: ScalarFunctionInput, udf: &Arc<HigherOrderUDF>) -> PlanResult<expr::Expr> {
    let (left, right, lambda) = input.arguments.three()?;
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::clone(udf),
        vec![left, right, lambda],
    )))
}

fn map_lambda(input: ScalarFunctionInput, udf: &Arc<HigherOrderUDF>) -> PlanResult<expr::Expr> {
    let (map, lambda) = input.arguments.two()?;
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::clone(udf),
        vec![map, lambda],
    )))
}

fn transform_keys(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let udf =
        if input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin {
            &SPARK_TRANSFORM_KEYS_LAST
        } else {
            &SPARK_TRANSFORM_KEYS
        };
    map_lambda(input, udf)
}

fn exists(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (array, lambda) = input.arguments.two()?;
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::clone(&SPARK_ARRAY_EXISTS_UDF),
        vec![array, lambda],
    )))
}

fn forall(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (array, lambda) = input.arguments.two()?;
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        Arc::clone(&SPARK_ARRAY_FORALL_UDF),
        vec![array, lambda],
    )))
}

/// Enforces the exact lambda arity Spark requires for a higher-order
/// `aggregate`/`reduce` argument, but only on a direct `Expr::Lambda` match.
///
/// The UDF binding only rejects lambdas with too many parameters, so a `merge`
/// lambda with fewer than 2 parameters would otherwise bind silently to a prefix
/// and return a wrong result instead of erroring like Spark
/// (`INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH`).
///
/// Direct expr matching is unreliable for aliased or otherwise-wrapped lambdas,
/// so anything that is not a bare `Expr::Lambda` falls back to the lenient path
/// (no arity check here) until expr matching is improved more broadly.
fn expect_lambda_arity(role: &str, expr: &expr::Expr, arity: usize) -> PlanResult<()> {
    if let expr::Expr::Lambda(lambda) = expr
        && lambda.params.len() != arity
    {
        // Mirrors Spark's `INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH`
        // wording, naming no function (`aggregate`/`reduce` share this builder).
        return Err(PlanError::AnalysisError(format!(
            "Invalid lambda function call. The {role} lambda function expects {arity} arguments, but got {}",
            lambda.params.len()
        )));
    }
    Ok(())
}

fn aggregate(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let args = input.arguments;
    let (array, zero, merge, finish) = match args.len() {
        3 => {
            let (array, zero, merge) = args.three()?;
            let acc = match &merge {
                expr::Expr::Lambda(lambda) => lambda
                    .params
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "acc".to_string()),
                _ => "acc".to_string(),
            };
            let finish = expr::Expr::Lambda(Lambda::new(
                vec![acc.clone()],
                expr::Expr::LambdaVariable(LambdaVariable::new(acc, None)),
            ));
            (array, zero, merge, finish)
        }
        4 => args.four()?,
        n => {
            return Err(PlanError::AnalysisError(format!(
                "`aggregate` expects 3 or 4 arguments, got {n}"
            )));
        }
    };
    expect_lambda_arity("merge", &merge, 2)?;
    expect_lambda_arity("finish", &finish, 1)?;
    let (func, merge) = match merge {
        expr::Expr::Lambda(lambda)
            if lambda.params.len() == 2
                && !lambda_body_uses_param(&lambda.body, &lambda.params[0])?
                && lambda_body_uses_param(&lambda.body, &lambda.params[1])? =>
        {
            let Lambda { params, body } = lambda;
            let (_acc, element) = params.two()?;
            (
                Arc::clone(&SPARK_ARRAY_AGGREGATE_ELEMENT_FIRST_UDF),
                expr::Expr::Lambda(Lambda {
                    params: vec![element],
                    body,
                }),
            )
        }
        merge => (Arc::clone(&SPARK_ARRAY_AGGREGATE_UDF), merge),
    };
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![array, zero, merge, finish],
    )))
}

/// Spark's array_sort always puts NULLs last, regardless of sort direction
/// https://spark.apache.org/docs/latest/api/sql/index.html#array_sort
fn array_sort_spark(array: expr::Expr, asc: expr::Expr) -> PlanResult<expr::Expr> {
    let (sort, nulls) = match asc {
        expr::Expr::Literal(ScalarValue::Boolean(Some(true)), _metadata) => (
            lit(ScalarValue::Utf8(Some("ASC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS LAST".to_string()))),
        ),
        expr::Expr::Literal(ScalarValue::Boolean(Some(false)), _metadata) => (
            lit(ScalarValue::Utf8(Some("DESC".to_string()))),
            lit(ScalarValue::Utf8(Some("NULLS LAST".to_string()))),
        ),
        _ => {
            return Err(PlanError::invalid(format!(
                "Invalid asc value for array_sort_spark: {asc}"
            )));
        }
    };
    Ok(expr_fn::array_sort(array, sort, nulls))
}

/// Builds `array_sort(array)` (no comparator) and the comparator form
/// `array_sort(array, (left, right) -> int)`.
///
/// Expectations (a 2-parameter comparator, plus the swapped rewrite below) are
/// only enforced on a direct `Expr::Lambda` match; any other shape (e.g. an
/// aliased or otherwise wrapped expression) is passed through to the UDF
/// unchanged rather than rejected, mirroring `aggregate`/`array_lambda_with_index`.
///
/// A comparator using only its second parameter (`(l, r) -> f(r)`, `l` unused)
/// is rewritten to `r -> f(r)` over `SPARK_ARRAY_SORT_SWAPPED_UDF`, which feeds
/// parameters in `[right, left]` order and avoids materializing the unused left
/// input. Physical projections preserve every declared parameter slot. This
/// mirrors the index-first rewrite in [`array_lambda_with_index`].
fn array_sort(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let (array, rest) = input.arguments.at_least_one()?;

    if rest.is_empty() {
        // array_sort(array) without lambda - ascending order, NULLs last (Spark behavior).
        return array_sort_spark(array, lit(true));
    }

    let comparator = rest.one()?;
    let (func, comparator) = match comparator {
        expr::Expr::Lambda(lambda) if lambda.params.len() != 2 => {
            return Err(PlanError::AnalysisError(format!(
                "`array_sort` expects a comparator lambda with 2 parameters, got {}",
                lambda.params.len()
            )));
        }
        expr::Expr::Lambda(lambda)
            if !lambda_body_uses_param(&lambda.body, &lambda.params[0])?
                && lambda_body_uses_param(&lambda.body, &lambda.params[1])? =>
        {
            let Lambda { params, body } = lambda;
            let (_left, right) = params.two()?;
            (
                Arc::clone(&SPARK_ARRAY_SORT_SWAPPED_UDF),
                expr::Expr::Lambda(Lambda {
                    params: vec![right],
                    body,
                }),
            )
        }
        comparator => (Arc::clone(&SPARK_ARRAY_SORT_UDF), comparator),
    };
    Ok(expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
        func,
        vec![array, comparator],
    )))
}

pub(super) fn list_built_in_lambda_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("aggregate", F::custom(aggregate)),
        ("array_sort", F::custom(array_sort)),
        ("exists", F::custom(exists)),
        ("filter", F::custom(filter)),
        ("forall", F::custom(forall)),
        (
            "map_filter",
            F::custom(|input| map_lambda(input, &SPARK_MAP_FILTER)),
        ),
        (
            "map_zip_with",
            F::custom(|input| zip_with(input, &SPARK_MAP_ZIP_WITH)),
        ),
        ("reduce", F::custom(aggregate)),
        ("transform", F::custom(transform)),
        ("transform_keys", F::custom(transform_keys)),
        (
            "transform_values",
            F::custom(|input| map_lambda(input, &SPARK_TRANSFORM_VALUES)),
        ),
        (
            "zip_with",
            F::custom(|input| zip_with(input, &SPARK_ZIP_WITH)),
        ),
    ]
}

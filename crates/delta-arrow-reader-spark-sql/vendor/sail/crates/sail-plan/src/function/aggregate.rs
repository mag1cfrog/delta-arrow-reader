// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion::functions::expr_fn::coalesce;
use datafusion::functions_aggregate::{
    approx_distinct, array_agg, average, bit_and_or_xor, bool_and_or, correlation, count,
    covariance, first_last, grouping, percentile_cont, stddev, string_agg, sum, variance,
};
use datafusion::functions_nested::string::array_to_string;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::utils::expr::COUNT_STAR_EXPANSION;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::expr::{AggregateFunction, AggregateFunctionParams};
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::utils::{find_aggregate_exprs, find_window_exprs};
use datafusion_expr::{
    AggregateUDF, BinaryExpr, ExprSchemable, Operator, ScalarUDF, cast, expr, lit, when,
};
use lazy_static::lazy_static;
use sail_common::spec::SAIL_LIST_FIELD_NAME;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::aggregate::approx_percentile::approx_percentile_udaf;
use sail_function::aggregate::bitmap_and_agg::BitmapAndAggFunction;
use sail_function::aggregate::bitmap_construct_agg::BitmapConstructAggFunction;
use sail_function::aggregate::bitmap_or_agg::BitmapOrAggFunction;
use sail_function::aggregate::count_min_sketch::CountMinSketchFunction;
use sail_function::aggregate::grouping_id::GroupingIdFunction;
use sail_function::aggregate::histogram_numeric::HistogramNumericFunction;
use sail_function::aggregate::hll_sketch::{HllSketchAggFunction, HllUnionAggFunction};
use sail_function::aggregate::kurtosis::KurtosisFunction;
use sail_function::aggregate::max_min_by::{MaxByFunction, MinByFunction};
use sail_function::aggregate::mode::ModeFunction;
use sail_function::aggregate::percentile::PercentileFunction;
use sail_function::aggregate::percentile_disc::percentile_disc_udaf;
use sail_function::aggregate::product::ProductFunction;
use sail_function::aggregate::regr::{Regr, RegrType};
use sail_function::aggregate::schema_of_variant_agg::SchemaOfVariantAggFunction;
use sail_function::aggregate::skewness::SkewnessFunc;
use sail_function::aggregate::theta_sketch::{
    ThetaIntersectionAggFunction, ThetaSketchAggFunction, ThetaUnionAggFunction,
};
use sail_function::aggregate::top_by_count::TopByCount;
use sail_function::aggregate::try_avg::TryAvgFunction;
use sail_function::aggregate::try_sum::TrySumWithBatchReduction;
use sail_function::scalar::spark_cast_numeric_to_integer::SparkCastNumericToInteger;
use sail_function::scalar::spark_cast_string_to_boolean::SparkCastStringToBoolean;
use sail_function::scalar::spark_cast_string_to_float::SparkCastStringToFloat;
use sail_function::scalar::spark_cast_string_to_integer::{
    SparkCastStringToInteger, StringIntegerCastMode,
};
use sail_function::scalar::struct_function::StructFunction;
use sail_logical_plan::monotonic_id::{MonotonicIdNode, MonotonicIdPurpose};
use sail_logical_plan::spark_partition_id::SparkPartitionIdNode;

use crate::error::{PlanError, PlanResult};
use crate::function::collection_result::RequireNonNullCollectionElements;
use crate::function::common::without_metadata_annotations;
use crate::function::common::{
    AggFunction, AggFunctionBuilder, AggFunctionInput, FunctionContextInput, count_min_sketch_args,
    dictionary_string_argument, get_arguments_and_null_treatment, get_null_treatment,
    hll_args_with_default_lg, hll_union_args_with_default_allow_different_lg,
    theta_args_with_default_lg,
};
use crate::function::transform_count_star_wildcard_expr;

lazy_static! {
    static ref BUILT_IN_AGGREGATE_FUNCTIONS: HashMap<&'static str, AggFunction> =
        list_built_in_aggregate_functions()
            .into_iter()
            .map(|(name, function)| (name, with_numeric_coercion(name, function)))
            .collect();
}

fn avg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let (mut args, null_treatment) =
        get_arguments_and_null_treatment(input.arguments, input.ignore_nulls)?;
    if args
        .first()
        .map(|arg| arg.get_type(input.function_context.schema))
        .transpose()?
        == Some(DataType::Null)
    {
        args[0] = cast(args[0].clone(), DataType::Float64);
    }
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: average::avg_udaf(),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment,
        },
    }))
}

fn spark_sum(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let AggFunctionInput {
        arguments,
        distinct,
        ignore_nulls,
        filter,
        order_by,
        function_context,
    } = input;
    let supports_linear_rewrite =
        !distinct && ignore_nulls.is_none() && filter.is_none() && order_by.is_empty();
    let arguments = if supports_linear_rewrite {
        arguments
            .into_iter()
            .map(|argument| {
                widen_safe_linear_sum_argument(argument, function_context.schema.as_ref())
            })
            .collect()
    } else {
        arguments
    };

    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: sum::sum_udaf(),
        params: AggregateFunctionParams {
            args: arguments,
            distinct,
            filter,
            order_by,
            null_treatment: get_null_treatment(ignore_nulls),
        },
    }))
}

pub(super) fn string_numeric_argument_count(name: &str) -> usize {
    // Percentiles coerce the value expression, leaving fraction and tuning arguments alone.
    match name {
        "avg" | "mean" | "sum" | "std" | "stddev" | "stddev_pop" | "stddev_samp" | "variance"
        | "var_pop" | "var_samp" | "skewness" | "kurtosis" | "median" | "percentile"
        | "approx_percentile" | "percentile_approx" => 1,
        "corr" | "covar_pop" | "covar_samp" | "regr_avgx" | "regr_avgy" | "regr_count"
        | "regr_intercept" | "regr_r2" | "regr_slope" | "regr_sxx" | "regr_sxy" | "regr_syy" => 2,
        _ => 0,
    }
}

fn with_numeric_coercion(name: &'static str, function: AggFunction) -> AggFunction {
    let numeric_arguments = string_numeric_argument_count(name);
    if numeric_arguments == 0 {
        return function;
    }
    AggFunctionBuilder::custom(move |mut input| {
        let coerced_string = coerce_numeric_arguments(
            name,
            &mut input.arguments,
            numeric_arguments,
            input.filter.as_deref(),
            &input.function_context,
        )?;
        let result = function(input)?;
        if name == "regr_count" && coerced_string {
            Ok(cast(result, DataType::Int64))
        } else {
            Ok(result)
        }
    })
}

pub(super) fn coerce_numeric_arguments(
    name: &str,
    arguments: &mut [expr::Expr],
    numeric_arguments: usize,
    filter: Option<&expr::Expr>,
    context: &FunctionContextInput<'_>,
) -> PlanResult<bool> {
    // Spark resolves SUM over an untyped expression to DOUBLE, including windows.
    // Keep the input expression so that it still runs on the selected rows.
    if name == "sum"
        && let [argument] = arguments
        && argument.get_type(context.schema).ok() == Some(DataType::Null)
    {
        *argument = cast(argument.clone(), DataType::Float64);
        return Ok(false);
    }
    let mut coerced_string = false;
    for argument in arguments.iter_mut().take(numeric_arguments) {
        coerced_string |= coerce_string_numeric_argument(
            argument,
            filter,
            context.schema,
            context.plan_config.ansi_mode,
        )?;
    }
    Ok(coerced_string)
}

fn coerce_string_numeric_argument(
    argument: &mut expr::Expr,
    filter: Option<&expr::Expr>,
    schema: &DFSchema,
    ansi_mode: bool,
) -> PlanResult<bool> {
    let Ok(argument_type) = argument.get_type(schema) else {
        return Ok(false);
    };
    if !argument_type.is_string() {
        return Ok(false);
    }

    let value = if ansi_mode && let Some(filter) = filter {
        // Grouped aggregates evaluate arguments before FILTER. Mask excluded rows
        // before applying the fallible ANSI cast.
        let null_value = ScalarValue::try_from(&argument_type)?;
        when(filter.clone(), argument.clone()).otherwise(lit(null_value))?
    } else {
        argument.clone()
    };
    *argument = ScalarUDF::from(SparkCastStringToFloat::try_new(
        DataType::Float64,
        !ansi_mode,
    )?)
    .call(vec![value]);
    Ok(true)
}

fn widen_safe_linear_sum_argument(
    argument: expr::Expr,
    schema: &datafusion_common::DFSchema,
) -> expr::Expr {
    if argument.get_type(schema).ok() != Some(DataType::Int32) {
        return argument;
    }
    let expr::Expr::BinaryExpr(BinaryExpr { left, op, right }) = &argument else {
        return argument;
    };
    if *op != Operator::Plus {
        return argument;
    }

    let left_literal = widen_int32_literal(left);
    let right_literal = widen_int32_literal(right);
    let (value, widened_literal, value_expression, literal_is_left) =
        match (left_literal, right_literal) {
            (Some((value, literal)), None) => (value, literal, right.as_ref(), true),
            (None, Some((value, literal))) => (value, literal, left.as_ref(), false),
            _ => return argument,
        };
    let Ok(value_type) = value_expression.get_type(schema) else {
        return argument;
    };
    let Some((minimum, maximum)) = signed_integer_bounds(&value_type) else {
        return argument;
    };
    if minimum + value < i64::from(i32::MIN) || maximum + value > i64::from(i32::MAX) {
        return argument;
    }

    let widened_value = cast(value_expression.clone(), DataType::Int64);
    if literal_is_left {
        widened_literal + widened_value
    } else {
        widened_value + widened_literal
    }
}

fn widen_int32_literal(argument: &expr::Expr) -> Option<(i64, expr::Expr)> {
    let expr::Expr::Literal(ScalarValue::Int32(Some(value)), metadata) = argument else {
        return None;
    };
    let value = i64::from(*value);
    Some((
        value,
        expr::Expr::Literal(ScalarValue::Int64(Some(value)), metadata.clone()),
    ))
}

fn signed_integer_bounds(data_type: &DataType) -> Option<(i64, i64)> {
    match data_type {
        DataType::Int8 => Some((i64::from(i8::MIN), i64::from(i8::MAX))),
        DataType::Int16 => Some((i64::from(i16::MIN), i64::from(i16::MAX))),
        DataType::Int32 => Some((i64::from(i32::MIN), i64::from(i32::MAX))),
        _ => None,
    }
}

fn grouping_id(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let AggFunctionInput {
        arguments,
        distinct,
        ignore_nulls,
        filter,
        order_by,
        function_context: _,
    } = input;
    if distinct || ignore_nulls.is_some() || filter.is_some() || !order_by.is_empty() {
        return Err(PlanError::invalid("invalid grouping_id function clause"));
    }
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(GroupingIdFunction::new())),
        params: AggregateFunctionParams {
            args: arguments,
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
    }))
}

fn first_value(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let (args, null_treatment) =
        get_arguments_and_null_treatment(input.arguments, input.ignore_nulls)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: first_last::first_value_udaf(),
        params: AggregateFunctionParams {
            args,
            // Spark's `EliminateDistinct` strips DISTINCT from `First` as duplicate-agnostic.
            distinct: false,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment,
        },
    }))
}

fn last_value(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let (args, null_treatment) =
        get_arguments_and_null_treatment(input.arguments, input.ignore_nulls)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: first_last::last_value_udaf(),
        params: AggregateFunctionParams {
            args,
            // Spark's `EliminateDistinct` strips DISTINCT from `Last` as duplicate-agnostic.
            distinct: false,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment,
        },
    }))
}

fn kurtosis(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(KurtosisFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn product(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(ProductFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

pub(super) fn extrema_aggregate(
    arguments: &mut [expr::Expr],
    context: &FunctionContextInput,
    is_max: bool,
) -> PlanResult<AggregateUDF> {
    let [_, ordering, count_expr] = arguments else {
        return Ok(if is_max {
            AggregateUDF::from(MaxByFunction::new())
        } else {
            AggregateUDF::from(MinByFunction::new())
        });
    };
    let schema = context.schema;
    let (_, key_field) = ordering.to_field(schema)?;
    if !top_by_key_is_orderable(&key_field) {
        return Err(PlanError::analysis(
            "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] The ordering argument must be orderable",
        ));
    }
    *ordering = super::float_keys::normalize_spark_float_key(ordering.clone(), schema)?;
    let ansi = context.plan_config.ansi_mode;
    let count_type = count_expr.get_type(schema)?;
    let state = context.session_context.state();
    let simplifier = ExprSimplifier::new(
        SimplifyContext::builder()
            .with_schema(schema.clone())
            .with_query_execution_start_time(state.execution_props().query_execution_start_time)
            .with_config_options(state.config_options().clone())
            .build(),
    );
    let coerced = match count_type {
        DataType::Int32 | DataType::Null => count_expr.clone(),
        DataType::Int8 | DataType::Int16 => cast(count_expr.clone(), DataType::Int32),
        t if t.is_decimal() => cast(count_expr.clone(), DataType::Int32),
        t if t.is_numeric() => ScalarUDF::from(SparkCastNumericToInteger::try_new(
            DataType::Int32,
            ansi,
            false,
        )?)
        .call(vec![count_expr.clone()]),
        t if t.is_string() => {
            let mode = if ansi {
                StringIntegerCastMode::Ansi
            } else {
                StringIntegerCastMode::Legacy
            };
            ScalarUDF::from(SparkCastStringToInteger::try_new(DataType::Int32, mode)?)
                .call(vec![count_expr.clone()])
        }
        _ => {
            return Err(PlanError::analysis(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The count must be coercible to INT",
            ));
        }
    };
    let expr::Expr::Literal(value, _) = simplifier.simplify(coerced)? else {
        return Err(PlanError::analysis(
            "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] The count must be a constant INT",
        ));
    };
    let ScalarValue::Int32(Some(count @ 1..=100_000)) = value else {
        return Err(PlanError::analysis(
            "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] The count must be between 1 and 100000",
        ));
    };
    *count_expr = lit(count);
    Ok(AggregateUDF::from(TopByCount::new(is_max, count as usize)))
}

fn top_by_key_is_orderable(field: &Field) -> bool {
    if is_variant_storage_field(field) || super::common::holds_calendar_interval(field.data_type())
    {
        return false;
    }
    match field.data_type() {
        DataType::Map(_, _) => false,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => top_by_key_is_orderable(field),
        DataType::Struct(fields) => fields.iter().all(|field| top_by_key_is_orderable(field)),
        _ => true,
    }
}

fn extrema_by(mut input: AggFunctionInput, is_max: bool) -> PlanResult<expr::Expr> {
    let func = extrema_aggregate(&mut input.arguments, &input.function_context, is_max)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(func),
        params: AggregateFunctionParams {
            args: input.arguments,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn mode(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(ModeFunction::new())),
        params: AggregateFunctionParams {
            args: input.arguments,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn schema_of_variant_agg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(SchemaOfVariantAggFunction::new())),
        params: AggregateFunctionParams {
            args: input.arguments,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn percentile_cont(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    ordered_set_percentile(input, percentile_cont::percentile_cont_udaf())
}

fn percentile_disc(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    ordered_set_percentile(input, percentile_disc_udaf(ansi_mode))
}

fn ordered_set_percentile(
    input: AggFunctionInput,
    func: Arc<AggregateUDF>,
) -> PlanResult<expr::Expr> {
    let mut sort = input.order_by.one()?;
    let percentile = input.arguments.one()?;
    let context = input.function_context;
    sort.expr = dictionary_string_argument(sort.expr, context.schema);
    coerce_string_numeric_argument(
        &mut sort.expr,
        input.filter.as_deref(),
        context.schema,
        context.plan_config.ansi_mode,
    )?;

    // DataFusion expects the WITHIN GROUP value as the first aggregate argument too.
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func,
        params: AggregateFunctionParams {
            args: vec![sort.expr.clone(), percentile],
            distinct: input.distinct,
            filter: input.filter,
            order_by: vec![sort],
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn skewness(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = input
        .arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(SkewnessFunc::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn try_sum(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = input.arguments;

    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(TrySumWithBatchReduction::default())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn try_avg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = input.arguments;

    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(TryAvgFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn count(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let AggFunctionInput {
        arguments,
        mut distinct,
        ignore_nulls,
        filter,
        order_by,
        function_context,
    } = input;
    let null_treatment = get_null_treatment(ignore_nulls);
    // For COUNT(DISTINCT *), the resolver already expanded the wildcard to column references
    // (with hidden-column filtering). For COUNT(*), convert to COUNT(1).
    let mut args = transform_count_star_wildcard_expr(arguments);
    if args.is_empty() {
        if function_context
            .plan_config
            .legacy_allow_parameterless_count
        {
            args.push(lit(ScalarValue::Null));
        } else {
            return Err(PlanError::invalid(
                "The `count` function requires at least one parameter; set \
                 `spark.sql.legacy.allowParameterlessCount` to true to restore the legacy \
                 COUNT() result of zero",
            ));
        }
    }

    // Keep original arguments until the complete query has passed type checking.
    if args.iter().try_fold(false, |found, argument| {
        if found {
            Ok(true)
        } else {
            aggregate_argument_needs_validation(argument)
        }
    })? {
        return Ok(expr::Expr::AggregateFunction(AggregateFunction {
            func: count::count_udaf(),
            params: AggregateFunctionParams {
                args,
                distinct,
                filter,
                order_by,
                null_treatment,
            },
        }));
    }

    let filter = match filter {
        Some(filter)
            if matches!(
                filter.as_ref(),
                expr::Expr::Literal(ScalarValue::Boolean(Some(true)), _)
            ) =>
        {
            None
        }
        Some(filter)
            if matches!(
                filter.as_ref(),
                expr::Expr::Literal(ScalarValue::Boolean(Some(false) | None), _)
                    | expr::Expr::Literal(ScalarValue::Null, _)
            ) =>
        {
            args = vec![lit(ScalarValue::Null)];
            None
        }
        filter => filter,
    };

    if args.iter().all(is_typed_null_literal) {
        // Keep an aggregate in the plan so global COUNT still emits one row on empty input.
        args = vec![lit(ScalarValue::Null)];
        distinct = false;
    }

    if distinct && order_by.is_empty() && args.iter().all(is_non_null_literal) {
        // A distinct tuple of constants contributes exactly one value when the filtered input is
        // non-empty. Express that through row COUNT so exact table cardinality can answer it.
        let rows = expr::Expr::AggregateFunction(AggregateFunction {
            func: count::count_udaf(),
            params: AggregateFunctionParams {
                args: vec![expr::Expr::Literal(COUNT_STAR_EXPANSION, None)],
                distinct: false,
                filter,
                order_by,
                null_treatment,
            },
        });
        return Ok(when(rows.gt(lit(0_i64)), lit(1_i64)).otherwise(lit(0_i64))?);
    }

    if !distinct {
        let mut nullable_args = Vec::with_capacity(args.len());
        for argument in args {
            if argument.nullable(function_context.schema)?
                && !matches!(&argument, expr::Expr::Column(column) if nullable_args.iter().any(
                    |existing| matches!(existing, expr::Expr::Column(other) if other == column)
                ))
            {
                nullable_args.push(argument);
            }
        }
        // COUNT only tests whether every argument is non-null. Arguments proven non-null can be
        // removed; an empty remainder is DataFusion's canonical COUNT(*) expansion.
        args = if nullable_args.is_empty() {
            vec![expr::Expr::Literal(COUNT_STAR_EXPANSION, None)]
        } else {
            nullable_args
        };
    }
    // TODO: remove StructFunction call when count distinct from multiple arguments is implemented
    // https://github.com/apache/datafusion/blob/58ddf0d4390c770bc571f3ac2727c7de77aa25ab/datafusion/functions-aggregate/src/count.rs#L333
    let args = if distinct && (args.len() > 1) {
        // In Spark, COUNT(DISTINCT col1, col2, ...) skips rows where ANY column is NULL.
        // Since we wrap multiple columns into a struct for DataFusion, a struct with NULL
        // fields is still a non-NULL value and would be counted. To match Spark semantics,
        // return NULL (instead of a struct with NULL fields) when any argument is NULL.
        // Compute any_null first (borrowing args), then move args into .call() to avoid cloning.
        let any_null = args
            .iter()
            .map(|arg| arg.clone().is_null())
            .reduce(|a, b| a.or(b));
        let struct_expr = ScalarUDF::from(StructFunction::new(
            (0..args.len()).map(|i| format!("col{i}")).collect(),
        ))
        .call(args);
        // `any_null` is always `Some` here since `args.len() > 1` guarantees `reduce` succeeds.
        match any_null {
            Some(any_null) => vec![expr::Expr::Case(expr::Case {
                expr: None,
                when_then_expr: vec![(Box::new(any_null), Box::new(lit(ScalarValue::Null)))],
                else_expr: Some(Box::new(struct_expr)),
            })],
            None => vec![struct_expr],
        }
    } else {
        args
    };
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: count::count_udaf(),
        params: AggregateFunctionParams {
            args,
            distinct,
            filter,
            order_by,
            null_treatment,
        },
    }))
}

fn is_typed_null_literal(expression: &expr::Expr) -> bool {
    match without_metadata_annotations(expression) {
        expr::Expr::Alias(alias) => is_typed_null_literal(alias.expr.as_ref()),
        expr::Expr::Literal(value, _) => value.is_null(),
        expr::Expr::Cast(cast) => is_typed_null_literal(cast.expr.as_ref()),
        expr::Expr::TryCast(cast) => is_typed_null_literal(cast.expr.as_ref()),
        _ => false,
    }
}

fn is_non_null_literal(expression: &expr::Expr) -> bool {
    match without_metadata_annotations(expression) {
        expr::Expr::Alias(alias) => is_non_null_literal(alias.expr.as_ref()),
        expr::Expr::Literal(value, _) => !value.is_null(),
        _ => false,
    }
}

fn min_value(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    duplicate_agnostic_extreme(input, false)
}

fn max_value(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    duplicate_agnostic_extreme(input, true)
}

fn duplicate_agnostic_extreme(input: AggFunctionInput, is_max: bool) -> PlanResult<expr::Expr> {
    let function = crate::function::float_extrema::extrema_udaf(
        &input.arguments,
        input.function_context.schema,
        is_max,
    )?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: function,
        params: AggregateFunctionParams {
            args: input.arguments,
            // Duplicate elimination cannot change an extremum, and retaining DISTINCT creates
            // an avoidable grouped aggregate that prevents exact-statistics substitution.
            distinct: false,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn count_if(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let predicate = input
        .arguments
        .one()
        .map_err(|_| PlanError::invalid("`count_if` requires 1 argument"))?;
    let schema = input.function_context.schema;
    let predicate = coerce_count_if_predicate(
        predicate,
        schema,
        input.function_context.plan_config.ansi_mode,
    )?;
    if let Some(filter) = &input.filter
        && filter.get_type(schema)? != DataType::Boolean
    {
        return Err(PlanError::invalid("COUNT_IF FILTER requires BOOLEAN"));
    }
    if aggregate_argument_needs_validation(&predicate)?
        || input
            .filter
            .as_deref()
            .map_or(Ok(false), aggregate_argument_needs_validation)?
    {
        // Keep pending COUNT_IF fields distinct from native COUNT while deferring checks.
        let argument_name = format!("count_if({})", predicate.schema_name());
        return Ok(expr::Expr::AggregateFunction(AggregateFunction {
            func: Arc::new(
                count::count_udaf()
                    .as_ref()
                    .clone()
                    .with_aliases(["count_if"]),
            ),
            params: AggregateFunctionParams {
                args: vec![predicate.alias(argument_name)],
                distinct: input.distinct,
                order_by: input.order_by,
                filter: input.filter,
                null_treatment: get_null_treatment(input.ignore_nulls),
            },
        }));
    }
    let counts_no_rows = filtered_count_if_is_constant_zero(
        &predicate,
        input.filter.as_deref(),
        &input.function_context,
    )?;
    let plain_boolean_column = input.filter.is_none()
        && !input.distinct
        && input.order_by.is_empty()
        && input.ignore_nulls.is_none()
        && matches!(predicate, expr::Expr::Column(_))
        && predicate.get_type(schema)? == DataType::Boolean;
    let (argument, filter) = if plain_boolean_column {
        // The native filter skips false and NULL without materializing a count argument.
        (lit(1_i64), Some(Box::new(predicate)))
    } else if counts_no_rows {
        (lit(ScalarValue::Boolean(None)), None)
    } else if !matches!(predicate, expr::Expr::Column(_))
        && let Some(filter) = input.filter
    {
        // DataFusion applies an aggregate FILTER before evaluating the argument.
        // Spark evaluates a computed COUNT_IF predicate even on filtered rows.
        (lit(1_i64), Some(Box::new(predicate.and(*filter))))
    } else {
        (
            when(!predicate.clone(), lit(ScalarValue::Boolean(None))).otherwise(predicate)?,
            input.filter,
        )
    };
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: count::count_udaf(),
        params: AggregateFunctionParams {
            args: vec![argument],
            distinct: input.distinct,
            order_by: input.order_by,
            filter,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

pub(super) fn filtered_count_if_is_constant_zero(
    predicate: &expr::Expr,
    filter: Option<&expr::Expr>,
    function_context: &FunctionContextInput,
) -> PlanResult<bool> {
    Ok(if let Some(filter) = filter {
        let state = function_context.session_context.state();
        let simplifier = ExprSimplifier::new(
            SimplifyContext::builder()
                .with_schema(function_context.schema.clone())
                .with_query_execution_start_time(state.execution_props().query_execution_start_time)
                .with_config_options(state.config_options().clone())
                .build(),
        );
        // Constant errors precede removal of a false FILTER or false/NULL argument.
        let predicate = simplifier.simplify(predicate.clone())?;
        let filter = simplifier.simplify(filter.clone())?;
        matches!(
            filter,
            expr::Expr::Literal(ScalarValue::Boolean(Some(false)), _)
        ) || matches!(
            predicate,
            expr::Expr::Literal(
                ScalarValue::Boolean(Some(false) | None) | ScalarValue::Null,
                _
            )
        )
    } else {
        false
    })
}

pub(super) fn coerce_count_if_predicate(
    predicate: expr::Expr,
    schema: &DFSchema,
    ansi_mode: bool,
) -> PlanResult<expr::Expr> {
    Ok(match predicate.get_type(schema)? {
        DataType::Boolean | DataType::Null => predicate,
        data_type if data_type.is_string() && ansi_mode => {
            ScalarUDF::from(SparkCastStringToBoolean::new(false)).call(vec![predicate])
        }
        other => {
            return Err(PlanError::invalid(format!(
                "COUNT_IF requires a BOOLEAN argument, got {other}"
            )));
        }
    })
}

pub(crate) fn require_deterministic_scalar_expression(
    expression: &expr::Expr,
    clause: &str,
) -> PlanResult<()> {
    if !find_aggregate_exprs([expression]).is_empty() {
        return Err(PlanError::invalid(format!(
            "{clause} cannot contain an aggregate function"
        )));
    }
    if !find_window_exprs([expression]).is_empty() {
        return Err(PlanError::invalid(format!(
            "{clause} cannot contain a window function"
        )));
    }
    if expression.is_volatile() {
        return Err(PlanError::invalid(format!(
            "{clause} requires a deterministic expression"
        )));
    }
    Ok(())
}

pub(crate) fn aggregate_argument_needs_validation(
    expression: &expr::Expr,
) -> datafusion_common::Result<bool> {
    Ok(!find_aggregate_exprs([expression]).is_empty()
        || !find_window_exprs([expression]).is_empty()
        || expression_is_nondeterministic(expression)?)
}

pub(crate) fn expression_is_nondeterministic(
    expression: &expr::Expr,
) -> datafusion_common::Result<bool> {
    expression.exists(|expression| {
        if expression.is_volatile_node() {
            return Ok(true);
        }
        let expr::Expr::ScalarSubquery(subquery) = expression else {
            return Ok(false);
        };
        let mut volatile = false;
        subquery.subquery.apply_with_subqueries(|plan| {
            if let datafusion_expr::LogicalPlan::Extension(extension) = plan {
                let node = extension.node.as_any();
                volatile |= node.is::<SparkPartitionIdNode>()
                    || node
                        .downcast_ref::<MonotonicIdNode>()
                        .is_some_and(|node| node.purpose() == MonotonicIdPurpose::SqlFunction);
            }
            plan.apply_expressions(|expression| {
                volatile |= expression.is_volatile();
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(if volatile {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        Ok(volatile)
    })
}

fn collect_set(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    // Spark's collect_set ignores NULLs by default
    let ignore_nulls = input.ignore_nulls.or(Some(true));
    let arg = input.arguments.one()?;
    let element_type = arg.get_type(schema)?;

    // WORKAROUND: DataFusion's array_agg doesn't properly handle null_treatment when distinct=true
    // So we need to add an explicit filter for NULLs
    let (filter, null_treatment) = if ignore_nulls == Some(true) {
        let null_filter = arg.clone().is_not_null();
        let combined_filter = match input.filter {
            Some(existing) => existing.as_ref().clone().and(null_filter),
            None => null_filter,
        };
        // Don't use null_treatment when we have explicit filter
        (Some(Box::new(combined_filter)), None)
    } else {
        (input.filter, get_null_treatment(ignore_nulls))
    };

    let agg = expr::Expr::AggregateFunction(AggregateFunction {
        func: array_agg::array_agg_udaf(),
        params: AggregateFunctionParams {
            args: vec![arg],
            distinct: true,
            order_by: input.order_by,
            filter,
            null_treatment,
        },
    });
    Ok(coalesce_to_empty_array(
        agg,
        &element_type,
        ignore_nulls == Some(true),
    ))
}

fn array_agg_compacted(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    // Spark's collect_list ignores NULLs by default
    let ignore_nulls = input.ignore_nulls.or(Some(true));
    let arg = input.arguments.one()?;
    let element_type = arg.get_type(schema)?;

    // WORKAROUND: DataFusion's array_agg doesn't properly handle null_treatment when distinct=true
    // So we need to add an explicit filter for NULLs when both distinct and ignore_nulls are true
    let (filter, null_treatment) = if input.distinct && ignore_nulls == Some(true) {
        let null_filter = arg.clone().is_not_null();
        let combined_filter = match input.filter {
            Some(existing) => existing.as_ref().clone().and(null_filter),
            None => null_filter,
        };
        // Don't use null_treatment when we have explicit filter
        (Some(Box::new(combined_filter)), None)
    } else {
        (input.filter, get_null_treatment(ignore_nulls))
    };

    let agg = expr::Expr::AggregateFunction(AggregateFunction {
        func: array_agg::array_agg_udaf(),
        params: AggregateFunctionParams {
            args: vec![arg],
            distinct: input.distinct,
            order_by: input.order_by,
            filter,
            null_treatment,
        },
    });
    Ok(coalesce_to_empty_array(
        agg,
        &element_type,
        ignore_nulls == Some(true),
    ))
}

/// Spark's `collect_list`/`collect_set` return an empty array for a group with no (non-NULL)
/// values to collect, but DataFusion's `array_agg` returns NULL over zero rows. Coalesce the
/// aggregate to a typed empty array so the empty case matches Spark instead of yielding NULL.
pub(super) fn coalesce_to_empty_array(
    agg: expr::Expr,
    element_type: &DataType,
    ignore_nulls: bool,
) -> expr::Expr {
    let empty = ScalarValue::List(ScalarValue::new_list_nullable(&[], element_type));
    // Constant folding can tighten nested fields; retain their analyzed type.
    let agg = cast(agg, DataType::new_list(element_type.clone(), true));
    let result = coalesce(vec![agg, lit(empty)]);
    if ignore_nulls {
        ScalarUDF::from(RequireNonNullCollectionElements).call(vec![result])
    } else {
        result
    }
}

pub(super) fn direct_string_agg_delimiter(
    value_type: &DataType,
    delimiter: &expr::Expr,
) -> Option<expr::Expr> {
    if value_type == &DataType::Utf8
        && let expr::Expr::Literal(ScalarValue::Utf8(Some(delimiter)), _) = delimiter
    {
        // Scalar expansion shares the bytes of a Utf8View delimiter across the input batch.
        Some(lit(ScalarValue::Utf8View(Some(delimiter.clone()))))
    } else {
        None
    }
}

fn listagg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (agg_col, other_args) = input.arguments.at_least_one()?;
    let value_type = agg_col.get_type(schema)?;
    let agg_col = if value_type == DataType::Null {
        cast(agg_col, DataType::Utf8)
    } else {
        agg_col
    };
    let delim = other_args.first().cloned().unwrap_or_else(|| lit(""));

    if !input.distinct
        && input.order_by.is_empty()
        && other_args.len() <= 1
        && let Some(view_delimiter) = direct_string_agg_delimiter(&value_type, &delim)
    {
        let aggregate = expr::Expr::AggregateFunction(AggregateFunction {
            func: string_agg::string_agg_udaf(),
            params: AggregateFunctionParams {
                args: vec![agg_col, view_delimiter],
                distinct: false,
                order_by: Vec::new(),
                filter: input.filter,
                null_treatment: None,
            },
        });
        return Ok(aggregate.cast_to(&DataType::Utf8, schema)?);
    }

    let agg = expr::Expr::AggregateFunction(AggregateFunction {
        func: array_agg::array_agg_udaf(),
        params: AggregateFunctionParams {
            args: vec![agg_col.clone()],
            distinct: input.distinct,
            order_by: if input.distinct {
                vec![agg_col.clone().sort(true, true)]
            } else {
                input.order_by
            },
            filter: input.filter,
            null_treatment: get_null_treatment(Some(true)),
        },
    });

    let string_agg = array_to_string(
        agg.cast_to(
            &DataType::List(Arc::new(Field::new(
                SAIL_LIST_FIELD_NAME,
                DataType::Utf8,
                true,
            ))),
            schema,
        )?,
        delim.cast_to(&DataType::Utf8, schema)?,
    );

    let casted_agg = match value_type {
        DataType::Binary | DataType::BinaryView => string_agg.cast_to(&DataType::Binary, schema)?,
        DataType::LargeBinary => string_agg.cast_to(&DataType::LargeBinary, schema)?,
        _ => string_agg,
    };

    Ok(when(casted_agg.clone().is_not_null(), casted_agg)
        .when(lit(true), lit(ScalarValue::Null))
        .end()?)
}

fn histogram_numeric(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(HistogramNumericFunction::new())),
        params: AggregateFunctionParams {
            args: input.arguments,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn median(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let mut args = input.arguments.clone();
    args.push(lit(0.5_f64));
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(PercentileFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn percentile_exact(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(PercentileFunction::new())),
        params: AggregateFunctionParams {
            args: input.arguments,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn approx_count_distinct(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    Ok(coalesce(vec![
        cast(
            expr::Expr::AggregateFunction(AggregateFunction {
                func: approx_distinct::approx_distinct_udaf(),
                params: AggregateFunctionParams {
                    args: input.arguments.clone(),
                    distinct: input.distinct,
                    order_by: input.order_by,
                    filter: input.filter,
                    null_treatment: get_null_treatment(input.ignore_nulls),
                },
            }),
            DataType::Int64,
        ),
        lit(0_i64),
    ]))
}

fn hll_sketch_agg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = hll_args_with_default_lg(input.arguments, "hll_sketch_agg")?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(HllSketchAggFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn hll_union_agg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = hll_union_args_with_default_allow_different_lg(input.arguments)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(HllUnionAggFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn count_min_sketch(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = count_min_sketch_args(input.arguments)?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(CountMinSketchFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn theta_sketch_agg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = theta_args_with_default_lg(input.arguments, "theta_sketch_agg")?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(ThetaSketchAggFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

fn theta_union_agg(input: AggFunctionInput) -> PlanResult<expr::Expr> {
    let args = theta_args_with_default_lg(input.arguments, "theta_union_agg")?;
    Ok(expr::Expr::AggregateFunction(AggregateFunction {
        func: Arc::new(AggregateUDF::from(ThetaUnionAggFunction::new())),
        params: AggregateFunctionParams {
            args,
            distinct: input.distinct,
            filter: input.filter,
            order_by: input.order_by,
            null_treatment: get_null_treatment(input.ignore_nulls),
        },
    }))
}

/// Creates a list of built-in aggregate functions.
/// This is used to create a hashmap that the resolver uses to look up
/// aggregate functions by name.
fn list_built_in_aggregate_functions() -> Vec<(&'static str, AggFunction)> {
    use crate::function::common::AggFunctionBuilder as F;

    vec![
        ("any", F::default(bool_and_or::bool_or_udaf)),
        ("any_value", F::custom(first_value)),
        ("approx_count_distinct", F::custom(approx_count_distinct)),
        ("approx_percentile", F::default(approx_percentile_udaf)),
        ("array_agg", F::custom(array_agg_compacted)),
        ("avg", F::custom(avg)),
        ("bit_and", F::default(bit_and_or_xor::bit_and_udaf)),
        ("bit_or", F::default(bit_and_or_xor::bit_or_udaf)),
        ("bit_xor", F::default(bit_and_or_xor::bit_xor_udaf)),
        (
            "bitmap_and_agg",
            F::default(|| Arc::new(AggregateUDF::from(BitmapAndAggFunction::new()))),
        ),
        (
            "bitmap_construct_agg",
            F::default(|| Arc::new(AggregateUDF::from(BitmapConstructAggFunction::new()))),
        ),
        (
            "bitmap_or_agg",
            F::default(|| Arc::new(AggregateUDF::from(BitmapOrAggFunction::new()))),
        ),
        ("bool_and", F::default(bool_and_or::bool_and_udaf)),
        ("bool_or", F::default(bool_and_or::bool_or_udaf)),
        ("collect_list", F::custom(array_agg_compacted)),
        ("collect_set", F::custom(collect_set)),
        ("corr", F::default(correlation::corr_udaf)),
        ("count", F::custom(count)),
        ("count_if", F::custom(count_if)),
        ("count_min_sketch", F::custom(count_min_sketch)),
        ("covar_pop", F::default(covariance::covar_pop_udaf)),
        ("covar_samp", F::default(covariance::covar_samp_udaf)),
        ("every", F::default(bool_and_or::bool_and_udaf)),
        ("first", F::custom(first_value)),
        ("first_value", F::custom(first_value)),
        ("grouping", F::default(grouping::grouping_udaf)),
        ("grouping_id", F::custom(grouping_id)),
        ("histogram_numeric", F::custom(histogram_numeric)),
        ("hll_sketch_agg", F::custom(hll_sketch_agg)),
        ("hll_union_agg", F::custom(hll_union_agg)),
        ("kll_merge_agg_bigint", F::unknown("kll_merge_agg_bigint")),
        ("kll_merge_agg_double", F::unknown("kll_merge_agg_double")),
        ("kll_merge_agg_float", F::unknown("kll_merge_agg_float")),
        (
            "theta_intersection_agg",
            F::default(|| Arc::new(AggregateUDF::from(ThetaIntersectionAggFunction::new()))),
        ),
        ("theta_sketch_agg", F::custom(theta_sketch_agg)),
        ("theta_union_agg", F::custom(theta_union_agg)),
        ("kurtosis", F::custom(kurtosis)),
        ("last", F::custom(last_value)),
        ("last_value", F::custom(last_value)),
        ("listagg", F::custom(listagg)),
        ("max", F::custom(max_value)),
        ("max_by", F::custom(|input| extrema_by(input, true))),
        ("mean", F::default(average::avg_udaf)),
        ("measure", F::unknown("measure")),
        ("median", F::custom(median)),
        ("min", F::custom(min_value)),
        ("min_by", F::custom(|input| extrema_by(input, false))),
        ("mode", F::custom(mode)),
        ("percentile", F::custom(percentile_exact)),
        ("percentile_approx", F::default(approx_percentile_udaf)),
        ("percentile_cont", F::custom(percentile_cont)),
        ("percentile_disc", F::custom(percentile_disc)),
        ("product", F::custom(product)),
        (
            "regr_avgx",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::AvgX, "regr_avgx")))),
        ),
        (
            "regr_avgy",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::AvgY, "regr_avgy")))),
        ),
        (
            "regr_count",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Count, "regr_count")))),
        ),
        (
            "regr_intercept",
            F::default(|| {
                Arc::new(AggregateUDF::from(Regr::new(
                    RegrType::Intercept,
                    "regr_intercept",
                )))
            }),
        ),
        (
            "regr_r2",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::R2, "regr_r2")))),
        ),
        (
            "regr_slope",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Slope, "regr_slope")))),
        ),
        (
            "regr_sxx",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Sxx, "regr_sxx")))),
        ),
        (
            "regr_sxy",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Sxy, "regr_sxy")))),
        ),
        (
            "regr_syy",
            F::default(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Syy, "regr_syy")))),
        ),
        ("schema_of_variant_agg", F::custom(schema_of_variant_agg)),
        ("skewness", F::custom(skewness)),
        ("some", F::default(bool_and_or::bool_or_udaf)),
        ("std", F::default(stddev::stddev_udaf)),
        ("stddev", F::default(stddev::stddev_udaf)),
        ("stddev_pop", F::default(stddev::stddev_pop_udaf)),
        ("stddev_samp", F::default(stddev::stddev_udaf)),
        ("string_agg", F::custom(listagg)),
        ("sum", F::custom(spark_sum)),
        (
            "tuple_intersection_agg_double",
            F::unknown("tuple_intersection_agg_double"),
        ),
        (
            "tuple_intersection_agg_integer",
            F::unknown("tuple_intersection_agg_integer"),
        ),
        (
            "tuple_sketch_agg_double",
            F::unknown("tuple_sketch_agg_double"),
        ),
        (
            "tuple_sketch_agg_integer",
            F::unknown("tuple_sketch_agg_integer"),
        ),
        (
            "tuple_union_agg_double",
            F::unknown("tuple_union_agg_double"),
        ),
        (
            "tuple_union_agg_integer",
            F::unknown("tuple_union_agg_integer"),
        ),
        ("try_avg", F::custom(try_avg)),
        ("try_sum", F::custom(try_sum)),
        ("var_pop", F::default(variance::var_pop_udaf)),
        ("var_samp", F::default(variance::var_samp_udaf)),
        ("variance", F::default(variance::var_samp_udaf)),
        ("vector_avg", F::unknown("vector_avg")),
        ("vector_sum", F::unknown("vector_sum")),
    ]
}

pub(crate) fn get_built_in_aggregate_function(name: &str) -> PlanResult<AggFunction> {
    Ok(BUILT_IN_AGGREGATE_FUNCTIONS
        .get(name)
        .ok_or_else(|| PlanError::unsupported(format!("unknown aggregate function: {name}")))?
        .clone())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::Schema;
    use datafusion::prelude::SessionContext;
    use datafusion_expr::{ExprSchemable, col};

    use super::*;
    use crate::config::PlanConfig;
    use crate::function::common::FunctionContextInput;

    fn sum_test_schema(data_type: DataType) -> PlanResult<Arc<DFSchema>> {
        Ok(Arc::new(DFSchema::try_from(Schema::new(vec![
            Field::new("value", data_type, true),
            Field::new("included", DataType::Boolean, true),
        ]))?))
    }

    #[test]
    fn numeric_aggregate_casts_all_string_types() -> PlanResult<()> {
        for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let schema = sum_test_schema(data_type)?;
            for ansi_mode in [false, true] {
                let mut argument = col("value");
                assert!(coerce_string_numeric_argument(
                    &mut argument,
                    None,
                    schema.as_ref(),
                    ansi_mode,
                )?);
                let parser = SparkCastStringToFloat::try_new(DataType::Float64, !ansi_mode)?;
                assert_eq!(argument, ScalarUDF::from(parser).call(vec![col("value")]));
            }
        }
        Ok(())
    }

    #[test]
    fn ansi_string_sum_masks_filter_before_cast_and_preserves_clauses() -> PlanResult<()> {
        let schema = sum_test_schema(DataType::Utf8)?;
        let argument_display_names = ["value".to_string()];
        let plan_config = Arc::new(PlanConfig::default());
        let session_context = SessionContext::new();
        let filter = col("included");
        let sum = get_built_in_aggregate_function("sum")?;
        let expression = sum(AggFunctionInput {
            arguments: vec![col("value")],
            distinct: true,
            ignore_nulls: None,
            filter: Some(Box::new(filter.clone())),
            order_by: vec![],
            function_context: FunctionContextInput {
                argument_display_names: &argument_display_names,
                plan_config: &plan_config,
                session_context: &session_context,
                schema: &schema,
            },
        })?;

        assert_eq!(expression.get_type(schema.as_ref())?, DataType::Float64);
        assert!(expression.nullable(schema.as_ref())?);
        let expr::Expr::AggregateFunction(sum) = expression else {
            return Err(PlanError::internal("expected aggregate SUM expression"));
        };
        let masked_argument =
            when(filter.clone(), col("value")).otherwise(lit(ScalarValue::Utf8(None)))?;
        let parser = SparkCastStringToFloat::try_new(DataType::Float64, false)?;
        assert_eq!(
            sum.params.args,
            vec![ScalarUDF::from(parser).call(vec![masked_argument])]
        );
        assert_eq!(sum.params.filter, Some(Box::new(filter)));
        assert!(sum.params.distinct);
        Ok(())
    }
}

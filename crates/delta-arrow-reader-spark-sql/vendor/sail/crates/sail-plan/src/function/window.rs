// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion::functions::expr_fn::coalesce;
use datafusion::functions_aggregate::{
    approx_distinct, array_agg, average, bit_and_or_xor, bool_and_or, correlation, count,
    covariance, first_last, grouping, median, stddev, string_agg, sum, variance,
};
use datafusion::functions_nested::string::array_to_string;
use datafusion::functions_window::cume_dist::cume_dist_udwf;
use datafusion::functions_window::nth_value::{first_value_udwf, last_value_udwf, nth_value_udwf};
use datafusion::functions_window::rank::{dense_rank_udwf, percent_rank_udwf, rank_udwf};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion_common::ScalarValue;
use datafusion_expr::expr::WindowFunctionParams;
use datafusion_expr::{
    AggregateUDF, ExprSchemable, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition,
    cast, expr, lit, when,
};
use datafusion_spark::function::aggregate::try_sum::SparkTrySum;
use lazy_static::lazy_static;
use sail_common::spec::SAIL_LIST_FIELD_NAME;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::aggregate::approx_percentile::approx_percentile_udaf;
use sail_function::aggregate::bitmap_and_agg::BitmapAndAggFunction;
use sail_function::aggregate::bitmap_construct_agg::BitmapConstructAggFunction;
use sail_function::aggregate::bitmap_or_agg::BitmapOrAggFunction;
use sail_function::aggregate::count_min_sketch::CountMinSketchFunction;
use sail_function::aggregate::histogram_numeric::HistogramNumericFunction;
use sail_function::aggregate::hll_sketch::{HllSketchAggFunction, HllUnionAggFunction};
use sail_function::aggregate::kurtosis::KurtosisFunction;
use sail_function::aggregate::max_min_by::TrailingInt64ByKey;
use sail_function::aggregate::mode::ModeFunction;
use sail_function::aggregate::percentile::PercentileFunction;
use sail_function::aggregate::product::ProductFunction;
use sail_function::aggregate::regr::{Regr, RegrType};
use sail_function::aggregate::skewness::SkewnessFunc;
use sail_function::aggregate::theta_sketch::{
    ThetaIntersectionAggFunction, ThetaSketchAggFunction, ThetaUnionAggFunction,
};
use sail_function::aggregate::try_avg::TryAvgFunction;
use sail_function::window::spark_ntile_udwf;

use crate::error::{PlanError, PlanResult};
use crate::function::aggregate::{
    coalesce_to_empty_array, coerce_count_if_predicate, coerce_numeric_arguments,
    direct_string_agg_delimiter, filtered_count_if_is_constant_zero, string_numeric_argument_count,
};
use crate::function::common::{
    WinFunction, WinFunctionInput, count_min_sketch_args, drop_inherited_column_metadata,
    get_arguments_and_null_treatment, get_null_treatment, hll_args_with_default_lg,
    hll_union_args_with_default_allow_different_lg, theta_args_with_default_lg,
};
use crate::function::float_keys::normalize_spark_float_key;
use crate::function::transform_count_star_wildcard_expr;

use self::offset::{spark_lag_udwf, spark_lead_udwf};

mod bit_xor;
mod offset;

lazy_static! {
    static ref BUILT_IN_WINDOW_FUNCTIONS: HashMap<&'static str, WinFunction> =
        list_built_in_window_functions()
            .into_iter()
            .map(|(name, function)| (name, with_numeric_coercion(name, function)))
            .collect();
}

fn extrema(input: WinFunctionInput, is_max: bool) -> PlanResult<expr::Expr> {
    let function = crate::function::float_extrema::extrema_udaf(
        &input.arguments,
        input.function_context.schema,
        is_max,
    )?;
    Ok(build_aggregate_window(function, input))
}

fn nth_value(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context: _,
    } = input;
    if filter.is_some() {
        return Err(PlanError::invalid(
            "FILTER is only supported for aggregate window functions",
        ));
    }
    let mut args = arguments;
    let null_treatment = get_null_treatment(if args.len() == 3 {
        args.pop()
            .map(|e| match e {
                expr::Expr::Literal(ScalarValue::Boolean(value), _) => Ok(value),
                _ => Err(PlanError::InvalidArgument(
                    "nth_value third argument should be boolean scalar".to_string(),
                )),
            })
            .transpose()?
            .flatten()
    } else {
        ignore_nulls
    });
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::WindowUDF(nth_value_udwf()),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment,
            distinct,
        },
    })))
}

fn avg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context,
    } = input;
    let (args, null_treatment) = get_arguments_and_null_treatment(arguments, ignore_nulls)?;
    let argument = args.one()?;
    let argument = if argument.get_type(function_context.schema)? == DataType::Null {
        cast(argument, DataType::Float64)
    } else {
        argument
    };
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(average::avg_udaf()),
        params: WindowFunctionParams {
            args: vec![argument],
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment,
            distinct,
        },
    })))
}

fn with_numeric_coercion(name: &'static str, function: WinFunction) -> WinFunction {
    if matches!(name, "bit_and" | "bit_or" | "bit_xor") {
        return Arc::new(move |mut input| {
            // Spark infers INT for a VOID argument. Cast the expression so it
            // still runs on the selected rows and typed integers keep their width.
            if let [argument] = input.arguments.as_mut_slice()
                && argument.get_type(input.function_context.schema).ok() == Some(DataType::Null)
            {
                *argument = cast(argument.clone(), DataType::Int32);
            }
            function(input)
        });
    }
    let numeric_arguments = string_numeric_argument_count(name);
    if numeric_arguments == 0 {
        return function;
    }
    Arc::new(move |mut input| {
        let coerced_string = coerce_numeric_arguments(
            name,
            &mut input.arguments,
            numeric_arguments,
            None,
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

fn first_value(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context: _,
    } = input;
    let (args, null_treatment) = get_arguments_and_null_treatment(arguments, ignore_nulls)?;
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: if filter.is_some() {
            WindowFunctionDefinition::AggregateUDF(first_last::first_value_udaf())
        } else {
            WindowFunctionDefinition::WindowUDF(first_value_udwf())
        },
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment,
            distinct,
        },
    })))
}

fn last_value(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context: _,
    } = input;
    let (args, null_treatment) = get_arguments_and_null_treatment(arguments, ignore_nulls)?;
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: if filter.is_some() {
            WindowFunctionDefinition::AggregateUDF(first_last::last_value_udaf())
        } else {
            WindowFunctionDefinition::WindowUDF(last_value_udwf())
        },
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment,
            distinct,
        },
    })))
}

fn kurtosis(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context: _,
    } = input;
    let args = arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
            KurtosisFunction::new(),
        ))),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    })))
}

fn extrema_by_key(mut input: WinFunctionInput, is_max: bool) -> PlanResult<expr::Expr> {
    let eligible = input.window_frame.units == WindowFrameUnits::Rows
        && matches!(
            input.window_frame.start_bound,
            WindowFrameBound::Preceding(ScalarValue::UInt64(Some(_)))
        )
        && input.window_frame.end_bound == WindowFrameBound::CurrentRow
        && !input.order_by.is_empty()
        && input.filter.is_none()
        && !input.distinct
        && input.ignore_nulls.is_none()
        && input.arguments.len() == 2
        && input.arguments.iter().all(|arg| {
            matches!(arg, expr::Expr::Column(_))
                && matches!(
                    arg.get_type(input.function_context.schema),
                    Ok(DataType::Int64)
                )
        });
    let fun = if eligible {
        WindowFunctionDefinition::WindowUDF(Arc::new(datafusion_expr::WindowUDF::from(
            TrailingInt64ByKey::new(is_max),
        )))
    } else {
        let aggregate = super::aggregate::extrema_aggregate(
            &mut input.arguments,
            &input.function_context,
            is_max,
        )?;
        WindowFunctionDefinition::AggregateUDF(Arc::new(aggregate))
    };
    Ok(build_window(fun, input))
}

fn build_aggregate_window(func: Arc<AggregateUDF>, input: WinFunctionInput) -> expr::Expr {
    build_window(WindowFunctionDefinition::AggregateUDF(func), input)
}

fn build_window(fun: WindowFunctionDefinition, input: WinFunctionInput) -> expr::Expr {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context: _,
    } = input;
    expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun,
        params: WindowFunctionParams {
            args: arguments,
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    }))
}

fn product(mut input: WinFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments = input
        .arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(build_aggregate_window(
        Arc::new(AggregateUDF::from(ProductFunction::new())),
        input,
    ))
}

fn skewness(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context: _,
    } = input;
    let args = arguments
        .into_iter()
        .map(|arg| expr::Expr::Cast(expr::Cast::new(Box::new(arg), DataType::Float64)))
        .collect();
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
            SkewnessFunc::new(),
        ))),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    })))
}

fn hll_sketch_agg(mut input: WinFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments = hll_args_with_default_lg(input.arguments, "hll_sketch_agg")?;
    Ok(build_aggregate_window(
        Arc::new(AggregateUDF::from(HllSketchAggFunction::new())),
        input,
    ))
}

fn hll_union_agg(mut input: WinFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments = hll_union_args_with_default_allow_different_lg(input.arguments)?;
    Ok(build_aggregate_window(
        Arc::new(AggregateUDF::from(HllUnionAggFunction::new())),
        input,
    ))
}

fn count_min_sketch(mut input: WinFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments = count_min_sketch_args(input.arguments)?;
    Ok(build_aggregate_window(
        Arc::new(AggregateUDF::from(CountMinSketchFunction::new())),
        input,
    ))
}

fn theta_sketch_agg(mut input: WinFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments = theta_args_with_default_lg(input.arguments, "theta_sketch_agg")?;
    Ok(build_aggregate_window(
        Arc::new(AggregateUDF::from(ThetaSketchAggFunction::new())),
        input,
    ))
}

fn theta_union_agg(mut input: WinFunctionInput) -> PlanResult<expr::Expr> {
    input.arguments = theta_args_with_default_lg(input.arguments, "theta_union_agg")?;
    Ok(build_aggregate_window(
        Arc::new(AggregateUDF::from(ThetaUnionAggFunction::new())),
        input,
    ))
}

fn count(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context: _,
    } = input;
    let args = transform_count_star_wildcard_expr(arguments);
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(count::count_udaf()),
        params: WindowFunctionParams {
            args,
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    })))
}

fn count_if(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context,
    } = input;
    let predicate = arguments
        .one()
        .map_err(|_| PlanError::invalid("`count_if` requires 1 argument"))?;
    let predicate = coerce_count_if_predicate(
        predicate,
        function_context.schema,
        function_context.plan_config.ansi_mode,
    )?;
    let (argument, filter) =
        if filtered_count_if_is_constant_zero(&predicate, filter.as_deref(), &function_context)? {
            (lit(ScalarValue::Int32(None)), None)
        } else {
            (
                when(predicate, lit(0)).otherwise(lit(ScalarValue::Int32(None)))?,
                filter,
            )
        };
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(count::count_udaf()),
        params: WindowFunctionParams {
            args: vec![argument],
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    })))
}

fn collect_set(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    // Spark's collect_set always returns distinct values and ignores NULLs.
    // WORKAROUND: DataFusion's array_agg doesn't properly handle null_treatment
    // when distinct=true, so we add an explicit IS NOT NULL filter
    // (same workaround as the aggregate version in aggregate.rs).
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls: _,
        distinct: _,
        filter,
        function_context,
    } = input;
    let arg = normalize_spark_float_key(arguments.one()?, function_context.schema)?;
    let element_type = arg.get_type(function_context.schema)?;
    let null_filter = arg.clone().is_not_null();
    let filter = Some(Box::new(match filter {
        Some(filter) => filter.and(null_filter),
        None => null_filter,
    }));
    let aggregate = expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(array_agg::array_agg_udaf()),
        params: WindowFunctionParams {
            args: vec![arg],
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment: get_null_treatment(Some(true)),
            distinct: true,
        },
    }));
    Ok(coalesce_to_empty_array(aggregate, &element_type, true))
}

fn array_agg_compacted(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls: _,
        distinct,
        filter,
        function_context,
    } = input;
    let argument = arguments.one()?;
    let element_type = argument.get_type(function_context.schema)?;
    let aggregate = expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(array_agg::array_agg_udaf()),
        params: WindowFunctionParams {
            args: vec![argument],
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment: get_null_treatment(Some(true)),
            distinct,
        },
    }));
    Ok(coalesce_to_empty_array(aggregate, &element_type, true))
}

fn listagg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls: _,
        distinct,
        filter,
        function_context,
    } = input;
    let schema = function_context.schema;
    let (agg_col, other_args) = arguments.at_least_one()?;
    let value_type = agg_col.get_type(schema)?;
    let agg_col = if value_type == DataType::Null {
        cast(agg_col, DataType::Utf8)
    } else {
        agg_col
    };
    let delim = other_args.first().cloned().unwrap_or_else(|| lit(""));

    let bounded_rows = window_frame.units == WindowFrameUnits::Rows
        && matches!(&window_frame.start_bound, WindowFrameBound::Preceding(offset) if !offset.is_null())
        && matches!(window_frame.end_bound, WindowFrameBound::CurrentRow);
    if bounded_rows
        && !order_by.is_empty()
        && !distinct
        && other_args.len() <= 1
        && let Some(view_delimiter) = direct_string_agg_delimiter(&value_type, &delim)
    {
        let aggregate = expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
            fun: WindowFunctionDefinition::AggregateUDF(string_agg::string_agg_udaf()),
            params: WindowFunctionParams {
                args: vec![agg_col, view_delimiter],
                partition_by,
                order_by,
                window_frame,
                filter,
                null_treatment: None,
                distinct: false,
            },
        }));
        return Ok(aggregate.cast_to(&DataType::Utf8, schema)?);
    }

    let agg = expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(array_agg::array_agg_udaf()),
        params: WindowFunctionParams {
            args: vec![agg_col.clone()],
            partition_by,
            order_by,
            // order_by: if input.distinct {
            //     vec![agg_col.clone().sort(true, true)]
            // } else {
            //     input.order_by
            // },
            window_frame,
            filter,
            null_treatment: get_null_treatment(Some(true)),
            distinct,
        },
    }));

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

fn median(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context: _,
    } = input;
    Ok(cast(
        expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
            fun: WindowFunctionDefinition::AggregateUDF(median::median_udaf()),
            params: WindowFunctionParams {
                args: arguments,
                partition_by,
                order_by,
                window_frame,
                filter,
                null_treatment: get_null_treatment(ignore_nulls),
                distinct,
            },
        })),
        DataType::Float64,
    ))
}

fn percentile_exact_agg(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context: _,
    } = input;
    Ok(expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
            PercentileFunction::new(),
        ))),
        params: WindowFunctionParams {
            args: arguments,
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment: get_null_treatment(ignore_nulls),
            distinct,
        },
    })))
}

fn approx_count_distinct(input: WinFunctionInput) -> PlanResult<expr::Expr> {
    let WinFunctionInput {
        arguments,
        partition_by,
        order_by,
        window_frame,
        ignore_nulls,
        distinct,
        filter,
        function_context: _,
    } = input;
    Ok(coalesce(vec![
        cast(
            expr::Expr::WindowFunction(Box::new(expr::WindowFunction {
                fun: WindowFunctionDefinition::AggregateUDF(approx_distinct::approx_distinct_udaf()),
                params: WindowFunctionParams {
                    args: arguments,
                    partition_by,
                    order_by,
                    window_frame,
                    filter,
                    null_treatment: get_null_treatment(ignore_nulls),
                    distinct,
                },
            })),
            DataType::Int64,
        ),
        lit(0_i64),
    ]))
}

fn list_built_in_window_functions() -> Vec<(&'static str, WinFunction)> {
    use crate::function::common::WinFunctionBuilder as F;
    vec![
        // Window
        ("cume_dist", F::window(cume_dist_udwf)),
        ("dense_rank", F::window(dense_rank_udwf)),
        ("first", F::window(first_value_udwf)),
        ("first_value", F::window(first_value_udwf)),
        ("lag", F::window(spark_lag_udwf)),
        ("last", F::window(last_value_udwf)),
        ("last_value", F::window(last_value_udwf)),
        ("lead", F::window(spark_lead_udwf)),
        ("nth_value", F::custom(nth_value)),
        ("ntile", F::window(spark_ntile_udwf)),
        ("rank", F::window(rank_udwf)),
        ("row_number", F::window(row_number_udwf)),
        ("percent_rank", F::window(percent_rank_udwf)),
        // Aggregate
        ("any", F::aggregate(bool_and_or::bool_or_udaf)),
        ("any_value", F::custom(first_value)),
        ("approx_count_distinct", F::custom(approx_count_distinct)),
        ("approx_percentile", F::aggregate(approx_percentile_udaf)),
        ("array_agg", F::custom(array_agg_compacted)),
        ("array_join", F::custom(listagg)),
        ("avg", F::custom(avg)),
        ("bit_and", F::aggregate(bit_and_or_xor::bit_and_udaf)),
        ("bit_or", F::aggregate(bit_and_or_xor::bit_or_udaf)),
        ("bit_xor", F::aggregate(bit_xor::window_udaf)),
        (
            "bitmap_and_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(BitmapAndAggFunction::new()))),
        ),
        (
            "bitmap_construct_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(BitmapConstructAggFunction::new()))),
        ),
        (
            "bitmap_or_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(BitmapOrAggFunction::new()))),
        ),
        ("bool_and", F::aggregate(bool_and_or::bool_and_udaf)),
        ("bool_or", F::aggregate(bool_and_or::bool_or_udaf)),
        ("collect_list", F::custom(array_agg_compacted)),
        ("collect_set", F::custom(collect_set)),
        ("corr", F::aggregate(correlation::corr_udaf)),
        ("count", F::custom(count)),
        ("count_if", F::custom(count_if)),
        ("count_min_sketch", F::custom(count_min_sketch)),
        ("covar_pop", F::aggregate(covariance::covar_pop_udaf)),
        ("covar_samp", F::aggregate(covariance::covar_samp_udaf)),
        ("every", F::aggregate(bool_and_or::bool_and_udaf)),
        ("first", F::custom(first_value)),
        ("first_value", F::custom(first_value)),
        ("grouping", F::aggregate(grouping::grouping_udaf)),
        ("grouping_id", F::unknown("grouping_id")),
        (
            "histogram_numeric",
            F::aggregate(|| Arc::new(AggregateUDF::from(HistogramNumericFunction::new()))),
        ),
        ("hll_sketch_agg", F::custom(hll_sketch_agg)),
        ("hll_union_agg", F::custom(hll_union_agg)),
        (
            "theta_intersection_agg",
            F::aggregate(|| Arc::new(AggregateUDF::from(ThetaIntersectionAggFunction::new()))),
        ),
        ("theta_sketch_agg", F::custom(theta_sketch_agg)),
        ("theta_union_agg", F::custom(theta_union_agg)),
        ("kurtosis", F::custom(kurtosis)),
        ("last", F::custom(last_value)),
        ("last_value", F::custom(last_value)),
        ("listagg", F::custom(listagg)),
        ("max", F::custom(|input| extrema(input, true))),
        ("max_by", F::custom(|input| extrema_by_key(input, true))),
        ("mean", F::aggregate(average::avg_udaf)),
        ("median", F::custom(median)),
        ("min", F::custom(|input| extrema(input, false))),
        ("min_by", F::custom(|input| extrema_by_key(input, false))),
        (
            "mode",
            F::aggregate(|| Arc::new(AggregateUDF::from(ModeFunction::new()))),
        ),
        ("percentile", F::custom(percentile_exact_agg)),
        ("percentile_approx", F::aggregate(approx_percentile_udaf)),
        ("percentile_cont", F::unknown("percentile_cont")),
        ("percentile_disc", F::unknown("percentile_disc")),
        ("product", F::custom(product)),
        (
            "regr_avgx",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::AvgX, "regr_avgx")))),
        ),
        (
            "regr_avgy",
            F::aggregate(|| {
                Arc::new(AggregateUDF::from(Regr::for_spark_window(
                    RegrType::AvgY,
                    "regr_avgy",
                )))
            }),
        ),
        (
            "regr_count",
            F::aggregate(|| Arc::new(AggregateUDF::from(Regr::new(RegrType::Count, "regr_count")))),
        ),
        (
            "regr_intercept",
            F::aggregate(|| {
                Arc::new(AggregateUDF::from(Regr::for_spark_window(
                    RegrType::Intercept,
                    "regr_intercept",
                )))
            }),
        ),
        (
            "regr_r2",
            F::aggregate(|| {
                Arc::new(AggregateUDF::from(Regr::for_spark_window(
                    RegrType::R2,
                    "regr_r2",
                )))
            }),
        ),
        (
            "regr_slope",
            F::aggregate(|| {
                Arc::new(AggregateUDF::from(Regr::for_spark_window(
                    RegrType::Slope,
                    "regr_slope",
                )))
            }),
        ),
        (
            "regr_sxx",
            F::aggregate(|| {
                Arc::new(AggregateUDF::from(Regr::for_spark_window(
                    RegrType::Sxx,
                    "regr_sxx",
                )))
            }),
        ),
        (
            "regr_sxy",
            F::aggregate(|| {
                Arc::new(AggregateUDF::from(Regr::for_spark_window(
                    RegrType::Sxy,
                    "regr_sxy",
                )))
            }),
        ),
        (
            "regr_syy",
            F::aggregate(|| {
                Arc::new(AggregateUDF::from(Regr::for_spark_window(
                    RegrType::Syy,
                    "regr_syy",
                )))
            }),
        ),
        ("skewness", F::custom(skewness)),
        ("some", F::aggregate(bool_and_or::bool_or_udaf)),
        ("std", F::aggregate(stddev::stddev_udaf)),
        ("stddev", F::aggregate(stddev::stddev_udaf)),
        ("stddev_pop", F::aggregate(stddev::stddev_pop_udaf)),
        ("stddev_samp", F::aggregate(stddev::stddev_udaf)),
        ("string_agg", F::custom(listagg)),
        ("sum", F::aggregate(sum::sum_udaf)),
        (
            "try_avg",
            F::aggregate(|| Arc::new(AggregateUDF::from(TryAvgFunction::new()))),
        ),
        (
            "try_sum",
            F::aggregate(|| Arc::new(AggregateUDF::from(SparkTrySum::new()))),
        ),
        ("var_pop", F::aggregate(variance::var_pop_udaf)),
        ("var_samp", F::aggregate(variance::var_samp_udaf)),
        ("variance", F::aggregate(variance::var_samp_udaf)),
    ]
}

pub(crate) fn get_built_in_window_function(name: &str) -> PlanResult<WinFunction> {
    let function = BUILT_IN_WINDOW_FUNCTIONS
        .get(name)
        .ok_or_else(|| PlanError::unsupported(format!("unknown window function: {name}")))?
        .clone();
    if !matches!(
        name,
        "lag"
            | "lead"
            | "first"
            | "first_value"
            | "last"
            | "last_value"
            | "nth_value"
            | "any_value"
    ) {
        return Ok(function);
    }
    Ok(Arc::new(move |input| {
        let schema = input.function_context.schema;
        let result = function(input)?;
        let _ = result.to_field(schema)?;
        // Folding can introduce inherited metadata after resolution.
        Ok(drop_inherited_column_metadata(result))
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::Schema;
    use datafusion::prelude::SessionContext;
    use datafusion_common::DFSchema;
    use datafusion_expr::{ExprSchemable, ScalarUDF, WindowFrame, col};
    use sail_function::scalar::spark_cast_string_to_float::SparkCastStringToFloat;

    use super::*;
    use crate::config::PlanConfig;
    use crate::function::common::FunctionContextInput;

    #[test]
    fn string_sum_window_reuses_mode_specific_coercion_and_window_spec() -> PlanResult<()> {
        let schema = Arc::new(DFSchema::try_from(Schema::new(vec![
            Field::new("group_name", DataType::Utf8, false),
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
        ]))?);
        let session_context = SessionContext::new();
        let argument_display_names = ["value".to_string()];

        for ansi_mode in [false, true] {
            let plan_config = Arc::new(PlanConfig {
                ansi_mode,
                ..PlanConfig::default()
            });
            let partition_by = vec![col("group_name")];
            let order_by = vec![col("id").sort(true, true)];
            let window_frame = WindowFrame::new(Some(true));
            let function = get_built_in_window_function("sum")?;
            let expression = function(WinFunctionInput {
                arguments: vec![col("value")],
                partition_by: partition_by.clone(),
                order_by: order_by.clone(),
                window_frame: window_frame.clone(),
                ignore_nulls: None,
                distinct: false,
                filter: None,
                function_context: FunctionContextInput {
                    argument_display_names: &argument_display_names,
                    plan_config: &plan_config,
                    session_context: &session_context,
                    schema: &schema,
                },
            })?;

            assert_eq!(expression.get_type(schema.as_ref())?, DataType::Float64);
            assert!(expression.nullable(schema.as_ref())?);
            let expr::Expr::WindowFunction(sum) = expression else {
                return Err(PlanError::internal("expected window SUM expression"));
            };
            let parser = SparkCastStringToFloat::try_new(DataType::Float64, !ansi_mode)?;
            let expected_argument = ScalarUDF::from(parser).call(vec![col("value")]);
            assert_eq!(sum.params.args, vec![expected_argument]);
            assert_eq!(sum.params.partition_by, partition_by);
            assert_eq!(sum.params.order_by, order_by);
            assert_eq!(sum.params.window_frame, window_frame);
            assert_eq!(sum.params.filter, None);
            assert!(!sum.params.distinct);
        }
        Ok(())
    }
}

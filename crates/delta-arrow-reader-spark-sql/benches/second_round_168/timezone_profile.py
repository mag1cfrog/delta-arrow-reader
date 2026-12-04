"""Add batch-level clocks to the macOS timezone benchmark release."""

import string_profile as clocks

build = clocks.build
recipe = clocks.INSTRUMENT
PHASES = (
    "Project", "EmptyBatch", "Cast", "ScalarExpr", "HigherOrder", "ArgumentFields", "LambdaParameters",
    "Lazy", "IdentityLambda", "Metadata", "ToNtz", "SessionZoneParse", "NtzRetag",
    "Select", "AllIndices", "FirstLambda", "SecondLambda", "ThirdLambda", "CopyIndices", "CaptureTake",
    "RetainAll", "RetainPartial", "CompactValues", "Scatter", "ScatterIndices", "ScatterTake",
    "Convert", "Kernel", "ZoneArrayCast", "ParseZone", "InputMicros", "OutputTimestamp", "Singleton",
    "FixedGuard", "FixedAdd", "Region", "RegionLookup", "RegionGuard", "RegionAdd", "OutputTag",
    "OutputGuard", "StrictCast", "CalendarFallback",
)


def overlay(workspace, targets):
    paths = clocks.base_overlay(workspace, targets)
    common = workspace / "vendor/dependencies/datafusion-common/src/lib.rs"
    clock = recipe["CLOCKS"].replace("dar_aggregate_probe", "second_round_probe")
    clock = clock.replace("PHASES", ", ".join(PHASES)).replace("PHASE_COUNT", str(len(PHASES)))
    body, tail = clock.rsplit("}", 1)
    paths[common] = common.read_text() + body + """
    pub struct Scope(Phase, usize, Instant);
    impl Drop for Scope {
        fn drop(&mut self) { record(self.0, self.2, self.1); }
    }
    pub fn scope(phase: Phase, rows: usize) -> Scope { Scope(phase, rows, Instant::now()) }
}""" + tail
    driver = workspace / "benches/functions.rs"
    src = recipe["driver"](paths[driver], False)
    for variable in ("physical", "baseline"):
        src = recipe["replace"](src, f"drain(context, {variable}).await?",
                                f'profile_drain(context, {variable}, "{variable}").await?', 2)
    paths[driver] = src + """
async fn profile_drain(context: &SessionContext, plan: Arc<dyn ExecutionPlan>, role: &str) -> Result<(u128, usize)> {
    use datafusion::common::second_round_probe as probe;
    probe::take();
    let result = drain(context, plan).await?;
    let phases = probe::take();
    eprintln!("timezone-{role} {}", serde_json::to_string(&phases[..])?);
    Ok(result)
}
"""
    deps = workspace / "vendor/dependencies"
    expr = deps / "datafusion-physical-expr/src"
    sail = workspace / "vendor/sail/crates"
    fun = sail / "sail-function/src"
    tz = fun / "scalar/datetime/convert_tz.rs"
    ntz = fun / "scalar/datetime/spark_timestamp_to_ntz.rs"
    util = fun / "functions_nested_utils.rs"
    projection = deps / "datafusion-physical-plan/src/projection.rs"
    higher = expr / "higher_order_function.rs"

    def get(path):
        if path not in paths:
            paths[path] = recipe["add_import"](path.read_text(), clocks.IMPORT)
        return paths[path]

    def replace(path, old, new, count=1):
        paths[path] = recipe["replace"](get(path), old, new, count)

    def timed(path, expression, phase, rows, count=1):
        replace(path, expression, f"probe::time(Phase::{phase}, {rows}, || {expression})", count)

    for path, anchor, method, name, rows in (
        (projection, "", "fn batch_project(", "Project", "batch.num_rows()"),
        (expr / "expressions/cast.rs", "impl PhysicalExpr for CastExpr", "fn evaluate(", "Cast", "batch.num_rows()"),
        (expr / "scalar_function.rs", "impl PhysicalExpr for ScalarFunctionExpr", "fn evaluate(", "ScalarExpr", "batch.num_rows()"),
        (higher, "impl PhysicalExpr for HigherOrderFunctionExpr", "fn evaluate(", "HigherOrder", "batch.num_rows()"),
        (sail / "sail-plan/src/function/common.rs", "impl ScalarUDFImpl for SparkResultMetadata", "fn invoke_with_args(", "Metadata", "args.number_rows"),
        (ntz, "impl ScalarUDFImpl", "fn invoke_with_args(", "ToNtz", "args.number_rows"),
        (tz, "impl HigherOrderUDFImpl for ConvertTzLazy", "fn invoke_with_args(", "Lazy", "args.number_rows"),
        (tz, "impl ScalarUDFImpl for ConvertTz", "fn invoke_with_args(", "Convert", "args.number_rows"),
        (tz, "", "fn convert_tz_inner(", "Kernel", "args[2].len()"),
        (tz, "", "fn convert_singleton_zones(", "Singleton", "timestamps.len()"),
        (tz, "", "fn convert_los_angeles_span(", "Region", "timestamps.len()"),
        (tz, "", "fn tag_in_range_utc_microseconds(", "OutputTag", "values.len()"),
        (tz, "", "fn strict_timestamp_cast(", "StrictCast", "array.len()"),
        (tz, "", "fn timestamp_to_microseconds(", "InputMicros", "array.len()"),
        (tz, "", "fn microseconds_to_timestamp(", "OutputTimestamp", "array.len()"),
        (util, "", "fn evaluate_lambdas_until_null(", "Select", "number_rows"),
        (util, "", "fn all_lambda_rows(", "AllIndices", "number_rows"),
        (util, "", "fn scatter_active_rows(", "Scatter", "number_rows"),
    ):
        paths[path] = clocks.scope(get(path), method, name, rows, anchor)
    replace(projection, "let _guard = probe::scope(Phase::Project, batch.num_rows());",
            "let _guard = probe::scope(Phase::Project, batch.num_rows());\n        "
            "probe::time(Phase::EmptyBatch, batch.num_rows(), || std::hint::black_box(batch.num_rows()));")
    start = "let mut arg_fields = Vec::with_capacity(self.args.len());"
    end = "let mut lambda_parameters = self.resolve_lambda_parameters(&fields)?.into_iter();"
    replace(higher, start, "let field_clock = std::time::Instant::now();\n        " + start)
    replace(higher, end, "probe::record(Phase::ArgumentFields, field_clock, batch.num_rows());\n        "
            "let mut lambda_parameters = probe::time(Phase::LambdaParameters, batch.num_rows(), "
            "|| self.resolve_lambda_parameters(&fields))?.into_iter();")
    timed(ntz, "Tz::from_str(&self.session_timezone)", "SessionZoneParse", "args.number_rows")
    timed(ntz, "array.clone().with_timezone_opt(None::<Arc<str>>)", "NtzRetag", "array.len()")
    timed(tz, "timestamp.evaluate(&[&dummy], |captures| Ok(captures.to_vec()))", "IdentityLambda", "args.number_rows")
    timed(tz, "ResolvedTimeZone::parse(tz_str_opt)", "ParseZone", "1")
    for i in (0, 1):
        timed(tz, f"cast::cast(&args[{i}], &DataType::Utf8)", "ZoneArrayCast", f"args[{i}].len()")
    timed(tz, "timestamps.unary(|micros| micros + offset)", "FixedAdd", "timestamps.len()")
    timed(tz, "timestamps.unary(|micros| micros.wrapping_add(delta))", "RegionAdd", "timestamps.len()")
    timed(tz, "los_angeles_utc_span(probe)", "RegionLookup", "1")
    timed(tz, "timestamps\n                .values()\n                .iter()\n                .all(|micros| (SAFE_MIN..=SAFE_MAX).contains(micros))",
          "FixedGuard", "timestamps.len()")
    timed(tz, "timestamps\n        .iter()\n        .flatten()\n        .all(|micros| input_span.contains(&micros))",
          "RegionGuard", "timestamps.len()")
    timed(tz, "values\n        .values()\n        .iter()\n        .all(|tick| CHRONO_MICROS.contains(tick))",
          "OutputGuard", "values.len()")
    replace(tz, "let convert = |value| convert_with_calendar(value, &from_zone, &to_zone);",
            "let convert = |value| probe::time(Phase::CalendarFallback, 1, || convert_with_calendar(value, &from_zone, &to_zone));")
    timed(util, "UInt64Array::from(rows.to_vec())", "CopyIndices", "rows.len()")
    timed(util, "take_arrays(arrays, &indices, None)", "CaptureTake", "rows.len()")
    replace(util, "    for lambda in lambdas {", "    for (index, lambda) in lambdas.iter().enumerate() {")
    replace(util, "let value = evaluate_lambda_rows(lambda, &active_rows)?;",
            "let phase = match index { 0 => Phase::FirstLambda, 1 => Phase::SecondLambda, _ => Phase::ThirdLambda };\n"
            "        let value = probe::time(phase, active_rows.len(), || evaluate_lambda_rows(lambda, &active_rows))?;")
    replace(util, "let nulls = value.logical_nulls();", "let nulls = value.logical_nulls();\n    "
            "let phase = if nulls.as_ref().is_some_and(|v| v.null_count()!=0) { Phase::RetainPartial } else { Phase::RetainAll };\n    "
            "let _retain = probe::scope(phase, value.len());")
    timed(util, "take_arrays(values, &indices, None)", "CompactValues", "active_rows.len()")
    start = "let mut indices = vec![None::<u64>; number_rows];"
    replace(util, start, "let index_clock = std::time::Instant::now();\n    " + start)
    start = "take_arrays(&[value], &UInt64Array::from(indices), None)?"
    replace(util, start, "probe::record(Phase::ScatterIndices,index_clock,number_rows);\n    "
            "probe::time(Phase::ScatterTake, number_rows, || take_arrays(&[value], &UInt64Array::from(indices), None))?")
    return paths

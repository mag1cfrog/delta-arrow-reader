"""Observe the UTF-8 conversion and its NULL storage check in a scratch release."""

import string_profile as clocks

build = clocks.build
recipe = clocks.INSTRUMENT
PHASES = (
    "Project", "ScalarExpr", "Decode", "Charset", "NullRanges", "InvertBitmap",
    "RunEndpoints", "SparkCast", "Fallback", "PhysicalCast", "NativeCast", "EmptyClock",
)


def overlay(workspace, targets):
    paths = clocks.base_overlay(workspace, targets)
    deps = workspace / "vendor/dependencies"
    common = deps / "datafusion-common/src/lib.rs"
    clock = recipe["CLOCKS"].replace("dar_aggregate_probe", "second_round_probe")
    clock = clock.replace("PHASES", ", ".join(PHASES)).replace("PHASE_COUNT", str(len(PHASES)))
    head, tail = clock.rsplit("}", 1)
    paths[common] = common.read_text() + head + """
    pub struct Scope(Phase, usize, Instant);
    impl Drop for Scope {
        fn drop(&mut self) { record(self.0, self.2, self.1); }
    }
    pub fn scope(phase: Phase, rows: usize) -> Scope { Scope(phase, rows, Instant::now()) }
}""" + tail

    driver = workspace / "benches/functions.rs"
    source = recipe["replace"](paths[driver], "drain(context, physical).await?", "profile_query(context, physical).await?", 2)
    paths[driver] = recipe["driver"](source, False) + """
async fn profile_query(context: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Result<(u128, usize)> {
    datafusion::common::second_round_probe::take();
    let result = drain(context, plan).await?;
    let phases = datafusion::common::second_round_probe::take();
    eprintln!("residual-phases {}", serde_json::to_string(&phases[..])?);
    Ok(result)
}
"""

    def scoped(path, entry, method, phase, rows):
        source = recipe["add_import"](path.read_text(), clocks.IMPORT)
        paths[path] = clocks.scope(source, method, phase, rows, entry)

    expr = deps / "datafusion-physical-expr/src"
    scoped(deps / "datafusion-physical-plan/src/projection.rs", "", "fn batch_project(", "Project", "batch.num_rows()")
    scoped(expr / "scalar_function.rs", "impl PhysicalExpr for ScalarFunctionExpr", "fn evaluate(", "ScalarExpr", "batch.num_rows()")
    cast = expr / "expressions/cast.rs"
    scoped(cast, "impl PhysicalExpr for CastExpr", "fn evaluate(", "PhysicalCast", "batch.num_rows()")
    call = "value.cast_to(self.cast_type(), Some(&self.cast_options))"
    paths[cast] = build.replace(paths[cast], call, f"probe::time(Phase::NativeCast, batch.num_rows(), || {call})")

    udf = workspace / "vendor/sail/crates/sail-function/src/scalar/string/spark_encode_decode.rs"
    scoped(udf, "impl ScalarUDFImpl for SparkDecode", "fn invoke_with_args(", "Decode", "args.number_rows")
    before, decode = paths[udf].split("impl ScalarUDFImpl for SparkDecode")
    charset = 'char_set.trim().eq_ignore_ascii_case("UTF-8")'
    decode = build.replace(decode, "if " + charset + " {", f"""probe::time(Phase::EmptyClock, binary_array.len(), || ());
                        if probe::time(Phase::Charset, binary_array.len(), || {charset}) {{""")
    cast_start = "let Ok(decoded) = cast_with_options("
    decode = build.replace(decode, cast_start, "let Ok(decoded) = probe::time(Phase::SparkCast, binary_array.len(), || cast_with_options(")
    decode = build.replace(decode, "                                )\n                            {\n                                return Ok(ColumnarValue::Array(decoded))",
                           "                                ))\n                            {\n                                return Ok(ColumnarValue::Array(decoded))")
    fallback = "                        let result = match binary_array.data_type() {"
    decode = build.replace(decode, fallback, "                        let _fallback = probe::scope(Phase::Fallback, binary_array.len());\n" + fallback)
    decode = clocks.scope(decode, "fn null_byte_ranges_are_empty", "NullRanges", "array.len()")
    old = """|| (!nulls.inner())
                .set_slices()
                .all(|(start, end)| offsets[start] == offsets[end])"""
    new = """|| {
                let inverted = probe::time(Phase::InvertBitmap, array.len(), || !nulls.inner());
                probe::time(Phase::RunEndpoints, array.len(), || {
                    inverted.set_slices().all(|(start, end)| offsets[start] == offsets[end])
                })
            }"""
    paths[udf] = before + "impl ScalarUDFImpl for SparkDecode" + build.replace(decode, old, new)
    return paths

"""Measure arithmetic expression and kernel costs in a scratch release."""

import string_profile as clocks

build = clocks.build
recipe = clocks.INSTRUMENT
PHASES = (
    "Project", "ScalarExpr", "PhysicalCast", "NativeCast", "PhysicalTryCast", "NativeTryCast",
    "Binary", "ArrowDivide", "ArrowRem", "ArrowSub", "PhysicalNeg", "ArrowNeg",
    "Metadata", "NullIf", "NullIfZero", "IsZero", "NullMask", "CheckedDivide", "ZeroCheck",
    "CheckedModulo", "FusedDecimal", "DecimalLoop", "Wide", "InputDecimalCast", "FinalDecimalCast",
    "RoundWrapper", "SparkRound", "NativeRound", "Hex", "HexLoop", "ToHex", "Upper",
    "Diagnostic", "HexRead", "HexFormat", "HexAppend", "HexAppendRead",
    "Negative", "MinScan", "WrappingNeg", "TrySum", "RangeScan", "BatchSum", "PartialUpdate",
    "SumFallback", "Merge", "NativeSum",
)


def overlay(workspace, targets):
    paths = clocks.base_overlay(workspace, targets)
    deps = workspace / "vendor/dependencies"
    sail = workspace / "vendor/sail/crates"
    scalar = sail / "sail-function/src/scalar"
    physical = deps / "datafusion-physical-plan/src"
    expr = deps / "datafusion-physical-expr/src"
    planner = sail / "sail-plan/src/function/scalar"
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

    def source_of(path):
        if path not in paths:
            paths[path] = recipe["add_import"](path.read_text(), clocks.IMPORT)
        return paths[path]

    def scope(path, method, phase, rows, after=""):
        text = source_of(path)
        pos = text.index(method, text.index(after))
        body = text.index("{", pos) + 1
        paths[path] = text[:body] + f"\n        let _probe = probe::scope(Phase::{phase}, {rows});" + text[body:]

    def replace(path, old, new):
        paths[path] = build.replace(source_of(path), old, new)

    def measure(path, expression, phase, rows):
        replace(path, expression, f"probe::time(Phase::{phase}, {rows}, || {expression})")

    scope(expr / "scalar_function.rs", "fn evaluate(", "ScalarExpr", "batch.num_rows()", "impl PhysicalExpr for ScalarFunctionExpr")
    scope(physical / "projection.rs", "fn batch_project(", "Project", "batch.num_rows()")
    for name, cls, phase, call in [
        ("cast", "CastExpr", "NativeCast", "value.cast_to(self.cast_type(), Some(&self.cast_options))"),
        ("try_cast", "TryCastExpr", "NativeTryCast", "value.cast_to(&self.cast_type, Some(&options))"),
    ]:
        path = expr / ("expressions/" + name + ".rs")
        scope(path, "fn evaluate(", "Physical" + cls.removesuffix("Expr"), "batch.num_rows()", "impl PhysicalExpr for " + cls)
        measure(path, call, phase, "batch.num_rows()")

    binary = expr / "expressions/binary.rs"
    scope(binary, "fn evaluate(", "Binary", "batch.num_rows()", "impl PhysicalExpr for BinaryExpr")
    for kernel, phase in (("div", "ArrowDivide"), ("rem", "ArrowRem"), ("sub", "ArrowSub"),
                          ("sub_wrapping", "ArrowSub")):
        measure(binary, f"apply(&lhs, &rhs, {kernel})", phase, "batch.num_rows()")
    negative = expr / "expressions/negative.rs"
    scope(negative, "fn evaluate(", "PhysicalNeg", "batch.num_rows()")
    measure(negative, "neg_wrapping(array.as_ref())", "ArrowNeg", "array.len()")

    math = planner / "math.rs"
    for cls, phase in (("FusedDecimalDivide", "FusedDecimal"), ("SparkCheckedDivide", "CheckedDivide"),
                       ("SparkCheckedModulo", "CheckedModulo")):
        scope(math, "fn invoke_with_args(", phase, "input.number_rows", "ScalarUDFImpl for " + cls)
    replace(math, "check_float_divisor::<Float64Type>(left, right)?;",
            "probe::time(Phase::ZeroCheck, input.number_rows, || check_float_divisor::<Float64Type>(left, right))?;")
    replace(math, "            div(left, right)\n", "            probe::time(Phase::ArrowDivide, input.number_rows, || div(left, right))\n")
    replace(math, "check.and_then(|()| rem(left, right))",
            "check.and_then(|()| probe::time(Phase::ArrowRem, input.number_rows, || rem(left, right)))")
    scope(math, "fn fused_decimal_wide_value(", "Wide", "1")
    replace(math, "        let mut result = Decimal128Builder::with_capacity(a.len());",
            "        let _loop = probe::scope(Phase::DecimalLoop, a.len());\n        let mut result = Decimal128Builder::with_capacity(a.len());")
    cast = scalar / "spark_decimal_cast.rs"
    replace(cast, "        self.convert(arg)\n", """        let phase = match arg.data_type() {
            DataType::Decimal128(_, _) => Phase::FinalDecimalCast,
            _ => Phase::InputDecimalCast,
        };
        probe::time(phase, args.number_rows, || self.convert(arg))
""")
    funcs = deps / "datafusion-functions/src"
    spark = deps / "datafusion-spark/src/function/math"
    for path, phase in ((funcs / "math/round.rs", "NativeRound"), (funcs / "string/upper.rs", "Upper"),
                        (funcs / "string/to_hex.rs", "ToHex"), (funcs / "core/nullif.rs", "NullIf"),
                        (spark / "round.rs", "SparkRound"), (scalar / "math/spark_decimal_round.rs", "RoundWrapper"),
                        (spark / "hex.rs", "Hex"), (scalar / "math/spark_negative.rs", "Negative")):
        scope(path, "fn invoke_with_args(", phase, "args.number_rows")
    scope(planner.parent / "common.rs", "fn invoke_with_args(", "Metadata", "args.number_rows",
          "impl ScalarUDFImpl for SparkResultMetadata")
    conditional = planner / "conditional.rs"
    scope(conditional, "fn invoke_with_args(", "NullIfZero", "input.number_rows", "impl ScalarUDFImpl for SparkNullIfZero")
    replace(conditional, "        let zero = self\n", "        let zero_scope = probe::scope(Phase::IsZero, input.number_rows);\n        let zero = self\n")
    replace(conditional, "        match (value, zero) {", "        drop(zero_scope);\n        match (value, zero) {")
    measure(conditional, "nullif(value.as_ref(), zero.as_boolean())", "NullMask", "value.len()")
    neg = scalar / "math/spark_negative.rs"
    measure(neg, "values.values().contains(&i64::MIN)", "MinScan", "values.len()")
    measure(neg, "values.unary::<_, Int64Type>(i64::wrapping_neg)", "WrappingNeg", "values.len()")
    agg = sail / "sail-function/src/aggregate/try_sum.rs"
    scope(agg, "fn update_batch(", "TrySum", "values.first().map_or(0, |a| a.len())")
    scope(agg, "fn merge_batch(", "Merge", "states.first().map_or(0, |a| a.len())")
    measure(agg, "input\n                    .values()\n                    .iter()\n                    .all(|&value| i32::try_from(value).is_ok())", "RangeScan", "input.len()")
    measure(agg, "sum(input)", "BatchSum", "input.len()")
    measure(agg, "self.checked_sum\n                        .update_batch(&[Arc::new(Int64Array::from_value(batch_sum, 1))])", "PartialUpdate", "input.len()")
    measure(agg, "self.checked_sum.update_batch(values)", "SumFallback", "values.first().map_or(0, |a| a.len())")
    scope(deps / "datafusion-functions-aggregate/src/sum.rs", "fn update_batch(", "NativeSum",
          "values.first().map_or(0, |a| a.len())", "Accumulator for SumAccumulator<T>")
    hex_file = spark / "hex.rs"
    scope(hex_file, "fn hex_encode_int64(", "HexLoop", "len")
    replace(hex_file, "                let array = as_int64_array(array)?;", """                let array = as_int64_array(array)?;
                {
                    use std::hint::black_box;
                    let _diagnostic = probe::scope(Phase::Diagnostic, array.len());
                    let values: Vec<_> = array.iter().step_by(127).flatten().collect();
                    let strings: Vec<_> = values.iter().map(|&v| {
                        let mut buf = [0; 16];
                        hex_int64(v, &mut buf).to_vec()
                    }).collect();
                    probe::time(Phase::HexRead, values.len(), || {
                        for &v in &values { black_box(v); }
                    });
                    probe::time(Phase::HexFormat, values.len(), || {
                        let mut buf = [0; 16];
                        for &v in &values { black_box(hex_int64(black_box(v), &mut buf)); }
                    });
                    probe::time(Phase::HexAppendRead, strings.len(), || {
                        for s in &strings { black_box(s.as_slice()); }
                    });
                    probe::time(Phase::HexAppend, strings.len(), || {
                        let mut out = StringBuilder::with_capacity(strings.len(), 16 * strings.len());
                        for s in &strings {
                            // hex_int64 produces only ASCII digits.
                            out.append_value(unsafe { from_utf8_unchecked(black_box(s.as_slice())) });
                        }
                        black_box(out.finish());
                    });
                }""")
    return paths

"""Add batch clocks to the scratch build for the group B rows owned by #1413."""

import argparse
import json
from pathlib import Path
from unittest.mock import patch

import string_profile as clocks

build = clocks.build
recipe = clocks.INSTRUMENT
PHASES = (
    "Project", "ScalarExpr", "PhysicalCast", "Decode", "NativeDecode", "SparkBase64",
    "Base64Loop", "Retry", "SampleDecode", "SampleAppend", "SampleClock",
    "ToBinary", "TryToBinary", "Unhex", "HexLoop", "Split", "SplitLoop", "NativeSplit",
    "NativeSplitLoop", "AsciiPrefix", "AsciiCheck", "SparkMatch", "NativeLike", "NativeMatch",
    "Positive", "GtZero", "NullCount", "NullUnion", "Log", "UnaryMath", "PartialGroups", "FinalGroups",
    "GroupKeys", "AggregateArguments", "Intern", "CountUpdate", "CountMerge", "CountState",
    "CountEvaluate", "EmitGroups", "FilterLocal", "Predicate", "FilterBatch",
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

    base64 = scalar / "string/spark_base64.rs"
    binary = scalar / "string/spark_to_binary.rs"
    hex_file = scalar / "math/spark_unhex.rs"
    split = scalar / "string/spark_split.rs"
    decode = deps / "datafusion-functions/src/encoding/inner.rs"
    native_split = deps / "datafusion-functions-nested/src/string.rs"
    ilike = planner / "predicate.rs"
    like = expr / "expressions/like.rs"
    math = planner / "math.rs"
    count = deps / "datafusion-functions-aggregate/src/count.rs"
    grouped = physical / "aggregates/row_hash.rs"
    filtering = physical / "filter.rs"
    for path, cls, phase in (
        (base64, "SparkUnbase64", "SparkBase64"), (decode, "DecodeFunc", "Decode"),
        (binary, "SparkToBinary", "ToBinary"), (binary, "SparkTryToBinary", "TryToBinary"),
        (hex_file, "SparkUnHex", "Unhex"), (split, "SparkSplit", "Split"),
        (native_split, "StringToArray", "NativeSplit"), (ilike, "ILikeAsciiPrefix", "AsciiPrefix"),
        (math, "PositiveDoubleOrNull", "Positive"), (deps / "datafusion-functions/src/math/log.rs", "LogFunc", "Log"),
    ):
        scope(path, "fn invoke_with_args(", phase, "args.number_rows", "impl ScalarUDFImpl for " + cls)
    scope(base64, "fn decode_spark_base64_array<", "Base64Loop", "len")
    scope(base64, "fn decode_filtered_base64(", "Retry", "1")
    # One non-null row in each full group of 128. Record a matched empty clock.
    replace(base64, "            match SPARK_BASE64_DECODE.decode_vec(bytes, &mut decoded) {", """
            if i % 128 == 1 {
                probe::time(Phase::SampleClock, 1, || std::hint::black_box(()));
                let result = probe::time(Phase::SampleDecode, 1, ||
                    SPARK_BASE64_DECODE.decode_vec(bytes, &mut decoded));
                match result {
                    Ok(()) => probe::time(Phase::SampleAppend, 1, || builder.append_value(&decoded)),
                    Err(error) => builder.append_value(decode_filtered_base64(bytes, error)?),
                }
                continue;
            }
            match SPARK_BASE64_DECODE.decode_vec(bytes, &mut decoded) {""")
    scope(hex_file, "fn unhex_strings<", "HexLoop", "strings.size_hint().0")
    scope(decode, "fn delegated_decode<", "NativeDecode", "input.len()")
    scope(native_split, "fn string_to_array_scalar_args<", "NativeSplitLoop", "string_array.len()")
    replace(split, "            let mut builder = ListBuilder::new(StringBuilder::new());",
            "            let _loop = probe::scope(Phase::SplitLoop, args[0].len());\n            let mut builder = ListBuilder::new(StringBuilder::new());")
    replace(ilike, "let ascii = match &value {", "let ascii = probe::time(Phase::AsciiCheck, args.number_rows, || match &value {")
    replace(ilike, "        };\n        if ascii {", "        });\n        if ascii {")
    measure(ilike, "apply_cmp(Operator::ILikeMatch, &value, &pattern)", "SparkMatch", "args.number_rows")
    measure(like, "apply_cmp(Operator::ILikeMatch, &lhs, &rhs)", "NativeMatch", "batch.num_rows()")
    scope(like, "fn evaluate(", "NativeLike", "batch.num_rows()", "impl PhysicalExpr for LikeExpr")
    measure(math, "apply_cmp(Operator::Gt, &value, &zero)", "GtZero", "args.number_rows")
    measure(math, "NullBuffer::new(positive.as_boolean().values().clone())", "NullCount", "positive.len()")
    measure(math, "NullBuffer::union(value.nulls(), Some(&positive))", "NullUnion", "value.len()")
    macros = deps / "datafusion-functions/src/macros.rs"
    before = "let args = ColumnarValue::values_to_arrays(&args.args)?;\n                    let arr: ArrayRef = match"
    paths[macros] = build.replace(macros.read_text(), before,
        "let _math = datafusion_common::second_round_probe::scope("
        "datafusion_common::second_round_probe::Phase::UnaryMath, args.number_rows);\n                    " + before)
    scope(expr / "expressions/cast.rs", "fn evaluate(", "PhysicalCast", "batch.num_rows()", "impl PhysicalExpr for CastExpr")
    scope(expr / "scalar_function.rs", "fn evaluate(", "ScalarExpr", "batch.num_rows()", "impl PhysicalExpr for ScalarFunctionExpr")
    scope(physical / "projection.rs", "fn batch_project(", "Project", "batch.num_rows()")
    replace(grouped, "        // Evaluate the grouping expressions", """        let _group = probe::scope(
            if self.mode.input_mode() == AggregateInputMode::Raw { Phase::PartialGroups } else { Phase::FinalGroups },
            batch.num_rows());
        // Evaluate the grouping expressions""")
    head, rest = paths[grouped].split("fn group_aggregate_batch(", 1)
    impl, tail = rest.split("\n    fn ", 1)
    for name, phase in (("evaluate_group_by(&self.group_by, batch)", "GroupKeys"),
                        ("evaluate_many(&self.aggregate_arguments, batch)", "AggregateArguments")):
        impl = build.replace(impl, name, f"probe::time(Phase::{phase}, batch.num_rows(), || {name})")
    paths[grouped] = head + "fn group_aggregate_batch(" + impl + "\n    fn " + tail
    replace(grouped, "self.group_values\n                .intern(group_values, &mut self.current_group_indices)?;",
            "probe::time(Phase::Intern, batch.num_rows(), || self.group_values.intern(group_values, &mut self.current_group_indices))?;")
    scope(grouped, "fn emit(&mut self, emit_to: EmitTo, spilling: bool)", "EmitGroups", "self.group_values.len()")
    for method, phase, rows in (
        ("update_batch", "CountUpdate", "group_indices.len()"), ("merge_batch", "CountMerge", "group_indices.len()"),
        ("state", "CountState", "self.counts.len()"), ("evaluate", "CountEvaluate", "self.counts.len()"),
    ):
        scope(count, f"fn {method}(", phase, rows, "impl GroupsAccumulator for CountGroupsAccumulator")
    replace(filtering, "let status = self.predicate.as_ref()\n                        .evaluate(&batch)",
            "let _local = probe::scope(Phase::FilterLocal, batch.num_rows());\n                    let status = probe::time(Phase::Predicate, batch.num_rows(), || self.predicate.as_ref().evaluate(&batch))")
    measure(filtering, "filter_record_batch(&batch, filter_array)", "FilterBatch", "batch.num_rows()")
    return paths


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source")
    for name in ("worktree", "target", "output"):
        cli.add_argument(name, type=lambda path: Path(path).resolve())
    args = cli.parse_args()
    with patch.object(build, "overlay", overlay):
        build.build(args.source, args.worktree, args.target, args.output, ("functions",))
    path = args.output / "receipt.json"
    receipt = json.loads(path.read_bytes())
    receipt["profile_sha256"] = build.digest(Path(__file__))
    path.write_text(json.dumps(receipt, indent=2) + "\n")

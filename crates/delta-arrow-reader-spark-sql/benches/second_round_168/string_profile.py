"""Build the two string attribution drivers with collectors around batch operations."""
import argparse
from pathlib import Path
import runpy
import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
BENCHES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHES / "macos_baseline"))
import build

PHASES = ("SparkConcat", "ConcatMask", "ConcatCapacity", "ConcatRestore", "NativeConcat",
          "SparkCase", "NativeUpper", "SparkSubstring", "SparkSubstringAdapter",
          "SparkSubstringKernel", "SparkAscii", "NativeSubstring", "PhysicalCast")
base_overlay = build.overlay
IMPORT = "use datafusion_common::second_round_probe::{self as probe, Phase};\n"
INSTRUMENT = runpy.run_path(str(BENCHES / "window_aggregates_1408/instrument.py"))


def scope(source, method, phase, rows, start=""):
    pos = source.index(method, source.index(start))
    body = source.index(" {\n", pos) + 3
    return source[:body] + f"        let _guard = probe::scope(Phase::{phase}, {rows});\n" + source[body:]


def overlay(workspace, targets):
    paths = base_overlay(workspace, targets)
    common = workspace / "vendor/dependencies/datafusion-common/src/lib.rs"
    clocks = INSTRUMENT["CLOCKS"].replace("dar_aggregate_probe", "second_round_probe")
    clocks = clocks.replace("PHASES", ", ".join(PHASES)).replace("PHASE_COUNT", str(len(PHASES)))
    head, close = clocks.rsplit("}", 1)
    paths[common] = common.read_text() + head + """
    pub struct Scope(Phase, usize, Instant);
    impl Drop for Scope {
        fn drop(&mut self) { record(self.0, self.2, self.1); }
    }
    pub fn scope(phase: Phase, rows: usize) -> Scope { Scope(phase, rows, Instant::now()) }
}""" + close

    fn = workspace / "benches/functions.rs"
    src = INSTRUMENT["replace"](paths[fn], "drain(context, physical).await?",
                                 "profile_query(context, physical).await?", 2)
    paths[fn] = src + """
async fn profile_query(context: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Result<(u128, usize)> {
    datafusion::common::second_round_probe::take();
    let result = drain(context, plan).await?;
    let phases = datafusion::common::second_round_probe::take();
    eprintln!("string-phases {}", serde_json::to_string(&phases)?);
    Ok(result)
}
"""
    paths[fn] = INSTRUMENT["driver"](paths[fn], False)
    ex = workspace / "benches/execution.rs"
    src = build.replace(paths[ex], "    let query_started = Instant::now();",
                        "    datafusion::common::second_round_probe::take();\n"
                        "    let query_started = Instant::now();")
    paths[ex] = build.replace(src, '"planning_ns":planning_ns,',
                              '"string_phases":datafusion::common::second_round_probe::take(),'
                              '"planning_ns":planning_ns,')

    vendor = workspace / "vendor"
    nested = vendor / "sail/crates/sail-function/src/scalar"
    deps = vendor / "dependencies"
    entries = [
        (workspace / "spark-expressions/src/concat.rs", "ScalarUDFImpl for Concat<S>", "SparkConcat"),
        (nested / "string/spark_substring.rs", "impl ScalarUDFImpl for SparkSubstring", "SparkSubstring"),
        (vendor / "sail/crates/sail-plan/src/function/scalar/string.rs",
         "impl ScalarUDFImpl for NullPropagatingStringFunction", "SparkCase"),
        (deps / "datafusion-functions/src/string/upper.rs", "impl ScalarUDFImpl for UpperFunc", "NativeUpper"),
        (deps / "datafusion-functions/src/string/concat.rs", "impl ScalarUDFImpl for ConcatFunc", "NativeConcat"),
        (deps / "datafusion-functions/src/unicode/substr.rs", "impl ScalarUDFImpl for SubstrFunc", "NativeSubstring"),
        (deps / "datafusion-spark/src/function/string/substring.rs", "impl ScalarUDFImpl for SparkSubstring",
         "SparkSubstringAdapter"),
    ]
    for path, start, phase in entries:
        source = INSTRUMENT["add_import"](path.read_text(), IMPORT)
        paths[path] = scope(source, "fn invoke_with_args(", phase, "args.number_rows", start)
    concat = entries[0][0]
    source = build.replace(paths[concat], "        let mut null_mask = None;",
                           "        let mask_clock = std::time::Instant::now();\n        let mut null_mask = None;")
    source = build.replace(source, "        let return_field = args.return_field.clone();",
                           "        probe::record(Phase::ConcatMask, mask_clock, args.number_rows);\n"
                           "        let return_field = args.return_field.clone();")
    source = build.replace(source, "if can_concat_views_with_utf8_limits(&args.args) {",
                           "if probe::time(Phase::ConcatCapacity, args.number_rows, || "
                           "can_concat_views_with_utf8_limits(&args.args)) {")
    paths[concat] = build.replace(source, "        let concatenated_array = match concatenated {",
                                  "        let _restore = probe::scope(Phase::ConcatRestore, args.number_rows);\n"
                                  "        let concatenated_array = match concatenated {")
    spark = entries[-1][0]
    source = scope(paths[spark], "fn spark_substring(args:", "SparkSubstringKernel", "args[0].len()")
    paths[spark] = INSTRUMENT["replace"](
        source, "let is_ascii = enable_ascii_fast_path(&array, start_array, length_array);",
        "let is_ascii = probe::time(Phase::SparkAscii, array.len(), || "
        "enable_ascii_fast_path(&array, start_array, length_array));", 3)
    cast = deps / "datafusion-physical-expr/src/expressions/cast.rs"
    paths[cast] = scope(INSTRUMENT["add_import"](cast.read_text(), IMPORT),
                        "fn evaluate(", "PhysicalCast", "batch.num_rows()", "impl PhysicalExpr for CastExpr")
    return paths


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("source", "worktree", "target", "output"):
        parser.add_argument(name, type=str if name == "source" else Path)
    args = parser.parse_args()
    with patch.object(build, "overlay", overlay):
        build.build(args.source, args.worktree, args.target, args.output, ("functions", "execution"))

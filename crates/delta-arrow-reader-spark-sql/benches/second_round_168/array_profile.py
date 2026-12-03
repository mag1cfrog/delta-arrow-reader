"""Build the SEQUENCE and FLATTEN attribution overlay on the ordinary macOS driver."""

import argparse
from pathlib import Path
from unittest.mock import patch

import string_profile as clocks

build = clocks.build
recipe = clocks.INSTRUMENT
PHASES = (
    "HigherOrder", "ArgumentFields", "LambdaParameters", "ArgumentSetup",
    "LazySequence", "EndpointEvaluation", "SelectedEndpoints", "SelectedLambda",
    "RetainWithNulls", "RetainWithoutNulls", "ScalarSequence", "DefaultInt",
    "Lengths", "EmitValues", "Scatter", "ScatterIndices", "ScatterTake",
    "NativeRange", "NativeRangeInt", "Cast", "FlattenGuard", "InnerValidity",
    "FlattenResult", "NativeFlatten", "FlattenOffsets",
)


def span(text, start, end, name, rows):
    text = build.replace(text, start, f"let clock_{name.lower()} = std::time::Instant::now();\n        " + start)
    return build.replace(text, end, f"probe::record(Phase::{name}, clock_{name.lower()}, {rows});\n        " + end)


def overlay(workspace, targets):
    paths = clocks.base_overlay(workspace, targets)
    common = workspace / "vendor/dependencies/datafusion-common/src/lib.rs"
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
    src = recipe["replace"](paths[driver], "drain(context, physical).await?", "profile_query(context, physical).await?", 2)
    paths[driver] = recipe["driver"](src, False) + """
async fn profile_query(context: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Result<(u128, usize)> {
    datafusion::common::second_round_probe::take();
    let result = drain(context, plan).await?;
    let phases = datafusion::common::second_round_probe::take();
    eprintln!("array-phases {}", serde_json::to_string(&phases)?);
    Ok(result)
}
"""
    deps = workspace / "vendor/dependencies"
    sail = workspace / "vendor/sail/crates"
    physical = deps / "datafusion-physical-expr/src"
    nested = deps / "datafusion-functions-nested/src"
    function = sail / "sail-function/src"
    planner = sail / "sail-plan/src/function/scalar"
    util = function / "functions_nested_utils.rs"
    sequence = function / "scalar/array/spark_sequence.rs"
    higher = physical / "higher_order_function.rs"
    methods = [
        (higher, "impl PhysicalExpr for HigherOrderFunctionExpr", "fn evaluate(", "HigherOrder", "batch.num_rows()"),
        (sequence, "impl HigherOrderUDFImpl for SparkSequenceLazy", "fn invoke_with_args(", "LazySequence", "args.number_rows"),
        (sequence, "impl ScalarUDFImpl for SparkSequence", "fn invoke_with_args(", "ScalarSequence", "args.number_rows"),
        (sequence, "", "fn gen_default_i32_sequence(", "DefaultInt", "args[0].len()"),
        (util, "", "fn evaluate_int_sequence_lambdas(", "EndpointEvaluation", "number_rows"),
        (util, "", "fn evaluate_selected_lambdas(", "SelectedEndpoints", "active_rows.len()"),
        (util, "", "fn evaluate_lambda_rows(", "SelectedLambda", "rows.len()"),
        (util, "", "fn scatter_active_rows(", "Scatter", "number_rows"),
        (nested / "range.rs", "", "fn invoke_with_args(", "NativeRange", "args.number_rows"),
        (nested / "range.rs", "", "fn gen_range_inner(", "NativeRangeInt", "args[0].len()"),
        (physical / "expressions/cast.rs", "impl PhysicalExpr for CastExpr", "fn evaluate(", "Cast", "batch.num_rows()"),
        (planner / "array/flatten_nullable_inner_lists.rs", "", "fn invoke_with_args(", "FlattenGuard", "args.number_rows"),
        (planner / "array/flatten_nullable_inner_lists.rs", "", "fn inner_lists_are_valid<", "InnerValidity", "array.len()"),
        (planner / "array.rs", "impl ScalarUDFImpl for FlattenResult", "fn invoke_with_args(", "FlattenResult", "args.number_rows"),
        (nested / "flatten.rs", "", "fn invoke_with_args(", "NativeFlatten", "args.number_rows"),
        (nested / "flatten.rs", "", "fn get_offsets_for_flatten<", "FlattenOffsets", "outer_offsets.len() - 1"),
    ]
    for path, after, method, phase, rows in methods:
        text = paths.get(path)
        if text is None:
            text = recipe["add_import"](path.read_text(), clocks.IMPORT)
        paths[path] = clocks.scope(text, method, phase, rows, after)
    before, evaluator = paths[higher].split("impl PhysicalExpr for HigherOrderFunctionExpr", 1)
    evaluator = span(evaluator, "let mut arg_fields = Vec::with_capacity(self.args.len());",
                     "let mut lambda_parameters = self.resolve_lambda_parameters(&fields)?.into_iter();",
                     "ArgumentFields", "batch.num_rows()")
    evaluator = span(evaluator, "let mut lambda_parameters = self.resolve_lambda_parameters(&fields)?.into_iter();",
                     "let args = self\n            .args", "LambdaParameters", "batch.num_rows()")
    evaluator = span(evaluator, "let args = self\n            .args", "let input_empty = args.is_empty();",
                     "ArgumentSetup", "batch.num_rows()")
    paths[higher] = before + "impl PhysicalExpr for HigherOrderFunctionExpr" + evaluator
    before, rest = paths[sequence].split("fn gen_default_i32_sequence(", 1)
    int_kernel, after = rest.split("macro_rules! impl_sequence_for_type", 1)
    int_kernel = span(int_kernel, "let bounds = starts.values().iter().zip(stops.values().iter());",
                      "let mut values = Vec::new();", "Lengths", "starts.len()")
    int_kernel = span(int_kernel, "let mut values = Vec::new();", "list_array(\n", "EmitValues", "starts.len()")
    paths[sequence] = before + "fn gen_default_i32_sequence(" + int_kernel + "macro_rules! impl_sequence_for_type" + after
    text = build.replace(paths[util], "let nulls = value.logical_nulls();",
                         "let nulls = value.logical_nulls();\n    let _retain = probe::scope("
                         "if nulls.as_ref().is_some_and(|n| n.null_count() != 0) { Phase::RetainWithNulls } "
                         "else { Phase::RetainWithoutNulls }, value.len());")
    text = span(text, "let mut indices = vec![None::<u64>; number_rows];",
                "take_arrays(&[value], &UInt64Array::from(indices), None)?", "ScatterIndices", "number_rows")
    paths[util] = build.replace(text, "take_arrays(&[value], &UInt64Array::from(indices), None)?",
                                "let _take = probe::scope(Phase::ScatterTake, number_rows);\n    "
                                "take_arrays(&[value], &UInt64Array::from(indices), None)?")
    return paths


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source")
    for name in ("worktree", "target", "output"):
        cli.add_argument(name, type=lambda path: Path(path).resolve())
    args = cli.parse_args()
    with patch.object(build, "overlay", overlay):
        build.build(args.source, args.worktree, args.target, args.output, ("functions",))
    import json
    path = args.output / "receipt.json"
    receipt = json.loads(path.read_bytes())
    receipt["array_profile_sha256"] = build.digest(Path(__file__))
    path.write_text(json.dumps(receipt, indent=2) + "\n")

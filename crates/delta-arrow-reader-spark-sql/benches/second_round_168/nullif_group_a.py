"""Observe NULLIF operand, comparison and projection costs on the frozen inputs."""

import argparse
from pathlib import Path
import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
import nullif_group_b as base

EXTRA = ("normalize_left", "normalize_right", "temporal_setup", "comparison_setup",
         "computed_right_check", "scalar_to_array", "output_projection")
NAMES = " NormalizeLeft NormalizeRight TemporalSetup ComparisonSetup ComputedRightCheck ScalarToArray OutputProjection"


def observe(paths, workspace):
    deps = workspace / "vendor/dependencies"
    # Keep a single counter bank for both the native UDF and the Spark adapter.
    aggregate = deps / "datafusion-physical-expr/src/aggregate.rs"
    original = aggregate.read_text()
    assert paths[aggregate].startswith(original)
    shared = deps / "datafusion-expr/src/lib.rs"
    paths[shared] = shared.read_text() + paths[aggregate][len(original):]
    paths[aggregate] = original + "\npub use datafusion_expr::dar_aggregate_probe;\n"
    replace = base.build.replace
    spark = workspace / "vendor/sail/crates/sail-plan/src/function/scalar/conditional/nullif.rs"
    text = paths[spark]
    anchor = "        let exact_timestamp_cast = nanosecond_comparison_cast("
    text = replace(text, anchor, "        let temporal = std::time::Instant::now();\n" + anchor)
    anchor = "        let comparison_type = if let Some(conversion) = &exact_timestamp_cast {"
    text = replace(text, anchor, "        probe::record(Phase::TemporalSetup, temporal, input.number_rows);\n"
                   "        let comparison = std::time::Instant::now();\n" + anchor)
    anchor = "        if !same_type {"
    text = replace(text, anchor, "        probe::record(Phase::ComparisonSetup, comparison, input.number_rows);\n" + anchor)
    anchor = "for (value, field) in input.args.iter_mut().zip(&input.arg_fields) {"
    text = replace(text, anchor, "for (index, (value, field)) in input.args.iter_mut().zip(&input.arg_fields).enumerate() {\n"
                   "                let operand = std::time::Instant::now();")
    end_call = text.index("})?;", text.index("*value = comparison_float.invoke_with_args(")) + len("})?;")
    text = text[:end_call] + "\n                probe::record(if index == 0 { Phase::NormalizeLeft } else { Phase::NormalizeRight }, operand, input.number_rows);" + text[end_call:]
    paths[spark] = text

    physical = deps / "datafusion-physical-expr/src/scalar_function.rs"
    call = "&& is_float64_column_plus_literal(right.as_ref(), batch)"
    paths[physical] = replace(paths[physical], call,
                              "&& probe::time(Phase::ComputedRightCheck, batch.num_rows(), || "
                              "is_float64_column_plus_literal(right.as_ref(), batch))")

    native = deps / "datafusion-functions/src/core/nullif.rs"
    text = native.read_text()
    anchor = "fn nullif_func(args: &[ColumnarValue]) -> Result<ColumnarValue> {"
    text = replace(text, anchor, anchor + "\n    use datafusion_expr::dar_aggregate_probe::{self as probe, Phase};")
    for operands, rows in (("lhs, &rhs", "lhs.len()"), ("lhs, rhs", "lhs.len()"), ("&lhs_s, rhs", "rhs.len()")):
        call = f"compare_with_eq({operands}, is_nested)"
        text = replace(text, f"let eq_array = {call}?;", f"let eq_array = probe::time(Phase::Equality, {rows}, || {call})?;")
    call = "let array = nullif(lhs, &eq_array)?;"
    assert text.count(call) == 2
    text = text.replace(call, "let array = probe::time(Phase::Validity, lhs.len(), || nullif(lhs, &eq_array))?;")
    text = replace(text, "let lhs_a = lhs.to_array_of_size(rhs.len())?;",
                   "let lhs_a = probe::time(Phase::ScalarToArray, rhs.len(), || lhs.to_array_of_size(rhs.len()))?;")
    start = text.index("            let array = nullif(\n")
    end = text.index("            )?;", start) + len("            )?;")
    original = text[start:end]
    text = replace(text, original, original.replace("= nullif(", "= probe::time(Phase::Validity, rhs.len(), || nullif(").replace(")?;", "))?;"))
    paths[native] = text

    projection = deps / "datafusion-physical-plan/src/projection.rs"
    call = "        self.projector.project_batch(batch)\n"
    paths[projection] = replace(projection.read_text(), call, """        use datafusion_expr::dar_aggregate_probe::{self as probe, Phase};
        if let [column] = self.projector.projection().as_ref()
            && batch.num_columns() == 1
            && column.expr.downcast_ref::<Column>().is_some_and(|c| c.index() == 0)
        {
            return probe::time(Phase::OutputProjection, batch.num_rows(), || self.projector.project_batch(batch));
        }
""" + call)
    return paths


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for action, paths in (("build-observed", ("worktree", "target")), ("preflight", ("ordinary", "observed", "reference")),
                          ("measure", ("ordinary", "observed", "proof"))):
        sub = actions.add_parser(action)
        for name in ("protocol", *paths, "output"):
            sub.add_argument(name, type=lambda s: Path(s).resolve())
    args = parser.parse_args()
    cfg = base.cells.read(args.protocol)
    assert cfg["blocks"] == cfg["samples"] == 9
    this_digest = base.build.digest(Path(__file__))
    assert cfg["group_a_observer_sha256"] == this_digest
    original = base.previous.overlay

    def overlay(workspace, targets):
        return observe(original(workspace, targets), workspace)

    with patch.object(base, "PHASES", base.PHASES + EXTRA), patch.object(base, "PHASE_NAMES", base.PHASE_NAMES + NAMES):
        if args.action == "build-observed":
            with patch.object(base.previous, "overlay", overlay):
                base.observed_build(args, cfg)
            receipt = args.output / "receipt.json"
            data = base.cells.read(receipt)
            data["group_a_observer_sha256"] = this_digest
            base.cells.write(receipt, data)
        else:
            releases = base.releases(args, cfg)
            assert releases["observed"]["group_a_observer_sha256"] == this_digest
            if args.action == "preflight":
                base.preflight(args, cfg, releases)
            else:
                base.measure(args, cfg, releases)


if __name__ == "__main__":
    main()

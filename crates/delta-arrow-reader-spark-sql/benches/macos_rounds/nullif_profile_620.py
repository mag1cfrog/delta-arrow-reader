"""Measure phases in the actual native and Spark NULLIF paths on macOS."""

import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path
import runpy
from statistics import median
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import percentile_profile_1516 as profile
from generator_profile_1411 import wrap_method
from literal_utc_profile_1409 import add_import

frozen = profile.frozen
build = frozen.mac_build
cells = frozen.cells
BENCHES = frozen.BENCHES
REPORTS = BENCHES / "reports"
BASELINE = REPORTS / "macos-baseline-1560.csv"
ELIGIBILITY = REPORTS / "macos-baseline-1560-nullif-eligibility.json"
INSTRUMENT = BENCHES / "window_aggregates_1408/instrument.py"
TARGETS = ("nullif_620", "functions")
PHASES = ("dispatch", "kernel", "spark_kernel", "normalization", "equality", "validity",
          "filter_batch", "filter_left", "scatter", "arg_fields")
PHASE_NAMES = "Dispatch Kernel SparkKernel Normalization Equality Validity FilterBatch FilterLeft Scatter ArgFields"
CLOCK_IMPORT = "use datafusion::physical_expr::aggregate::dar_aggregate_probe;\n"
EXPR_IMPORT = "use crate::aggregate::dar_aggregate_probe::{self as probe, Phase};\n"
NORMALIZE_START = "            let comparison_float = SparkComparisonFloat { widen: false };"
NORMALIZE_END = "        // Only copy validity: normalization must not change an unequal value's bits."


def overlay(workspace, targets):
    paths = build.overlay(workspace, targets)
    clock = runpy.run_path(str(INSTRUMENT))["CLOCKS"]
    expr = workspace / "vendor/dependencies/datafusion-physical-expr/src"
    clock = clock.replace("PHASES", ", ".join(PHASE_NAMES.split())).replace("PHASE_COUNT", str(len(PHASES)))
    paths[expr / "aggregate.rs"] = (expr / "aggregate.rs").read_text() + clock

    dispatch = expr / "scalar_function.rs"
    text = add_import(dispatch.read_text(), EXPR_IMPORT)
    replace = build.replace
    text = replace(text, "        let arg_fields = self\n", """        let started = (self.name == "nullif").then(std::time::Instant::now);
        let arg_fields = self
""")
    text = replace(text, "        let input_empty = args.is_empty();",
                   """        if let Some(started) = started {
            probe::record(Phase::ArgFields, started, batch.num_rows());
        }
        let input_empty = args.is_empty();""")
    text = replace(text, "        let mut output = if retain_row_errors {",
                   """        let started = (self.name == "nullif").then(std::time::Instant::now);
        let mut output = if retain_row_errors {""")
    text = replace(text, "        let rows = output\n", """        if let Some(started) = started {
            probe::record(Phase::Kernel, started, batch.num_rows());
        }
        let rows = output
""")
    for before, after in (
        ("let selected = filter_record_batch(batch, &mask)?;",
         "let selected = probe::time(Phase::FilterBatch, batch.num_rows(), || filter_record_batch(batch, &mask))?;"),
        ("filter(array.as_ref(), &mask)?",
         "probe::time(Phase::FilterLeft, batch.num_rows(), || filter(array.as_ref(), &mask))?"),
        ("return Ok(ColumnarValue::Array(scatter(\n                            &mask,\n                            result.as_ref(),\n                        )?));",
         "return Ok(ColumnarValue::Array(probe::time(Phase::Scatter, batch.num_rows(), || scatter(&mask, result.as_ref()))?));"),
        ("            self.evaluate_legacy(batch)\n",
         """            if self.name == "nullif" {
                probe::time(Phase::Dispatch, batch.num_rows(), || self.evaluate_legacy(batch))
            } else {
                self.evaluate_legacy(batch)
            }
"""),
    ):
        text = replace(text, before, after)
    paths[dispatch] = text

    spark = workspace / "vendor/sail/crates/sail-plan/src/function/scalar/conditional/nullif.rs"
    text = add_import(spark.read_text(), profile.IMPORT)
    text = replace(text, NORMALIZE_START, "            let started = std::time::Instant::now();\n" + NORMALIZE_START)
    text = replace(text, "        }\n" + NORMALIZE_END,
                   "            probe::record(Phase::Normalization, started, input.number_rows);\n        }\n" + NORMALIZE_END)
    text = replace(text, "match apply_cmp(Operator::Eq, &input.args[0], &input.args[1])? {",
                   """match probe::time(Phase::Equality, input.number_rows, || {
            apply_cmp(Operator::Eq, &input.args[0], &input.args[1])
        })? {""")
    text = replace(text, """            ColumnarValue::Array(equal) => Ok(ColumnarValue::Array(nullif(
                left.into_array(equal.len())?.as_ref(),
                equal.as_boolean(),
            )?)),""",
                   """            ColumnarValue::Array(equal) => probe::time(Phase::Validity, input.number_rows, || {
                Ok(ColumnarValue::Array(nullif(
                    left.into_array(equal.len())?.as_ref(),
                    equal.as_boolean(),
                )?))
            }),""")
    paths[spark] = wrap_method(text, "impl ScalarUDFImpl for SparkNullIf", "fn invoke_with_args(",
                              "SparkKernel", "input.number_rows")

    driver = workspace / "benches/nullif_620.rs"
    text = add_import(paths[driver], CLOCK_IMPORT)
    text = replace(text, "                        let result = collect(plan.clone(), session.task_ctx()).await?;",
                   """                        dar_aggregate_probe::take();
                        let result = collect(plan.clone(), session.task_ctx()).await?;""")
    paths[driver] = replace(text, "                        let formula_match = validate(",
                            """                        if command == "measure" {
                            eprintln!("aggregate-phases {}", serde_json::to_string(&dar_aggregate_probe::take())?);
                        }
                        let formula_match = validate(""")
    driver = workspace / "benches/functions.rs"
    text = add_import(paths[driver], CLOCK_IMPORT)
    call = "drain(context, physical).await?"
    assert text.count(call) == 2
    text = text.replace(call, "profile_query(context, physical).await?")
    paths[driver] = text + """

async fn profile_query(context: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Result<(u128, usize)> {
    dar_aggregate_probe::take();
    let result = drain(context, plan).await?;
    eprintln!("aggregate-phases {}", serde_json::to_string(&dar_aggregate_probe::take())?);
    Ok(result)
}
"""
    return paths


def selectors():
    rows = [row for row in csv.DictReader(BASELINE.open()) if row["owner"] == "620"]
    assert len(rows) == 146
    names = sorted({(r["suite"], r["case"]) for r in rows})
    rank = {(s, i): max(float(r["paired_difference"]) / (262144 if s == "nullif_620" else 1)
                        for r in rows if (r["suite"], r["case"]) == (s, i)) for s, i in names}
    return [(suite, case) for suite, case in sorted(names, key=lambda key: (-rank[key], key))]


def checked_receipt(args, config):
    receipt = cells.read(args.release / "receipt.json")
    assert receipt["source"] == config["source"] and receipt["profile"] == "release"
    assert receipt["adapter_sha256"] == build.digest(Path(__file__))
    assert receipt["binaries"] == {name: build.digest(args.release / name) for name in TARGETS}
    return receipt


def preflight(args, receipt):
    import preflight as checks

    args.output.mkdir()
    assert not checks.nullif(args.release, args.output / "nullif", None)
    assert not checks.function_variants(args.release, args.output / "functions", [
        {"suite": "functions", "id": "scalar.conditional.nullif", "function_manifest": "functions/manifest.json"},
    ])
    cells.write(args.output / "proof.json", {
        "release": receipt, "protocol_sha256": build.digest(args.protocol),
        "nullif": cells.read(args.output / "nullif" / "eligibility.json"),
        "function_cases": 1,
    })


def measure(args, config, receipt):
    proof = cells.read(args.proof)
    assert proof["release"] == receipt and proof["protocol_sha256"] == build.digest(args.protocol)
    assert len(proof["nullif"]["sets"]) == 72 and not proof["nullif"]["excluded"]
    assert proof["function_cases"] == 1
    totals = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
    modes = ("native", "spark-off", "spark-on")
    roots = ((args.output, "EVIDENCE"), (args.release, "RELEASE"), (frozen.REPO, "REPOSITORY"),
             (Path.home(), "HOME_ROOT"))
    with frozen.session(args.protocol) as stamp:
        args.output.mkdir()
        deadline = time.monotonic() + config["max_seconds"]
        with frozen.archive(args.output / "samples.jsonl.gz") as stream:
            frozen.emit(stream, {"kind": "session", **stamp, "release": receipt, "phases": PHASES,
                                 "selectors": selectors(), "proof_sha256": build.digest(args.proof)}, roots)
            for block in range(1, 10):
                order = 1 if block % 2 else -1
                for index, (suite, case) in enumerate(selectors()[::order]):
                    count = config["samples"][suite]
                    for mode in modes[::order]:
                        for arm in ("a", "b")[::order]:
                            path = args.output / f"{block:02}" / f"{index:02}" / mode / arm
                            frozen.check_host()
                            cell = {"suite": suite, "id": case, "configuration": mode,
                                    "process_timeout_seconds": config["process_seconds"]}
                            status, records = cells.process(args.release, cell, count, path,
                                {"nullif_eligible": ELIGIBILITY}, deadline, block)
                            traces = profile.read_snapshots(path)
                            frozen.emit(stream, {"kind": "process", "block": block, "arm": arm,
                                "cell": cell, "status": status, "records": records,
                                "phase_snapshots": traces}, roots)
                            assert status == "ok", (block, case, mode, status)
                            values = profile.slots(traces, PHASES, count)
                            labels = totals[f"{case}/{mode}"]
                            labels["statement"][arm].append(cells.metric(cell, records, count))
                            rows = 262144 if suite == "nullif_620" else 1_000_000
                            for phase in PHASES:
                                labels[phase][arm].append(median(sample[phase][0] / rows for sample in values))
                print(f"NULLIF attribution: block {block}/9", flush=True)
    summary = {}
    for cell, metrics in totals.items():
        summary[cell] = {}
        for name, arms in metrics.items():
            a, b = arms["a"], arms["b"]
            assert len(a) == len(b) == 9
            summary[cell][name] = {"median": median([*a, *b]),
                "floor": max(abs(median(a) - median(b)), (max(a) - min(a)) / 2, (max(b) - min(b)) / 2)}
    cells.write(args.output / "phases.json", summary)


def main():
    args = argparse.ArgumentParser(description=__doc__)
    commands = args.add_subparsers(dest="action", required=True)
    for action, keys in (("build", ("worktree", "target")), ("preflight", ("release",)),
                         ("measure", ("release", "proof"))):
        command = commands.add_parser(action)
        for key in ("protocol", "output", *keys):
            command.add_argument(key, type=lambda x: Path(x).resolve())
    args = args.parse_args()
    assert not args.output.is_relative_to(frozen.REPO)
    assert build.git(frozen.REPO, "show", f"HEAD:{args.protocol.relative_to(frozen.REPO)}") == args.protocol.read_text().strip()
    config = cells.read(args.protocol)
    assert config["blocks"] == 9 and all(config["samples"][suite] == cells.read(frozen.SCHEDULE)["samples"][suite]
                                          for suite in TARGETS)
    for key, path in (("schedule", frozen.SCHEDULE), ("baseline", BASELINE), ("instrument", INSTRUMENT),
                      ("nullif_eligibility", ELIGIBILITY)):
        assert config[f"{key}_sha256"] == build.digest(path)
    if args.action == "build":
        regular = build.overlay
        def instrument(workspace, targets):
            with patch.object(build, "overlay", regular):
                return overlay(workspace, targets)
        with patch.object(build, "overlay", instrument):
            build.build(config["source"], args.worktree, args.target, args.output, TARGETS)
        receipt = cells.read(args.output / "receipt.json")
        receipt["adapter_sha256"] = build.digest(Path(__file__))
        cells.write(args.output / "receipt.json", receipt)
    else:
        receipt = checked_receipt(args, config)
        if args.action == "preflight":
            preflight(args, receipt)
        else:
            measure(args, config, receipt)


if __name__ == "__main__":
    main()

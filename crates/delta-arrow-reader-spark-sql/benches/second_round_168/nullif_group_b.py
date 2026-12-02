"""Profile ordinary and observed NULLIF releases against the recorded typed inputs."""

import argparse
import gzip
import json
from pathlib import Path
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
BENCHES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHES / "macos_rounds"))
import nullif_profile_620 as previous
from native import archive, call, check_host, emit, legacy_runner, session
from run import source_receipt

cells = previous.cells
build = previous.build
PHASES = (*previous.PHASES, "type_setup", "native_delegate", "first_value", "remaining_values")
PHASE_NAMES = previous.PHASE_NAMES + " TypeSetup NativeDelegate FirstValue RemainingValues"
MODES = ("native", "spark-off", "spark-on")


def observed_build(args, spec):
    ordinary_overlay = build.overlay

    def observe(workspace, targets):
        with patch.object(build, "overlay", ordinary_overlay), patch.object(previous, "PHASES", PHASES), patch.object(previous, "PHASE_NAMES", PHASE_NAMES):
            paths = previous.overlay(workspace, targets)
        spark = workspace / "vendor/sail/crates/sail-plan/src/function/scalar/conditional/nullif.rs"
        text = paths[spark]
        anchor = "        let [left, right] = take_function_args(self.name(), input.args.as_slice())?;"
        text = build.replace(text, anchor, "        let setup = std::time::Instant::now();\n" + anchor)
        anchor = "        if !same_type {"
        text = build.replace(text, anchor, "        probe::record(Phase::TypeSetup, setup, input.number_rows);\n" + anchor)
        paths[spark] = build.replace(text, "return self.native.invoke_with_args(input);",
                                      "return probe::time(Phase::NativeDelegate, input.number_rows, || self.native.invoke_with_args(input));")
        physical = workspace / "vendor/dependencies/datafusion-physical-expr/src/scalar_function.rs"
        text = paths[physical]
        for anchor, name in (("let first = first.evaluate(batch)?;", "FirstValue"),
                             ("args.push(expr.evaluate(batch)?);", "RemainingValues")):
            text = build.replace(text, anchor, "let started = (self.name == \"nullif\").then(std::time::Instant::now);\n"
                                 + anchor + f"\nif let Some(started) = started {{ probe::record(Phase::{name}, started, batch.num_rows()); }}")
        paths[physical] = text
        return paths

    with patch.object(build, "overlay", observe):
        build.build(spec["source"], args.worktree, args.target, args.output, previous.TARGETS)
    receipt = cells.read(args.output / "receipt.json")
    receipt["observer_sha256"] = build.digest(Path(__file__))
    cells.write(args.output / "receipt.json", receipt)


def releases(args, cfg):
    receipts = {role: source_receipt(getattr(args, role)) for role in ("ordinary", "observed")}
    assert all(r["source"] == cfg["source"] for r in receipts.values())
    assert receipts["observed"]["observer_sha256"] == build.digest(Path(__file__))
    return receipts


def preflight(args, cfg, receipts):
    args.output.mkdir()
    with gzip.open(args.reference / "full.jsonl.gz", "rt") as stream:
        prior = {(r["id"], r["configuration"]): r for line in stream
                 if (r := json.loads(line)).get("kind") == "preflight"}
    frozen_file = BENCHES / "reports/closing-168-macos-statement-proof.json.gz"
    assert build.digest(frozen_file) == cfg["reference_sha256"]
    with gzip.open(frozen_file, "rt") as stream:
        saved = {s["id"]: s for s in json.load(stream)["nullif_sets"]["final"]}
    checks, excluded = [], {}
    deadline = time.monotonic() + 1800
    with legacy_runner("nullif_620/run.py") as runner:
        runner["check_space"].__globals__["EVIDENCE"] = args.output
        for case in cfg["statements"]:
            assert saved[case]["rows"] == 262144 and all(c["equal"] for c in saved[case]["comparisons"])
            for role in receipts:
                binary = getattr(args, role) / "nullif_620"
                work = args.output / role / case
                work.mkdir(parents=True)
                _, rows = runner["call"](binary, ["preflight", "nullif", work / "ipc", 1, "-", case], work / "result", deadline)
                modes = {row["configuration"]: row for row in rows if row.get("kind") == "preflight"}
                assert set(modes) == set(MODES)
                for mode, result in modes.items():
                    old = prior[case, mode]
                    assert old["formula_match"] and old["rows"] == 262144
                    reference = args.reference / "ipc" / Path(old["ipc_path"]).name
                    comparison = runner["compare"](binary, reference, result["ipc_path"], work / f"reference-{mode}", deadline)
                    complete = comparison["equal"] and result["formula_match"] and all(
                        result[k] == old[k] for k in ("rows", "input_batches", "output_batches", "plan_partitions", "executed_types", "executed_schemas"))
                    checks.append({"case": case, "mode": mode, "release": role, "rows": result["rows"],
                                   "types": sorted(set(result["executed_types"])), "reference_ipc_sha256": build.digest(reference),
                                   "output_ipc_sha256": build.digest(Path(result["ipc_path"])), "equal": complete})
                    if not complete:
                        excluded[case] = "Full value, executed schema, batch shape or formula comparison differed."
    cells.write(args.output / "proof.json", {"source": cfg["source"], "protocol_sha256": build.digest(args.protocol),
                                            "builds": receipts, "checks": checks, "excluded": excluded})


def measure(args, cfg, receipts):
    proof = cells.read(args.proof)
    assert proof["builds"] == receipts and proof["protocol_sha256"] == build.digest(args.protocol)
    assert build.digest(previous.ELIGIBILITY) == cfg["nullif_eligibility_sha256"]
    assert build.digest(previous.frozen.SCHEDULE) == cfg["schedule_sha256"]
    assert cells.read(previous.frozen.SCHEDULE)["samples"]["nullif_620"] == cfg["samples"] == 9
    cases = [case for case in cfg["statements"] if case not in proof["excluded"]]
    deadline = time.monotonic() + cfg["max_seconds"]
    roots = ((args.output, "SESSION"), (previous.frozen.REPO, "REPOSITORY"), (Path.home(), "HOME_ROOT"))
    with session(args.protocol) as stamp:
        args.output.mkdir()
        with archive(args.output / "samples.jsonl.gz") as stream:
            emit(stream, {"kind": "session", **stamp, "builds": receipts, "phases": PHASES,
                          "protocol_sha256": build.digest(args.protocol), "proof_sha256": build.digest(args.proof)}, roots)
            for block in range(1, cfg["blocks"] + 1):
                direction = 1 if block % 2 else -1
                for case in cases[::direction]:
                    for mode in MODES[::direction]:
                        cell = {"suite": "nullif_620", "id": case, "configuration": mode, "process_timeout_seconds": 180}
                        for arm in ("ordinary-a", "observed-a", "ordinary-b", "observed-b")[::direction]:
                            check_host()
                            path = args.output / str(block) / case / mode / arm
                            role = arm.split("-")[0]
                            status, records = cells.process(getattr(args, role), cell, cfg["samples"], path,
                                                            {"nullif_eligible": previous.ELIGIBILITY}, deadline, block)
                            traces = previous.profile.read_snapshots(path) if role == "observed" else []
                            emit(stream, {"kind": "process", "block": block, "arm": arm, "cell": cell,
                                          "status": status, "records": records, "phase_snapshots": traces}, roots)
                            assert status == "ok" and len([r for r in records if r.get("kind") == "sample"]) == 9
                            if role == "observed":
                                previous.profile.slots(traces, PHASES, 9)
                print(f"NULLIF attribution block {block}/9", flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    actions = cli.add_subparsers(dest="action", required=True)
    for action, paths in (("build-observed", ("worktree", "target")), ("preflight", ("ordinary", "observed", "reference")),
                          ("measure", ("ordinary", "observed", "proof"))):
        parser = actions.add_parser(action)
        for name in ("protocol", *paths, "output"):
            parser.add_argument(name, type=lambda s: Path(s).resolve())
    args = cli.parse_args()
    config = cells.read(args.protocol)
    assert config["blocks"] == config["samples"] == 9
    if args.action == "build-observed":
        observed_build(args, config)
    elif args.action == "preflight":
        preflight(args, config, releases(args, config))
    else:
        measure(args, config, releases(args, config))

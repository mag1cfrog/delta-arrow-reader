"""Account for the six fixed DOUBLE NULLIF shapes after the zero-literal rework."""

import argparse
import csv
import gzip
import json
from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
import threading
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]
sys.path.insert(0, str(BENCHES / "second_round_168"))
sys.path.insert(0, str(BENCHES / "macos_baseline"))
import nullif_group_a as prior
from native import archive, bounded_timeout, call, check_host, emit, legacy_runner, session

sys.path.insert(0, str(BENCHES / "fifth_order/ordinary_cost"))
from run_pair import history, power

base = prior.base
build = base.build
cells = base.cells
profile = base.previous.profile
PHASES = base.PHASES + prior.EXTRA
MODES = base.MODES
ROLES = ("ordinary", "observed", "reference")
FLOOR = BENCHES / "reports/third-round-168-floor-nullif-620-attempt-04-cells.csv"
REFERENCE = HERE / "reference.rs"
COUNT_CHECK = 'assert!((3..=9).contains(&count), "retained sample count must be in 3..=9");'


def identity(cfg):
    assert cfg["runner_sha256"] == build.digest(Path(__file__))
    assert cfg["kernel_sha256"] == build.digest(REFERENCE)
    assert cfg["floor_sha256"] == build.digest(FLOOR)
    assert len(cfg["statements"]) == 46 and len(set(cfg["statements"])) == 46
    assert len(cfg["targets"]) == 90 and cfg["blocks"] == 9
    return cfg


def observe(paths, workspace):
    paths = prior.observe(paths, workspace)
    conditional = workspace / "vendor/sail/crates/sail-plan/src/function/scalar/conditional.rs"
    text = conditional.read_text()
    left = text.index("impl ScalarUDFImpl for SparkNullIfZero {")
    right = text.index("\n#[test]", left)
    block = text[left:right]
    block = build.replace(block, "        let zero = self", """        use datafusion_expr::dar_aggregate_probe::{self as probe, Phase};
        let started = std::time::Instant::now();
        let zero = self""")
    block = build.replace(block, "        match (value, zero) {", """        probe::record(Phase::Equality, started, count);
        match (value, zero) {""")
    block = build.replace(block, "        let started = std::time::Instant::now();",
                          "        let count = input.number_rows;\n        let started = std::time::Instant::now();")
    block = build.replace(block, "                nullif(value.as_ref(), zero.as_boolean())?,",
                          "                probe::time(Phase::Validity, count, || nullif(value.as_ref(), zero.as_boolean()))?,")
    paths[conditional] = text[:left] + block + text[right:]
    return paths


def reference_overlay(overlay, workspace, targets):
    paths = overlay(workspace, targets)
    driver = workspace / "benches/nullif_620.rs"
    text = build.replace(paths[driver], "const MANIFEST:", """#[path = "third_round_168/nullif_trials/reference.rs"]
mod reference;

const MANIFEST:""")
    text = build.replace(text, '    if args.first().map(String::as_str) == Some("effects") {', """    if args.first().map(String::as_str) == Some("reference-proof") {
        return reference::prove().await;
    }
    if args.first().map(String::as_str) == Some("effects") {""")
    text = build.replace(text, "                        let planning_ns = started.map(|t| t.elapsed().as_nanos());",
                         "                        let plan = reference::replace(plan)?;\n"
                         "                        let planning_ns = started.map(|t| t.elapsed().as_nanos());")
    text = build.replace(text, '    } else if command == "measure" && configurations.contains(&arm) {',
                         '    } else if command == "preflight" {\n'
                         '        configurations = vec!["native"];\n'
                         '    } else if command == "measure" && configurations.contains(&arm) {')
    paths[driver] = text
    paths[workspace / "benches/third_round_168/nullif_trials/reference.rs"] = REFERENCE.read_text()
    return paths


def make_build(args, cfg):
    assert build.SAMPLES.count(COUNT_CHECK) == 1
    build.SAMPLES = build.SAMPLES.replace(
        COUNT_CHECK, 'assert!(matches!(count, 9 | 36 | 144), "expected 9, 36 or 144 samples");')
    original = build.overlay
    if args.role == "observed":
        upstream = base.previous.overlay

        def observed(workspace, targets):
            return observe(upstream(workspace, targets), workspace)

        compile_release = build.build

        def build_observed(source, worktree, target, output, targets):
            overlay = build.overlay

            def include_zero_dispatch(workspace, targets):
                paths = overlay(workspace, base.previous.TARGETS)
                del paths[workspace / "benches/functions.rs"]
                path = workspace / "vendor/dependencies/datafusion-physical-expr/src/scalar_function.rs"
                mark = 'self.name == "nullif"'
                text = paths[path]
                assert text.count(mark) == 5
                guard = 'matches!(self.name.as_str(), "nullif" | "spark_nullifzero")'
                text = text.replace(mark, guard)
                for original, operand, batch in (
                    ("let right = right.evaluate(batch)?;", "right", "batch"),
                    ("args.push(expr.evaluate(&selected)?);", "expr", "&selected"),
                ):
                    evaluate = f"""if {guard} {{
                                    probe::time(Phase::RemainingValues, ({batch}).num_rows(),
                                                || {operand}.evaluate({batch}))?
                                }} else {{
                                    {operand}.evaluate({batch})?
                                }}"""
                    updated = f"let right = {evaluate};" if operand == "right" else f"args.push({evaluate});"
                    text = build.replace(text, original, updated)
                paths[path] = text
                return paths

            with patch.object(build, "overlay", include_zero_dispatch):
                compile_release(source, worktree, target, output, ("nullif_620",))

        with patch.object(base.previous, "overlay", observed), \
                patch.object(base, "PHASES", PHASES), \
                patch.object(base, "PHASE_NAMES", base.PHASE_NAMES + prior.NAMES), \
                patch.object(build, "build", build_observed):
            base.observed_build(args, cfg)
    else:
        def overlay(workspace, targets):
            return reference_overlay(original, workspace, targets)

        transform = overlay if args.role == "reference" else original
        with patch.object(build, "overlay", transform):
            targets = base.previous.TARGETS if args.role == "ordinary" else ("nullif_620",)
            build.build(cfg["source"], args.worktree, args.target, args.output, targets)
    receipt = args.output / "receipt.json"
    data = cells.read(receipt)
    data.update(account_role=args.role, account_runner_sha256=cfg["runner_sha256"])
    cells.write(receipt, data)
    print("Release verified", args.role, flush=True)


def releases(args, cfg):
    builds = {role: base.source_receipt(getattr(args, role)) for role in ROLES}
    for role, receipt in builds.items():
        assert receipt["source"] == cfg["source"]
        assert receipt["account_role"] == role and receipt["account_runner_sha256"] == cfg["runner_sha256"]
    return builds


def prove(args, cfg, builds):
    with patch.object(args, "reference", args.frozen_reference):
        base.preflight(args, cfg, {k: builds[k] for k in ("ordinary", "observed")})
    path = args.output / "proof.json"
    proof = cells.read(path)
    deadline = time.monotonic() + cfg["proof_seconds"]
    binary = args.reference / "nullif_620"
    status, edges = call(binary, ["reference-proof"], args.output / "edges", bounded_timeout(deadline, 180))
    assert status == "ok" and len(edges) == 1 and edges[0]["kind"] == "reference_edges", status
    checks = []
    plans = {}
    with gzip.open(args.frozen_reference / "full.jsonl.gz", "rt") as stream:
        native_shapes = {r["id"]: r for line in stream if (r := json.loads(line)).get("kind") == "preflight"
                         and r["configuration"] == "native"}
    shape_fields = ("input_batches", "output_batches", "plan_partitions", "executed_types", "physical_schema")

    with legacy_runner("nullif_620/run.py") as runner:
        runner["check_space"].__globals__["EVIDENCE"] = args.output
        for case in cfg["statements"]:
            if case in proof["excluded"]:
                continue
            work = args.output / "kernel" / case
            work.mkdir(parents=True)
            _, rows = runner["call"](binary, ["preflight", "nullif", work / "ipc", 1, "-", case],
                                    work / "result", deadline)
            ref, = [r for r in rows if r.get("kind") == "preflight"]
            assert ref["configuration"] == "native"
            same_shape = all(ref[key] == native_shapes[case][key] for key in shape_fields)
            ref_plan = work / "ipc" / f"{case}-native.plan.txt"
            product_dir = args.output / "ordinary" / case / "ipc"
            plans[case] = {
                **{mode: (product_dir / f"{case}-{mode}.plan.txt").read_text() for mode in MODES},
                "reference": ref_plan.read_text(),
                "shape": {k: ref[k] for k in ("input_batches", "output_batches", "plan_partitions", "physical_schema")},
            }
            for mode in MODES:
                actual = product_dir / f"{case}-{mode}.arrow"
                comparison = runner["compare"](binary, actual, ref["ipc_path"], work / f"comparison-{mode}", deadline)
                complete = (comparison["equal"] and ref["formula_match"] and same_shape
                            and comparison["left_schema"] == comparison["right_schema"])
                checks.append({"case": case, "mode": mode, "equal": complete,
                               "product_ipc_sha256": build.digest(actual),
                               "reference_ipc_sha256": build.digest(Path(ref["ipc_path"])),
                               "schema": comparison["right_schema"], "rows": ref["rows"]})
                if not complete:
                    proof["excluded"][case] = "The full DOUBLE reference or executed schema differs."
    proof.update(builds=builds, reference_checks=checks, edge_comparisons=edges[0]["comparisons"],
                 plans=plans)
    cells.write(path, proof)
    print("Typed comparisons", len(proof["checks"]), len(checks), "edge comparisons",
          proof["edge_comparisons"], "excluded", len(proof["excluded"]), flush=True)


def schedule(cfg, excluded):
    with FLOOR.open() as stream:
        counts = {(r["case"], r["configuration"]): int(r["retained"])
                  for r in csv.DictReader(stream) if r["chosen"] == "True"}
    assert len(counts) == 216
    tasks = []
    for case in cfg["statements"]:
        if case in excluded:
            continue
        for mode in MODES:
            spec = {"suite": "nullif_620", "id": case, "configuration": mode,
                    "process_timeout_seconds": 180}
            n = counts[case, mode]
            arms = ("before", "a", "observed-a", "b", "observed-b")
            if mode == "native":
                arms += ("reference",)
            tasks.extend((spec, n, arm) for arm in arms)
    return tasks


def measure(args, cfg, builds):
    proof = cells.read(args.proof)
    assert proof["builds"] == builds and proof["protocol_sha256"] == build.digest(args.protocol)
    assert build.digest(base.previous.ELIGIBILITY) == cfg["nullif_eligibility_sha256"]
    tasks = schedule(cfg, proof["excluded"])
    assert tasks
    args.output.mkdir()
    started = datetime.now(timezone.utc)
    initial = power()
    assert all(initial.values())
    removed = []
    stop = threading.Event()

    def watch():
        while not stop.wait(2):
            try:
                state = power()
            except (OSError, RuntimeError):
                state = {"readable": False}
            if not all(state.values()):
                removed.append({"at": datetime.now(timezone.utc).isoformat(), "state": state})
                return

    monitor = threading.Thread(target=watch)
    raw = args.output / "samples.jsonl.gz"
    deadline = time.monotonic() + cfg["max_seconds"]
    resources = {"nullif_eligible": base.previous.ELIGIBILITY}
    status = "incomplete"
    counts = {"processes": 0, "samples": 0}
    try:
        with session(args.protocol) as host, archive(raw) as stream:
            monitor.start()
            emit(stream, {"kind": "session", **host, "builds": builds, "phases": PHASES,
                          "proof_sha256": build.digest(args.proof),
                          "expected_processes": len(tasks) * cfg["blocks"],
                          "expected_samples": sum(n for _,n,_ in tasks) * cfg["blocks"]})
            for block in range(1, cfg["blocks"] + 1):
                direction = 1 if block % 2 else -1
                for spec, count, arm in tasks[::direction]:
                    assert not removed, "power, lid or High Power mode changed"
                    check_host()
                    role = "observed" if arm.startswith("observed") else "reference" if arm == "reference" else "ordinary"
                    with tempfile.TemporaryDirectory(dir=args.output) as temporary:
                        directory = Path(temporary) / "process"
                        outcome, records = cells.process(getattr(args, role), spec, count, directory,
                                                         resources, deadline, block)
                        trace = profile.read_snapshots(directory) if role == "observed" else []
                        emit(stream, {"kind": "process", "block": block, "arm": arm, "cell": spec,
                                      "status": outcome, "records": records, "phase_snapshots": trace},
                             ((Path(temporary), "PROCESS"),))
                    counts["processes"] += 1
                    counts["samples"] += sum(r["kind"] == "sample" for r in records)
                    assert outcome == "ok", (spec["id"], spec["configuration"], arm, outcome)
                    cells.metric(spec, records, count)
                    if role == "observed":
                        profile.slots(trace, PHASES, count)
                print(f"NULLIF accounting block {block}/{cfg['blocks']}", flush=True)
        status = "complete"
    finally:
        stop.set()
        if monitor.ident is not None:
            monitor.join()
        last = power()
        ended = datetime.now(timezone.utc)
        events = removed + history(started, ended)
        if events or not all(last.values()):
            status = "invalid_power"
        cells.write(args.output / "receipt.json",
                    {"status": status, **counts, "initial": initial, "final": last, "events": events,
                     "started": started.isoformat(), "ended": ended.isoformat(),
                     "samples_sha256": build.digest(raw) if raw.exists() else None})
    assert status == "complete", status


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    actions = cli.add_subparsers(dest="action", required=True)
    for action, paths in (("build", ("worktree", "target")),
                          ("proof", (*ROLES, "frozen_reference")),
                          ("measure", (*ROLES, "proof"))):
        parser = actions.add_parser(action)
        for key in ("protocol", *paths, "output"):
            parser.add_argument(key, type=lambda p: Path(p).resolve())
        if action == "build":
            parser.add_argument("role", choices=ROLES)
    args = cli.parse_args()
    cfg = identity(cells.read(args.protocol))
    if args.action == "build":
        make_build(args, cfg)
    elif args.action == "proof":
        builds = releases(args, cfg)
        prove(args, cfg, builds)
    else:
        measure(args, cfg, releases(args, cfg))


if __name__ == "__main__":
    main()

"""Run a release pair with the fixed per-cell #1807 NULLIF schedule."""

import argparse
import csv
from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
import threading
import time

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]
sys.path.insert(0, str(BENCHES / "macos_rounds"))
sys.path.insert(0, str(BENCHES / "macos_baseline"))
import nullif_pair_620 as legacy
from native import archive, check_host, emit, legacy_runner, paired, session

sys.path.insert(0, str(BENCHES / "fifth_order" / "ordinary_cost"))
from run_pair import history, power

build = legacy.build
baseline = legacy.baseline
cells = legacy.cells
FLOOR = BENCHES / "reports/third-round-168-floor-nullif-620-attempt-04-cells.csv"
ARMS = ("before", "after", "a", "b")
UTC = timezone.utc


def schedule(config):
    assert config["floor_sha256"] == build.digest(FLOOR)
    with FLOOR.open() as stream:
        counts = {(row["case"], row["configuration"]): int(row["retained"])
                  for row in csv.DictReader(stream) if row["chosen"] == "True"}
    assert len(counts) == 216 and set(counts.values()) == {9, 36, 144}
    cases = legacy.cases(config)
    for spec in cases:
        spec["retained"] = (counts[spec["id"], spec["configuration"]]
                            if spec["suite"] == "nullif_620" else config["general_samples"])
    assert len(cases) == 219 and config["blocks"] == 9
    assert sum(spec["retained"] for spec in cases) * len(ARMS) * config["blocks"] == 978804
    return cases


def releases(args, config):
    output = {role: baseline.source_receipt(path)
              for role, path in (("staging", args.binaries), ("candidate", args.candidate))}
    for role, receipt in output.items():
        assert receipt["source"] == config[role]
        assert set(receipt["binaries"]) == set(legacy.profile.TARGETS)
    assert output["staging"]["overlays"] == output["candidate"]["overlays"]
    return output


def make_builds(args, config):
    limit = 'assert!((3..=9).contains(&count), "retained sample count must be in 3..=9");'
    counts = 'assert!(matches!(count, 9 | 36 | 144), "expected 9, 36 or 144 samples");'
    assert build.SAMPLES.count(limit) == 1
    build.SAMPLES = build.SAMPLES.replace(limit, counts)
    for role, path in (("staging", args.binaries), ("candidate", args.candidate)):
        if not (path / "receipt.json").exists():
            build.build(config[role], args.scratch, args.target, path, legacy.profile.TARGETS)
        receipt = baseline.source_receipt(path)
        assert receipt["source"] == config[role]
        print("Release verified", role, flush=True)


def preflight(args, config, builds):
    legacy.verify(args, config, builds)
    proof_file = args.output / "proof.json"
    proof = cells.read(proof_file)
    deadline = time.monotonic() + config["proof_seconds"]
    targets = set(config["targets"])
    plans = {}
    compared = []
    comparison_dir = args.output / "between-builds"
    comparison_dir.mkdir()
    with legacy_runner("nullif_620/run.py") as reference:
        reference["check_space"].__globals__["EVIDENCE"] = comparison_dir
        for spec in schedule(config):
            if spec["suite"] != "nullif_620":
                continue
            stem = spec["id"] + "-" + spec["configuration"]
            before = args.output / "staging/nullif/ipc" / stem
            after = args.output / "candidate/nullif/ipc" / stem
            result = reference["compare"](args.candidate / "nullif_620",
                                          before.with_suffix(".arrow"), after.with_suffix(".arrow"),
                                          comparison_dir / stem, deadline)
            assert result["equal"], spec["label"]
            compared.append(spec["label"])
            left = before.with_suffix(".plan.txt").read_text()
            right = after.with_suffix(".plan.txt").read_text()
            spark = spec["configuration"].startswith("spark-")
            admit = spec["id"] in config["admitted"] and spark
            if admit and "spark_nullifzero(" in right:
                assert "spark_nullifzero(" not in left, spec["label"]
                plans[spec["label"]] = {"before": left, "after": right}
            else:
                assert not (spec["id"] in targets and spark), spec["label"]
                assert left == right, spec["label"]
    assert len(compared) == 216 and 18 <= len(plans) <= 24
    proof.update(ipc_checks=compared, admitted_plan_changes=plans)
    cells.write(proof_file, legacy.frozen.safe_record(proof, baseline.roots(args)))
    print("Compared 216 exact IPC results and verified the admitted plan changes.", flush=True)


def measure(args, config, builds):
    proof = cells.read(args.proof)
    assert proof["releases"] == builds and proof["protocol_sha256"] == build.digest(args.protocol)
    assert len(proof["ipc_checks"]) == 216 and 18 <= len(proof["admitted_plan_changes"]) <= 24
    resource = args.proof.parent / "staging/nullif/eligibility.json"
    assert cells.read(resource)["binary_sha256"] == builds["staging"]["binaries"]["nullif_620"]
    cases = schedule(config)
    args.output.mkdir()
    first = power()
    assert all(first.values())
    start = datetime.now(UTC)
    stop = threading.Event()
    changes = []

    def watch():
        while not stop.wait(2):
            try:
                value = power()
            except (OSError, RuntimeError):
                value = {"readable": False}
            if not all(value.values()):
                changes.append({"at": datetime.now(UTC).isoformat(), "state": value})
                return

    monitor = threading.Thread(target=watch)
    data = {"nullif_eligible": resource}
    status = "incomplete"
    failure = None
    raw = args.output / "samples.jsonl.gz"
    results = {item["label"]: {arm: [] for arm in ARMS} for item in cases}
    deadline = time.monotonic() + config["cell_session_seconds"]
    try:
        with session(args.protocol) as host, archive(raw) as stream:
            monitor.start()
            emit(stream, {"kind": "session", **host, "releases": builds, "blocks": config["blocks"],
                          "cases": cases, "proof_sha256": build.digest(args.proof)})
            for block in range(1, config["blocks"] + 1):
                direction = 1 if block % 2 else -1
                for spec in cases[::direction]:
                    count = spec["retained"]
                    for arm in ARMS[::direction]:
                        if changes:
                            raise RuntimeError("Host conditions changed")
                        check_host()
                        binary = args.candidate if arm == "after" else args.binaries
                        with tempfile.TemporaryDirectory(dir=args.output) as scratch:
                            outcome, records = cells.process(binary, spec, count,
                                                             Path(scratch) / "run", data, deadline, block)
                            emit(stream, {"kind": "process", "block": block, "arm": arm, "cell": spec,
                                          "samples_per_process": count, "status": outcome, "records": records},
                                 ((Path(scratch), "PROCESS"), (resource.parent, "PROOF")))
                        assert outcome == "ok", spec["label"]
                        results[spec["label"]][arm].append(cells.metric(spec, records, count))
                print(f"NULLIF candidate block {block}/{config['blocks']}", flush=True)
        status = "complete"
    except Exception as error:
        frame = error.__traceback__
        while frame.tb_next is not None:
            frame = frame.tb_next
        failure = {"kind": type(error).__name__, "routine": frame.tb_frame.f_code.co_name,
                   "line": frame.tb_lineno}
        raise
    finally:
        stop.set()
        if monitor.ident is not None:
            monitor.join()
        last = power()
        end = datetime.now(UTC)
        events = changes + history(start, end)
        if events or not all(last.values()):
            status = "invalid_power"
        cells.write(args.output / "receipt.json",
                    dict(status=status, initial=first, final=last, start=start.isoformat(),
                         end=end.isoformat(), events=events, failure=failure,
                         samples_sha256=build.digest(raw) if raw.exists() else None))
    assert status == "complete", status
    decision = {label: {"status": "ok", **paired(series, config["blocks"])}
                for label, series in results.items()}
    cells.write(args.output / "comparisons.json",
                {"cells": decision, "native_gaps": legacy.gaps(raw, decision)})


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="action", required=True)
    for action, extra in (("build", ("scratch", "target")), ("proof", ("output",)),
                          ("measure", ("output", "proof"))):
        parser = commands.add_parser(action)
        for name in ("protocol", "binaries", "candidate", *extra):
            parser.add_argument(name, type=lambda path: Path(path).resolve())
    args = cli.parse_args()
    args.fixture = None
    args.output = getattr(args, "output", args.binaries.parent)
    relative = args.protocol.relative_to(build.REPO)
    assert build.git(build.REPO, "show", f"HEAD:{relative}") == args.protocol.read_text().strip()
    config = cells.read(args.protocol)
    assert config["baseline_sha256"] == build.digest(legacy.profile.BASELINE)
    assert config["eligibility_sha256"] == build.digest(legacy.profile.ELIGIBILITY)
    if args.action == "build":
        make_builds(args, config)
        return
    builds = releases(args, config)
    if args.action == "proof":
        preflight(args, config, builds)
    else:
        measure(args, config, builds)


if __name__ == "__main__":
    main()

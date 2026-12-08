"""Measure the planning and NULLIF A/A floors on the Mac used for #1807."""

import argparse
from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import threading
import time

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parent
sys.path.insert(0, str(BENCHES / "macos_closing"))
import statements
from native import (BENCHMARK_PROCESSES, BUILD_PROCESSES, archive, bounded_timeout,
                    call, check_host, emit, session)

sys.path.insert(0, str(BENCHES / "fifth_order/ordinary_cost"))
from run_pair import history, power

PROTOCOL = HERE / "floor-study.md"
BASE = "af818a8681e3d3561a3b502351160c00824c5529"
SUITES = ("planning_attribution", "nullif_620")
UTC = timezone.utc
cells = statements.cells


def selected(suite):
    return [spec for spec in statements.selections() if spec["suite"] == suite]


def proof(args):
    builds = statements.source_receipt(args.binaries)
    assert builds["source"] == BASE
    args.output.mkdir()
    delta = args.output / "delta"
    cells.prepare_planning(args.binaries, delta)
    frozen_path = BENCHES / "reports/second-round-1695-closing-statement-proof.json.gz"
    with gzip.open(frozen_path, "rt") as stream:
        frozen = json.load(stream)["planning"]
    observed = {}
    excluded = {}
    planned = selected(SUITES[0])
    deadline = time.monotonic() + 7200
    for case in sorted({spec["id"] for spec in planned}):
        status, rows = call(args.binaries / "planning", ["preflight", delta, case],
                            args.output / "results" / case, bounded_timeout(deadline, 180))
        expected = [spec for spec in planned if spec["id"] == case]
        outputs = {row["configuration"]: row for row in rows if row.get("kind") == "equivalence"}
        errors = []
        for spec in expected:
            label = spec["label"]
            record = outputs.get(spec["configuration"])
            if not record:
                errors.append(f"{label}: missing executed result")
                continue
            result = record["result"]
            data = json.dumps([result[k] for k in ("schema", "arrow_types", "rows")],
                              sort_keys=True, separators=(",", ":")).encode()
            observed[label] = hashlib.sha256(data).hexdigest()
            if observed[label] != frozen[label]["final"] or not record["matches"] or record["extra_delta_io"]:
                errors.append(f"{label}: result, schema or scan differs")
        if status != "ok" or errors:
            for spec in expected:
                excluded[spec["label"]] = errors or [status]
    failures = statements.nullif(args.binaries, args.output / "nullif", None)
    eligibility = cells.read(args.output / "nullif/eligibility.json")
    old = cells.read(BENCHES / "reports/macos-baseline-1560-nullif-eligibility.json")
    indexed = {row["id"]: row for row in old["sets"]}
    assert len(indexed) == len(eligibility["sets"]) == 72
    assert eligibility["binary_sha256"] == builds["binaries"]["nullif_620"]
    for row in eligibility["sets"]:
        case = row["id"]
        if row != indexed[case] or ("nullif_620", case) in failures:
            for spec in selected("nullif_620"):
                if spec["id"] == case:
                    excluded[spec["label"]] = ["decoded result, executed schema or formula differs"]
    cells.write(args.output / "proof.json", dict(build=builds, planning=observed,
                nullif_sets=eligibility["sets"], excluded=excluded,
                protocol_sha256=statements.digest(PROTOCOL),
                eligibility_sha256=statements.digest(args.output / "nullif/eligibility.json")))
    print(f"Checked {len(planned)} planning and 216 NULLIF configurations, {len(excluded)} excluded.")


def measure(args):
    cert = cells.read(args.proof / "proof.json")
    build = statements.source_receipt(args.binaries)
    assert build == cert["build"] and build["source"] == BASE
    assert cert["protocol_sha256"] == statements.digest(PROTOCOL)
    suite = args.suite
    specs = [s for s in selected(suite) if s["label"] not in cert["excluded"]]
    assert specs
    resources = dict(nullif_eligible=args.proof / "nullif/eligibility.json",
                     planning_delta=args.proof / "delta")
    assert statements.digest(resources["nullif_eligible"]) == cert["eligibility_sha256"]
    initial = power()
    assert all(initial.values()), "Power or lid condition not met at start"
    check_host()
    args.output.mkdir()
    start = datetime.now(UTC)
    stop = threading.Event()
    changes = []

    def watch():
        while not stop.wait(2):
            try:
                state = power()
            except Exception:
                state = {"readable": False}
            if not all(state.values()):
                changes.append(dict(at=datetime.now(UTC).isoformat(), state=state))
                return

    watcher = threading.Thread(target=watch)
    status = "incomplete"
    bad = set()
    failure = None
    try:
        with session(PROTOCOL) as host, archive(args.output / "samples.jsonl.gz") as stream:
            watcher.start()
            emit(stream, dict(kind="session", suite=suite, **host, build=build,
                              proof_sha256=statements.digest(args.proof / "proof.json")))
            end = time.monotonic() + 72 * 3600
            for block in range(1, 10):
                step = 1 if block % 2 else -1
                for count in (9, 36, 144)[::step]:
                    for spec in specs[::step]:
                        if (count, spec["label"]) in bad:
                            continue
                        for arm in ("a", "b")[::step]:
                            if changes:
                                raise RuntimeError("Power or lid changed")
                            check_host()
                            with tempfile.TemporaryDirectory(dir=args.output) as scratch:
                                outcome, records = cells.process(args.binaries, spec, count, Path(scratch) / "run",
                                                                 resources, end, block)
                                emit(stream, dict(kind="process", block=block, count=count, arm=arm,
                                     label=spec["label"], status=outcome, records=records),
                                     ((args.proof, "PROOF"), (Path(scratch), "PROCESS")))
                            metrics = statements.PHASES if suite == SUITES[0] else ("execution_ns",)
                            if outcome == "ok":
                                for metric in metrics:
                                    cells.metric({**spec, "metric": metric}, records, count)
                            else:
                                bad.add((count, spec["label"]))
                                break
                    print(f"{suite}: block {block}/9, {count} samples", flush=True)
        status = "complete"
    except Exception as error:
        frame = error.__traceback__
        while frame.tb_next is not None:
            frame = frame.tb_next
        failure = dict(kind=type(error).__name__, routine=frame.tb_frame.f_code.co_name,
                       line=frame.tb_lineno)
        # Only predefined process names can enter a receipt.
        if failure["routine"] == "check_host":
            message = str(error)
            if message.startswith("build, benchmark or VM processes are active:"):
                failure["competing"] = sorted(name for name in BUILD_PROCESSES | BENCHMARK_PROCESSES
                                              if repr(name) in message)
        raise
    finally:
        stop.set()
        if watcher.ident is not None:
            watcher.join()
        last = power()
        finish = datetime.now(UTC)
        events = history(start, finish) + changes
        if events or not all(last.values()):
            status = "invalid_power"
        raw = args.output / "samples.jsonl.gz"
        cells.write(args.output / "receipt.json", dict(status=status, suite=suite, start=start.isoformat(),
                    end=finish.isoformat(), initial=initial, final=last, events=events,
                    failed=sorted(bad), failure=failure, samples_sha256=statements.digest(raw) if raw.exists() else None))
    assert status == "complete", status


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("proof", "measure"))
    parser.add_argument("binaries", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--proof", type=Path)
    parser.add_argument("--suite", choices=SUITES)
    args = parser.parse_args()
    if args.action == "measure" and not (args.proof and args.suite):
        parser.error("measure requires --proof and --suite")
    (proof if args.action == "proof" else measure)(args)

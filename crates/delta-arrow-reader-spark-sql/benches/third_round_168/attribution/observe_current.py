"""Run the existing planning observer with the third round's committed counts."""

import argparse
from datetime import datetime, timezone
import csv
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]
sys.path.insert(0, str(BENCHES / "second_round_168"))
import planning_group_b as legacy
from planning import MODES, PHASES, SUITE, cells
from build import digest
from native import archive, call, check_host, emit, session
from run import source_receipt

sys.path.insert(0, str(BENCHES / "fifth_order/ordinary_cost"))
from run_pair import history, power

BASE = "af818a8681e3d3561a3b502351160c00824c5529"
PROTOCOL = HERE / "protocol.md"
SCHEDULE = BENCHES / "reports/third-round-168-floor-planning-attribution-attempt-01-cells.csv"
DEFINITION = BENCHES / "second_round_168/1390-group-a.json"
FIXTURE = BENCHES / "planning/queries.json"
ARMS = ("canonical-a", "observed-a", "canonical-b", "observed-b")
UTC = timezone.utc


def build(args):
    base = legacy.observer.mac_build
    previous = base.SAMPLES
    updated = previous.replace('assert!((3..=9).contains(&count), "retained sample count must be in 3..=9");',
                               'assert!(matches!(count, 9 | 36 | 144), "expected 9, 36 or 144 samples");')
    assert previous != updated
    with patch.object(base, "SAMPLES", updated):
        legacy.build_profile(SimpleNamespace(**vars(args), source=BASE))


def schedule():
    with SCHEDULE.open() as stream:
        rows = [r for r in csv.DictReader(stream) if r["chosen"] == "True"]
    common = {"stress/wide_400": set(), "stress/case_200": set()}
    for query in cells.read(FIXTURE)["queries"]:
        if query["group"] in ("paired", "stress"):
            common.setdefault(query["id"], set())
    assert len(common) == 30
    members = set(cells.read(DEFINITION)["derived"]["paired/logical_median"]["members"])
    assert len(members) == 25 and members <= set(common)
    expected = {(name, mode, metric) for name in common for mode in MODES for metric in PHASES}
    expected |= {("paired/logical_median", mode, "logical_ns") for mode in MODES}
    assert len(rows) == len(expected)
    assert expected == {(r["case"], r["configuration"], r["metric"]) for r in rows}
    for row in rows:
        count = int(row["retained"])
        assert count in (9, 36, 144)
        if row["case"] == "paired/logical_median":
            for name in members:
                common[name].add(count)
        else:
            common[row["case"]].add(count)
    return common


def releases(args):
    builds = {name: source_receipt(getattr(args, name)) for name in ("canonical", "observed")}
    assert all(data["source"] == BASE for data in builds.values())
    assert all({SUITE, "planning"} <= set(data["binaries"]) for data in builds.values())
    report = builds["observed"]
    assert report["observer_sha256"] == digest(Path(legacy.observer.__file__))
    return builds


def proof(args):
    builds = releases(args)
    certified = cells.read(args.certified)
    assert certified["build"] == builds["canonical"]
    assert not certified["excluded"]
    args.binaries = args.observed
    args.protocol = PROTOCOL
    legacy.observer.preflight(args, builds["canonical"], builds["observed"])
    trace = cells.read(args.output / "proof.json")
    trace["baseline_certificate"] = digest(args.certified)
    trace["result_checks"] = {}
    fixture = args.output / "delta"
    for case in schedule():
        status, rows = call(args.observed / "planning", ["preflight", fixture, case],
                            args.output / "executed" / case, 180)
        assert status == "ok" and sorted(r["configuration"] for r in rows) == sorted(MODES)
        for row in rows:
            result = row["result"]
            actual = json.dumps([result[k] for k in ("schema", "arrow_types", "rows")],
                                sort_keys=True, separators=(",", ":")).encode()
            fingerprint = hashlib.sha256(actual).hexdigest()
            label = f"{SUITE}/{case}/{row['configuration']}"
            assert row["matches"] and not row["extra_delta_io"]
            assert fingerprint == certified["planning"][label]
            trace["result_checks"][label] = fingerprint
    trace["schedule_sha256"] = digest(SCHEDULE)
    cells.write(args.output / "proof.json", trace)


def measure(args):
    builds = releases(args)
    proof_path = args.proof / "proof.json"
    cert = cells.read(proof_path)
    assert all(cert[name] == builds[name] for name in builds)
    assert sum(t["rows"] for t in cert["traces"].values()) == 678
    assert len(cert["result_checks"]) == 120
    assert cert["protocol_sha256"] == digest(PROTOCOL)
    assert cert["schedule_sha256"] == digest(SCHEDULE)
    choices = schedule()
    initial = power()
    assert all(initial.values())
    check_host()
    args.output.mkdir()
    start = datetime.now(UTC)
    stop = threading.Event()
    changes = []
    status = "incomplete"
    failure = None

    def watch():
        while not stop.wait(2):
            try:
                state = power()
            except (OSError, RuntimeError):
                state = {"readable": False}
            if not all(state.values()):
                changes.append(dict(at=datetime.now(UTC).isoformat(), state=state))
                return

    monitor = threading.Thread(target=watch)
    try:
        with session(PROTOCOL) as host:
            monitor.start()
            deadline = time.monotonic() + 72 * 3600
            for block in range(1, 10):
                raw = args.output / f"block-{block:02}.jsonl.gz"
                with archive(raw) as stream:
                    emit(stream, dict(kind="session", block=block, **host, builds=builds,
                         proof_sha256=digest(proof_path), schedule_sha256=digest(SCHEDULE),
                         manifest_sha256=digest(FIXTURE)))
                    step = 1 if block % 2 else -1
                    for case in list(choices)[::step]:
                        for mode in MODES[::step]:
                            cell = dict(suite=SUITE, id=case, configuration=mode)
                            for count in sorted(choices[case])[::step]:
                                for arm in ARMS[::step]:
                                    if changes:
                                        raise RuntimeError("Host conditions changed")
                                    check_host()
                                    role = arm.rsplit("-", 1)[0]
                                    resources = {"planning_delta": args.proof / "delta"}
                                    with tempfile.TemporaryDirectory(dir=args.output) as tmp:
                                        result, records = cells.process(getattr(args, role), cell, count,
                                            Path(tmp) / "run", resources, deadline, block)
                                        emit(stream, dict(kind="process", block=block, arm=arm, cell=cell,
                                             count=count, status=result, records=records),
                                             ((args.proof, "PROOF"), (Path(tmp), "PROCESS")))
                                    assert result == "ok"
                                    row, = records
                                    assert row["id"] == case and row["configuration"] == mode
                                    assert all(len(row[name]) == count for name in ("events", *PHASES))
                                    assert all(bool(events) == (role == "observed") for events in row["events"])
                print(f"Planning attribution block {block}/9", flush=True)
        status = "complete"
    except Exception as error:
        frame = error.__traceback__
        while frame.tb_next is not None:
            frame = frame.tb_next
        failure = dict(kind=type(error).__name__, routine=frame.tb_frame.f_code.co_name,
                       line=frame.tb_lineno)
        raise
    finally:
        stop.set()
        if monitor.ident is not None:
            monitor.join()
        final = power()
        end = datetime.now(UTC)
        events = changes + history(start, end)
        if events or not all(final.values()):
            status = "invalid_power"
        samples = {}
        for raw in sorted(args.output.glob("block-*.jsonl.gz")):
            with raw.open("rb") as stream:
                samples[raw.name] = hashlib.file_digest(stream, "sha256").hexdigest()
        cells.write(args.output / "receipt.json", dict(status=status, initial=initial, final=final,
                    start=start.isoformat(), end=end.isoformat(), events=events,
                    samples_sha256=samples, failure=failure))
    assert status == "complete"


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    actions = cli.add_subparsers(dest="action", required=True)
    for action, names in (("build", ("worktree", "target", "output")),
                          ("proof", ("canonical", "observed", "certified", "output")),
                          ("measure", ("canonical", "observed", "proof", "output"))):
        command = actions.add_parser(action)
        for name in names:
            command.add_argument(name, type=lambda value: Path(value).resolve())
    args = cli.parse_args()
    {"build": build, "proof": proof, "measure": measure}[args.action](args)

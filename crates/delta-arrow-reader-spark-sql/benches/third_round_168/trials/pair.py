"""Compare one rebased held planning candidate with staging on this Mac."""
import argparse
from datetime import datetime, timezone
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
sys.path.insert(0, str(HERE.parent / "attribution"))
import observe_current as common
from native import BENCHMARK_PROCESSES, BUILD_PROCESSES, archive, check_host, emit, session

legacy, cells = common.legacy, common.cells
SUITE, MODES, PHASES = common.SUITE, common.MODES, common.PHASES
ARMS = ("before", "a", "after", "b")
UTC = timezone.utc


def compare_builds(args, cfg):
    builds = {name: common.source_receipt(getattr(args, name)) for name in ("before", "after")}
    assert builds["before"]["source"] == cfg["before"]
    assert builds["after"]["source"] == cfg["after"]
    assert builds["after"]["binaries"][SUITE] != builds["before"]["binaries"][SUITE]
    return builds


def build(args, cfg):
    mac_build = legacy.observer.mac_build
    previous = mac_build.SAMPLES
    updated = previous.replace('assert!((3..=9).contains(&count), "retained sample count must be in 3..=9");',
                               'assert!(matches!(count, 9 | 36 | 144), "expected 9, 36 or 144 samples");')
    assert updated != previous
    with patch.object(mac_build, "SAMPLES", updated):
        mac_build.build(cfg["after"], args.checkout, args.target, args.output, ("planning", SUITE))


def preflight(args, cfg):
    builds = compare_builds(args, cfg)
    spec = SimpleNamespace(binaries=args.before, candidate=args.after,
                           output=args.output, protocol=args.protocol)
    cases = [dict(suite=SUITE, id=case, configuration=mode)
             for case in common.schedule() for mode in MODES]
    legacy.observer.planning.preflight(spec, cases, builds)
    proof = cells.read(args.output / "proof.json")
    assert sum(t["rows"] for t in proof["traces"].values()) == 678
    proof["result_fingerprints"] = {}
    for case in common.schedule():
        comparisons = {}
        for role in ("before", "after"):
            path = args.output / role / case / "stdout.jsonl"
            rows = [json.loads(line) for line in path.read_bytes().splitlines()]
            assert {row["configuration"] for row in rows} == set(MODES)
            fingerprints = {}
            for row in rows:
                result = row["result"]
                data = json.dumps([result[k] for k in ("schema", "arrow_types", "rows")],
                                  sort_keys=True, separators=(",", ":")).encode()
                fingerprints[row["configuration"]] = hashlib.sha256(data).hexdigest()
            comparisons[role] = fingerprints
        assert comparisons["before"] == comparisons["after"]
        proof["result_fingerprints"][case] = comparisons["after"]
    proof["builds"] = builds
    proof["manifest_sha256"] = common.digest(args.binding)
    cells.write(args.output / "proof.json", proof)


def measure(args, cfg):
    builds = compare_builds(args, cfg)
    proof = args.proof / "proof.json"
    cert = cells.read(proof)
    assert cert["builds"] == builds and len(cert["result_fingerprints"]) == 30
    assert cert["protocol_sha256"] == common.digest(args.protocol)
    assert cert["manifest_sha256"] == common.digest(args.binding)
    initial = common.power()
    assert all(initial.values())
    check_host()
    args.output.mkdir()
    start = datetime.now(UTC)
    stop = threading.Event()
    changes = []

    def watch():
        while not stop.wait(2):
            try:
                value = common.power()
            except (OSError, RuntimeError):
                value = {"readable": False}
            if not all(value.values()):
                changes.append(dict(at=datetime.now(UTC).isoformat(), state=value))
                return

    monitor = threading.Thread(target=watch)
    status = "incomplete"
    failure = None
    try:
        with session(args.protocol) as host:
            monitor.start()
            limit = time.monotonic() + cfg["seconds"]
            schedule = list(common.schedule().items())
            for block in range(1, 10):
                direction = 1 if block % 2 else -1
                with archive(args.output / f"block-{block:02}.jsonl.gz") as stream:
                    emit(stream, dict(kind="session", **host, block=block, builds=builds,
                                      binding_sha256=common.digest(args.binding),
                                      proof_sha256=common.digest(proof)))
                    for case, samples in schedule[::direction]:
                        for mode in MODES[::direction]:
                            spec = dict(suite=SUITE, id=case, configuration=mode)
                            for count in sorted(samples)[::direction]:
                                for arm in ARMS[::direction]:
                                    if changes:
                                        raise RuntimeError("Host conditions changed")
                                    check_host()
                                    binary = args.after if arm == "after" else args.before
                                    with tempfile.TemporaryDirectory(dir=args.output) as tmp:
                                        result, records = cells.process(binary, spec, count,
                                            Path(tmp) / "run", {"planning_delta": args.proof / "delta"},
                                            limit, block)
                                        emit(stream, dict(kind="process", block=block, arm=arm, cell=spec,
                                             count=count, status=result, records=records),
                                             ((args.proof, "PROOF"), (Path(tmp), "PROCESS")))
                                    assert result == "ok"
                                    row, = records
                                    assert row["id"] == case and row["configuration"] == mode
                                    assert all(len(row[name]) == count for name in PHASES)
                print(f"Planning candidate block {block}/9", flush=True)
        status = "complete"
    except Exception as error:
        frame = error.__traceback__
        while frame.tb_next is not None:
            frame = frame.tb_next
        failure = dict(kind=type(error).__name__, routine=frame.tb_frame.f_code.co_name,
                       line=frame.tb_lineno)
        if failure["routine"] == "check_host":
            note = str(error)
            if note.startswith("build, benchmark or VM processes are active:"):
                failure["competing"] = sorted(name for name in BUILD_PROCESSES | BENCHMARK_PROCESSES
                                              if repr(name) in note)
        raise
    finally:
        stop.set()
        if monitor.ident is not None:
            monitor.join()
        final = common.power()
        end = datetime.now(UTC)
        events = changes + common.history(start, end)
        if events or not all(final.values()):
            status = "invalid_power"
        hashes = {}
        for raw in sorted(args.output.glob("block-*.jsonl.gz")):
            with raw.open("rb") as stream:
                hashes[raw.name] = hashlib.file_digest(stream, "sha256").hexdigest()
        cells.write(args.output / "receipt.json", dict(status=status, initial=initial, final=final,
                    start=start.isoformat(), end=end.isoformat(), events=events,
                    samples_sha256=hashes, failure=failure))
    assert status == "complete"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for action, names in (("build", ("checkout", "target", "output")),
                          ("proof", ("before", "after", "output", "protocol")),
                          ("measure", ("before", "after", "proof", "output", "protocol"))):
        command = sub.add_parser(action)
        for name in (*names, "binding"):
            command.add_argument(name, type=lambda value: Path(value).resolve())
    args = parser.parse_args()
    cfg = cells.read(args.binding)
    assert cfg["blocks"] == 9 and cfg["seconds"] > 0
    assert common.digest(common.SCHEDULE) == cfg["schedule_sha256"]
    assert common.digest(common.FIXTURE) == cfg["queries_sha256"]
    {"build": build, "proof": preflight, "measure": measure}[args.action](args, cfg)

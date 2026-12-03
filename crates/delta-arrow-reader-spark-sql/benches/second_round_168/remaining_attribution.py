"""Compare complete typed function outputs and measure ordinary and observed releases."""

import argparse
import gzip
import json
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import remaining_profile
import extrema_group_b as base
from native import archive, call, check_host, emit, session

BENCHES = base.BENCHES
MODES = ("native", "spark-off", "spark-on")


def check(args, cfg, builds):
    reference_file = BENCHES / cfg["reference"]
    assert base.build.digest(reference_file) == cfg["reference_sha256"]
    with gzip.open(reference_file) as stream:
        references = {r["id"]: r["final"]["outcomes"] for line in stream
                      if (r := json.loads(line))["id"] in cfg["cases"]}
    checks, excluded = [], set()
    args.output.mkdir()
    for case in cfg["cases"]:
        for role in builds:
            with TemporaryDirectory(dir=args.output) as temp:
                work = Path(temp) / "check"
                status, records = call(getattr(args, role) / "functions",
                                       ["preflight", args.manifest, case, work / "plans"], work, 300)
                assert status == "ok" and len(records) == 1
                for mode in MODES:
                    outcome, = [x for x in records[0]["results"] if x["configuration"] == mode]
                    ref = references[case][mode]
                    entry = dict(case=case, mode=mode, build=role, status=outcome["status"], equal=False,
                                 expected_digest=ref["rows_sha256"], expected_types=ref["types"])
                    if outcome["status"] == "ok":
                        actual = base.build.digest(work / "plans" / (mode + ".rows.json"))
                        plan = (work / "plans" / (mode + ".plan")).read_text()
                        assert not any(path in plan for path in ("/Users/", "/private/tmp/", "/home/"))
                        entry.update(rows=outcome["rows"], types=outcome["types"], digest=actual, plan=plan,
                                     equal=actual == ref["rows_sha256"] and outcome["types"] == ref["types"]
                                     and outcome["rows"] == ref["rows"] == cfg["output_rows"][case]
                                     and outcome["source_guard_rows"] == records[0]["input_rows"] == ref["input_rows"] == 1_000_000)
                    if not entry["equal"]:
                        excluded.add(case)
                    checks.append(entry)
    base.cells.write(args.output / "proof.json", dict(protocol_sha256=base.build.digest(args.protocol),
                     builds=builds, checks=checks, excluded=sorted(excluded)))


def measure(args, cfg, builds):
    proof = base.cells.read(args.proof)
    assert proof["protocol_sha256"] == base.build.digest(args.protocol) and proof["builds"] == builds
    cases = [case for case in cfg["cases"] if case not in proof["excluded"]]
    roots = ((args.output, "SESSION"), (BENCHES, "BENCHES"), (Path.home(), "LOCAL_ROOT"))
    deadline = time.monotonic() + cfg["session_seconds"]
    args.output.mkdir()
    with session(args.protocol) as host, archive(args.output / "samples.jsonl.gz") as raw:
        emit(raw, dict(kind="session", **host, builds=builds, phases=cfg["phases"],
                       proof_sha256=base.build.digest(args.proof)), roots)
        for block in range(1, cfg["blocks"] + 1):
            stride = 1 if block % 2 else -1
            for case in cases[::stride]:
                for mode in MODES[::stride]:
                    cell = dict(suite="functions", id=case, configuration=mode, function_manifest=cfg["manifest"],
                                process_timeout_seconds=cfg["process_seconds"])
                    for arm in ("ordinary-a", "observed-a", "ordinary-b", "observed-b")[::stride]:
                        check_host()
                        role = arm.split("-")[0]
                        dest = args.output / str(block) / case / mode / arm
                        status, rows = base.cells.process(getattr(args, role), cell, cfg["samples"], dest, {}, deadline, block)
                        phases = []
                        if role == "observed":
                            phases = [json.loads(line.removeprefix("residual-phases ")) for line in (dest / "stderr.log").read_text().splitlines()
                                      if line.startswith("residual-phases ")]
                        emit(raw, dict(kind="process", block=block, cell=cell, arm=arm,
                                       status=status, records=rows, phase_snapshots=phases), roots)
                        assert status == "ok"
                        _, retained = base.cells.function_samples("functions", rows, cell, cfg["samples"])
                        assert all(s["output_rows"] == cfg["output_rows"][case] and s["input_rows"] == 1_000_000 for s in retained)
                        if role == "observed":
                            assert len(phases) == cfg["samples"] + 1
                            assert all(len(trace) == len(cfg["phases"]) for trace in phases)
            print(f"Function attribution block {block}/{cfg['blocks']}", flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("check", "measure"))
    for arg in ("protocol", "ordinary", "observed", "proof", "output"):
        cli.add_argument(arg, type=lambda s: Path(s).resolve())
    args = cli.parse_args()
    cfg = base.cells.read(args.protocol)
    args.manifest = BENCHES / cfg["manifest"]
    assert base.build.digest(args.manifest) == cfg["manifest_sha256"]
    assert cfg["blocks"] == 9 and cfg["samples"] == base.cells.read(base.frozen.SCHEDULE)["samples"]["functions"]
    assert cfg["phases"] == list(remaining_profile.PHASES)
    builds = {role: base.source_receipt(getattr(args, role)) for role in ("ordinary", "observed")}
    assert builds["ordinary"]["source"] == cfg["ordinary"] and builds["observed"]["source"] == cfg["source"]
    assert builds["ordinary"]["role"] == "ordinary" and builds["ordinary"]["extrema_driver"] == base.build.digest(Path(base.__file__))
    assert builds["observed"]["profile_sha256"] == base.build.digest(Path(remaining_profile.__file__))
    if args.action == "check":
        check(args, cfg, builds)
    else:
        measure(args, cfg, builds)

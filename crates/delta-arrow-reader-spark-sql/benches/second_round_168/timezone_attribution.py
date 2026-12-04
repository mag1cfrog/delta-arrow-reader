"""Compare the nine time-zone statements and clock their query and projection paths."""

import argparse
import gzip
import json
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
import extrema_group_b as base
import timezone_profile
from native import archive, call, check_host, emit, session

BENCHES = base.BENCHES
MODES = ("native", "spark-off", "spark-on")


def check(args, cfg, builds):
    reference = BENCHES / cfg["reference"]
    assert base.build.digest(reference) == cfg["reference_sha256"]
    with gzip.open(reference) as stream:
        refs = {r["id"]: r["final"] for line in stream if (r := json.loads(line))["id"] in cfg["cases"]}
    checks, excluded = [], set()
    args.output.mkdir()
    for case, modes in list(cfg["cases"].items()) + [(cfg["projection_case"], MODES)]:
        projection = case == cfg["projection_case"]
        ref = refs["scalar.datetime.from_utc_timestamp" if projection else case]
        for role in builds:
            with TemporaryDirectory(dir=args.output) as temp:
                work = Path(temp) / "query"
                status, records = call(getattr(args, role) / "functions",
                                       ["preflight", args.manifest, case, work / "plans"], work, 300)
                if status != "ok" or len(records) != 1:
                    excluded.update(cfg["cases"] if projection else (case,))
                    checks.append(dict(case=case, role=role, status=status, equal=False))
                    continue
                record = records[0]
                outcomes = {v["configuration"]: v for v in record["results"]}
                projections = {v["configuration"]: v for v in record["baselines"]}
                for mode in modes:
                    old = ref["outcomes"][mode]
                    result = outcomes.get(mode, {})
                    item = dict(case=case, role=role, configuration=mode, status=result.get("status", "missing"),
                                reference_rows=old["rows"], reference_types=old["types"],
                                reference_sha256=old["rows_sha256"], equal=False)
                    if result.get("status") == "ok":
                        output = base.build.digest(work / "plans" / (mode + ".rows.json"))
                        plan = (work / "plans" / (mode + ".plan")).read_text()
                        plain = (work / "plans" / ("projection-" + mode + ".plan")).read_text()
                        assert not any(path in plan + plain for path in ("/Users/", "/private/tmp/", "/home/"))
                        equal = (output == old["rows_sha256"] and result["types"] == old["types"] and
                                 record["input_rows"] == result["source_guard_rows"] == result["rows"] == old["rows"] == 1_000_000
                                 and projections.get(mode) == ref["projections"][mode])
                        item.update(rows=result["rows"], types=result["types"], sha256=output, plan=plan,
                                    projection=projections.get(mode), projection_plan=plain, equal=equal)
                    if not item["equal"]:
                        excluded.update(cfg["cases"] if projection else (case,))
                    checks.append(item)
    base.cells.write(args.output / "proof.json", dict(protocol_sha256=base.build.digest(args.protocol),
                     builds=builds, checks=checks, excluded=sorted(excluded)))


def measure(args, cfg, builds):
    proof = base.cells.read(args.proof)
    assert proof["protocol_sha256"] == base.build.digest(args.protocol) and proof["builds"] == builds
    selected = [(case, mode) for case, modes in cfg["cases"].items() if case not in proof["excluded"] for mode in modes]
    roots = ((args.output, "SESSION"), (BENCHES, "BENCHES"), (Path.home(), "LOCAL_ROOT"))
    args.output.mkdir()
    deadline = time.monotonic() + cfg["session_seconds"]
    with session(args.protocol) as host, archive(args.output / "samples.jsonl.gz") as raw:
        emit(raw, dict(kind="session", **host, builds=builds, phases=cfg["phases"],
                       proof_sha256=base.build.digest(args.proof)), roots)
        for block in range(1, cfg["blocks"] + 1):
            order = 1 if block % 2 else -1
            for case, mode in selected[::order]:
                cell = dict(suite="functions", id=case, configuration=mode, function_manifest=cfg["manifest"],
                            process_timeout_seconds=cfg["process_seconds"])
                for arm in ("ordinary-a", "observed-a", "ordinary-b", "observed-b")[::order]:
                    check_host()
                    role = arm.split("-")[0]
                    dest = args.output / str(block) / case / mode / arm
                    status, rows = base.cells.process(getattr(args, role), cell, cfg["samples"], dest, {}, deadline, block)
                    traces = {}
                    if role == "observed":
                        lines = (dest / "stderr.log").read_text().splitlines()
                        for label in ("physical", "baseline"):
                            prefix = "timezone-" + label + " "
                            traces[label] = [json.loads(line[len(prefix):]) for line in lines if line.startswith(prefix)]
                    emit(raw, dict(kind="process", block=block, cell=cell, arm=arm, status=status,
                                   records=rows, phases=traces), roots)
                    assert status == "ok"
                    _, samples = base.cells.function_samples("functions", rows, cell, cfg["samples"])
                    assert all(s["output_rows"] == s["input_rows"] == 1_000_000 for s in samples)
                    for snapshots in traces.values():
                        assert len(snapshots) == cfg["samples"] + 1
                        assert all(len(snapshot) == len(cfg["phases"]) for snapshot in snapshots)
            print(f"Time-zone attribution block {block}/{cfg['blocks']}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "measure"))
    for name in ("protocol", "ordinary", "observed", "proof", "output"):
        parser.add_argument(name, type=lambda s: Path(s).resolve())
    args = parser.parse_args()
    cfg = base.cells.read(args.protocol)
    args.manifest = BENCHES / cfg["manifest"]
    assert base.build.digest(args.manifest) == cfg["manifest_sha256"]
    assert cfg["blocks"] == 9 and cfg["samples"] == base.cells.read(base.frozen.SCHEDULE)["samples"]["functions"]
    assert cfg["phases"] == list(timezone_profile.PHASES)
    builds = {role: base.source_receipt(getattr(args, role)) for role in ("ordinary", "observed")}
    assert builds["ordinary"]["source"] == cfg["ordinary"] and builds["observed"]["source"] == cfg["source"]
    assert builds["observed"]["profile_sha256"] == base.build.digest(Path(timezone_profile.__file__))
    (check if args.action == "check" else measure)(args, cfg, builds)

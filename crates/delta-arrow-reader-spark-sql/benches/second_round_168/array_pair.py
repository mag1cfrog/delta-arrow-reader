"""Verify every output, then compare ordinary macOS releases on the selected array statements."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

import extrema_group_b as base
from native import archive, call, check_host, emit, paired, session

MODES = ("native", "spark-off", "spark-on")


def preflight(args, cfg, builds):
    args.output.mkdir()
    refs = base.cells.read(base.BENCHES / cfg["references"])
    assert base.build.digest(base.BENCHES / cfg["references"]) == cfg["references_sha256"]
    checks, excluded = [], set()
    for case in cfg["cases"]:
        for role in builds:
            with TemporaryDirectory(dir=args.output) as temp:
                work = Path(temp) / "check"
                status, records = call(getattr(args, role) / "functions",
                                       ["preflight", args.manifest, case, work / "plans"], work, 300)
                assert status == "ok" and len(records) == 1
                for mode in MODES:
                    row, = [r for r in records[0]["results"] if r["configuration"] == mode]
                    expected = refs[case][mode]
                    item = dict(case=case, mode=mode, build=role, status=row["status"], expected=expected, equal=False)
                    if row["status"] == "ok":
                        actual = base.build.digest(work / "plans" / (mode + ".rows.json"))
                        plan = (work / "plans" / (mode + ".plan")).read_text()
                        assert all(s not in plan for s in ("/Users/", "/home/", "/private/tmp/"))
                        item.update(digest=actual, types=row["types"], rows=row["rows"], plan=plan,
                                    equal=expected["rows_sha256"] == actual and row["types"] == expected["types"]
                                    and row["rows"] == row["source_guard_rows"] == records[0]["input_rows"] == 1_000_000)
                    if not item["equal"]:
                        excluded.add(case)
                    checks.append(item)
    base.cells.write(args.output / "proof.json", dict(protocol_sha256=base.build.digest(args.protocol),
                     builds=builds, checks=checks, excluded=sorted(excluded)))


def measure(args, cfg, builds):
    proof = base.cells.read(args.proof)
    assert proof["builds"] == builds and proof["protocol_sha256"] == base.build.digest(args.protocol)
    cases = [case for case in cfg["cases"] if case not in proof["excluded"]]
    args.output.mkdir()
    roots = ((args.output, "SESSION"), (base.BENCHES, "BENCHES"), (Path.home(), "LOCAL_ROOT"))
    deadline = time.monotonic() + cfg["session_seconds"]
    values = {}
    with session(args.protocol) as host, archive(args.output / "samples.jsonl.gz") as raw:
        emit(raw, dict(kind="session", **host, builds=builds, proof_sha256=base.build.digest(args.proof)), roots)
        for block in range(1, cfg["blocks"] + 1):
            stride = 1 if block % 2 else -1
            for case in cases[::stride]:
                for mode in MODES[::stride]:
                    cell = dict(suite="functions", id=case, configuration=mode, function_manifest=cfg["manifest"],
                                process_timeout_seconds=cfg["process_seconds"])
                    series = values.setdefault(case + "/" + mode, {})
                    for arm in ("before", "after", "a", "b")[::stride]:
                        check_host()
                        release = args.after if arm == "after" else args.before
                        dest = args.output / str(block) / case / mode / arm
                        status, records = base.cells.process(release, cell, cfg["samples"], dest, {}, deadline, block)
                        emit(raw, dict(kind="process", block=block, cell=cell, arm=arm, status=status, records=records), roots)
                        assert status == "ok"
                        _, samples = base.cells.function_samples("functions", records, cell, cfg["samples"])
                        assert all(s["input_rows"] == s["output_rows"] == 1_000_000 for s in samples)
                        series.setdefault(arm, []).append(base.cells.metric(cell, records, cfg["samples"]))
            print(f"Array comparison block {block}/{cfg['blocks']}", flush=True)
    base.cells.write(args.output / "comparisons.json", {k: paired(arms, cfg["blocks"]) for k, arms in values.items()})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("preflight", "measure"))
    for name in ("protocol", "before", "after", "proof", "output"):
        cli.add_argument(name, type=lambda s: Path(s).resolve())
    args = cli.parse_args()
    cfg = base.cells.read(args.protocol)
    args.manifest = base.BENCHES / cfg["manifest"]
    assert base.build.digest(args.manifest) == cfg["manifest_sha256"]
    assert cfg["blocks"] == 9 and cfg["samples"] == base.cells.read(base.frozen.SCHEDULE)["samples"]["functions"]
    builds = {name: base.source_receipt(getattr(args, name)) for name in ("before", "after")}
    for role, receipt in builds.items():
        assert receipt["source"] == cfg[role] and receipt["role"] == "ordinary"
        assert receipt["extrema_driver"] == base.build.digest(Path(base.__file__))
    if args.action == "preflight":
        preflight(args, cfg, builds)
    else:
        measure(args, cfg, builds)

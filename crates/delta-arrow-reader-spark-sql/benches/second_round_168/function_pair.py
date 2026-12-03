"""Verify typed results and time paired native macOS releases on the listed cells."""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory
import time

import extrema_group_b as base
from native import archive, call, check_host, emit, paired, session


def preflight(args, cfg, builds):
    refs_path = base.BENCHES / cfg["references"]
    assert base.build.digest(refs_path) == cfg["references_sha256"]
    refs = base.cells.read(refs_path)
    args.output.mkdir()
    checks, excluded = [], set()
    for case, modes in cfg["modes"].items():
        for role in builds:
            with TemporaryDirectory(dir=args.output) as temporary:
                work = Path(temporary) / "proof"
                status, records = call(
                    getattr(args, role) / "functions", ["preflight", args.manifest, case, work / "plans"], work, 300
                )
                assert status == "ok" and len(records) == 1
                record = records[0]
                for mode in modes:
                    result, = [row for row in record["results"] if row["configuration"] == mode]
                    reference = refs[case][mode]
                    check = dict(case=case, build=role, mode=mode, status=result["status"], expected=reference, equal=False)
                    if result["status"] == "ok":
                        actual = base.build.digest(work / "plans" / (mode + ".rows.json"))
                        physical = (work / "plans" / (mode + ".plan")).read_text()
                        assert all(s not in physical for s in ("/Users/", "/home/", "/private/tmp/"))
                        check.update(digest=actual, types=result["types"], rows=result["rows"], plan=physical,
                                     equal=(result["rows"] == reference["rows"] and actual == reference["rows_sha256"]
                                            and result["types"] == reference["types"]
                                            and record["input_rows"] == result["source_guard_rows"] == 1_000_000))
                    if not check["equal"]:
                        excluded.add(case)
                    checks.append(check)
    base.cells.write(args.proof, dict(protocol_sha256=base.build.digest(args.protocol), builds=builds,
                                      checks=checks, excluded=sorted(excluded)))


def measure(args, cfg, builds):
    proof = base.cells.read(args.proof)
    assert proof["protocol_sha256"] == base.build.digest(args.protocol) and proof["builds"] == builds
    cells = [(case, mode) for case, modes in cfg["modes"].items() if case not in proof["excluded"] for mode in modes]
    expected = {(row["case"], row["mode"]): row["rows"] for row in proof["checks"] if row["equal"]}
    assert cells
    args.output.mkdir()
    roots = ((args.output, "SESSION"), (base.BENCHES, "BENCHES"), (Path.home(), "LOCAL_ROOT"))
    values = {}
    limit = time.monotonic() + cfg["session_seconds"]
    with session(args.protocol) as host, archive(args.output / "samples.jsonl.gz") as raw:
        emit(raw, dict(kind="session", **host, builds=builds, proof_sha256=base.build.digest(args.proof)), roots)
        for block in range(1, cfg["blocks"] + 1):
            stride = 1 if block % 2 else -1
            for case, mode in cells[::stride]:
                cell = dict(suite="functions", id=case, configuration=mode, function_manifest=cfg["manifest"],
                            process_timeout_seconds=cfg["process_seconds"])
                series = values.setdefault(case + "/" + mode, {})
                for arm in ("before", "after", "a", "b")[::stride]:
                    check_host()
                    dest = args.output / str(block) / case / mode / arm
                    release = args.after if arm == "after" else args.before
                    status, records = base.cells.process(release, cell, cfg["samples"], dest, {}, limit, block)
                    emit(raw, dict(kind="process", block=block, cell=cell, arm=arm, status=status, records=records), roots)
                    assert status == "ok"
                    _, retained = base.cells.function_samples("functions", records, cell, cfg["samples"])
                    assert all(s["input_rows"] == 1_000_000 and s["output_rows"] == expected[case, mode] for s in retained)
                    series.setdefault(arm, []).append(base.cells.metric(cell, records, cfg["samples"]))
            print(f"Completed block {block}/{cfg['blocks']}", flush=True)
    base.cells.write(args.output / "comparisons.json", {key: paired(arms, cfg["blocks"]) for key, arms in values.items()})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("preflight", "measure"))
    for name in ("protocol", "before", "after", "proof", "output"):
        cli.add_argument(name, type=lambda value: Path(value).resolve())
    args = cli.parse_args()
    cfg = base.cells.read(args.protocol)
    args.manifest = base.BENCHES / cfg["manifest"]
    assert base.build.digest(args.manifest) == cfg["manifest_sha256"]
    assert cfg["blocks"] == 9 and cfg["samples"] == base.cells.read(base.frozen.SCHEDULE)["samples"]["functions"]
    builds = {role: base.source_receipt(getattr(args, role)) for role in ("before", "after")}
    for role, receipt in builds.items():
        assert receipt["source"] == cfg[role] and receipt["role"] == "ordinary"
        assert receipt["extrema_driver"] == base.build.digest(Path(base.__file__))
    if args.action == "preflight":
        preflight(args, cfg, builds)
    else:
        measure(args, cfg, builds)

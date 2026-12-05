"""Compare frozen SF1 DATE statements and retain the complete paired samples."""
import argparse
import gzip
import json
from pathlib import Path
import sys
import time

sys.dont_write_bytecode = True
from string_session import BENCHES, archive, build, cells, check_host, emit, legacy_runner, read_export, session


def preflight(args, cfg, builds):
    args.output.mkdir()
    deadline = time.monotonic() + cfg["preflight_seconds"]
    with gzip.open(BENCHES / cfg["reference"], "rt") as f:
        old = json.load(f)["observed"]["candidate"]
    checks = []
    excluded = set()
    with legacy_runner("execution/run.py") as helper:
        for cell in cfg["cells"]:
            name = "/".join((cell["suite"], cell["id"], cell["configuration"]))
            reference = args.reference / "candidate" / name / "result.arrow"
            expected = old[name]
            assert build.digest(reference) == expected["ipc_sha256"]
            for role, release in (("before", args.before), ("after", args.after)):
                work = args.output / role / name
                binary = release / "execution"
                row = read_export(binary, [*cells.PREFIX[cell["suite"]], "preflight",
                                  args.fixture / "delta-snapshot", work, cell["configuration"], cell["id"]], work, deadline)
                ipc = Path(row["ipc_path"])
                assert ipc.resolve().is_relative_to(work.resolve())
                result = read_export(binary, ["compare", reference, ipc], work / "compare", deadline)
                helper["require_same_source_io"](row["source_io"], expected["source_io"])
                equal = result["equal"] and result["rows_compared"] == cell["expected_rows"] == row["rows"]
                equal &= all(row[k] == expected[k] for k in ("arrow_types","sql_schema","output_partitions"))
                if not equal:
                    excluded.add((cell["suite"],cell["id"]))
                checks.append(dict(label=name, role=role, equal=equal, rows=row["rows"], types=row["arrow_types"],
                              schema=row["sql_schema"], partitions=row["output_partitions"],
                              expected=expected["ipc_sha256"], observed=build.digest(ipc),
                              source_bytes=row["source_io"]["source_bytes_received"],
                              source_files=row["source_io"]["source_file_count"]))
                ipc.unlink()
    cells.write(args.output / "proof.json", dict(checks=checks, builds=builds, excluded=sorted(excluded),
                protocol_sha256=build.digest(args.protocol)))


def measure(args, cfg, builds):
    proof = cells.read(args.proof)
    assert proof["protocol_sha256"] == build.digest(args.protocol) and proof["builds"] == builds
    admitted = [c for c in cfg["cells"] if [c["suite"],c["id"]] not in proof["excluded"]]
    args.output.mkdir()
    limit = time.monotonic() + cfg["session_seconds"]
    roots = ((args.output, "SESSION"), (args.fixture, "FIXTURE"), (BENCHES, "BENCHES"), (Path.home(), "LOCAL_ROOT"))
    with session(args.protocol) as host, archive(args.output / "samples.jsonl.gz") as raw:
        emit(raw, dict(kind="session", **host, builds=builds, protocol_sha256=build.digest(args.protocol),
                       proof_sha256=build.digest(args.proof), excluded=proof["excluded"]), roots)
        for block in range(1, cfg["blocks"] + 1):
            order = 1 if block % 2 else -1
            for cell in admitted[::order]:
                for arm in cfg["arms"][::order]:
                    check_host()
                    role = "after" if arm in ("after","observed-a","observed-b") else "before"
                    work = args.output / str(block) / cell["suite"] / cell["id"] / cell["configuration"] / arm
                    status, records = cells.process(getattr(args, role), cell, cfg["samples"], work,
                                      {"snapshot": args.fixture / "delta-snapshot"}, limit, block)
                    emit(raw, dict(kind="process", block=block, cell=cell, arm=arm, status=status, records=records), roots)
                    assert status == "ok"
                    cells.metric(cell, records, cfg["samples"])
                    assert all(x["rows"] == cell["expected_rows"] for x in records[0]["samples"])
            print(f"SF1 DATE block {block}/{cfg['blocks']}", flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("preflight","measure"))
    for name in ("protocol","before","after","fixture","reference","proof","output"):
        cli.add_argument(name, type=lambda p: Path(p).resolve())
    args = cli.parse_args()
    cfg = cells.read(args.protocol)
    assert args.protocol.read_text().strip() == build.git(BENCHES, "show", f"HEAD:{args.protocol.relative_to(BENCHES.parents[2])}")
    assert build.digest(args.fixture / "fixture-proof.json") == cfg["fixture_sha256"]
    assert build.digest(BENCHES / cfg["reference"]) == cfg["reference_sha256"]
    assert cfg["blocks"] == cfg["samples"] == 9
    for f, digest in cfg["inputs"].items():
        assert build.digest(BENCHES / f) == digest
    builds = {role: cells.read(getattr(args, role) / "receipt.json") for role in ("before","after")}
    for role, receipt in builds.items():
        assert cfg[role] == receipt["source"] and receipt["profile"] == "release"
        assert build.digest(getattr(args, role) / "execution") == receipt["binaries"]["execution"]
    if cfg.get("observer"):
        assert builds["after"]["observer"] == cfg["observer"]
    (preflight if args.action == "preflight" else measure)(args, cfg, builds)

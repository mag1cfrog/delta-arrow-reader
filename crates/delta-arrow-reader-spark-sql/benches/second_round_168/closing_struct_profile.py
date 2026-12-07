"""Compare ordinary and observed struct planning on the two closing products."""
import argparse
import gzip
import json
from pathlib import Path
import sys
import time
from types import SimpleNamespace

sys.dont_write_bytecode = True
import planning_group_b as group
from native import archive, check_host, emit, session

CASE = "paired/struct_access"
MODES = ("spark-off", "native-configured")
ARMS = (("original", "before"), ("final", "after"), ("final", "a"), ("final", "b"))


def releases(roots, cfg):
    result = {}
    for role, source in cfg["versions"].items():
        result[role] = {}
        for build in ("canonical", "profile"):
            directory = Path(roots[role][build])
            receipt = group.source_receipt(directory)
            assert receipt["source"] == source and receipt["profile"] == "release"
            for binary in ("planning", group.SUITE):
                assert receipt["binaries"][binary] == group.digest(directory / binary)
            if build == "profile":
                assert receipt["observer_sha256"] == group.digest(Path(group.observer.__file__))
            result[role][build] = receipt
    return result


def prove(protocol, cfg, roots, builds, dest):
    dest.mkdir()
    for role in cfg["versions"]:
        args = SimpleNamespace(protocol=protocol, canonical=Path(roots[role]["canonical"]),
                               profile=Path(roots[role]["profile"]), output=dest / role)
        group.preflight(args, cfg, builds[role])
    proofs = {role: group.cells.read(dest / role / "proof.json") for role in cfg["versions"]}
    return {"protocol_sha256": group.digest(protocol), "builds": builds, "proofs": proofs}


def measure(protocol, cfg, roots, proof_file, output, builds):
    proof = group.cells.read(proof_file)
    assert proof["protocol_sha256"] == group.digest(protocol) and builds == proof["builds"]
    assert all(not p["excluded"] for p in proof["proofs"].values())
    visits = [(mode, kind, source, arm) for mode in MODES for kind in ("canonical", "profile") for source, arm in ARMS]
    with session(protocol) as binding:
        output.mkdir()
        with archive(output / "samples.jsonl.gz") as raw:
            mapping = ((output, "SESSION"), (Path.home(), "LOCAL_ROOT"))
            emit(raw, dict(kind="session", **binding, releases=builds, protocol_sha256=group.digest(protocol),
                           proof_sha256=group.digest(proof_file)), mapping)
            deadline = time.monotonic() + cfg["max_seconds"]
            for block in range(1, 10):
                for mode, kind, role, arm in (visits if block % 2 else reversed(visits)):
                    check_host()
                    cell = {"suite": group.SUITE, "id": CASE, "configuration": mode,
                            "label": f"{group.SUITE}/{CASE}/{mode}", "process_timeout_seconds": 120}
                    fixture = proof_file.parent / role / "delta"
                    target = output / str(block) / mode / kind / arm
                    status, records = group.cells.process(Path(roots[role][kind]), cell, 9, target,
                                                           {"planning_delta": fixture}, deadline, block)
                    emit(raw, dict(kind="process", block=block, build=kind, source=role, arm=arm,
                                   cell=cell, status=status, records=records), mapping)
                    assert status == "ok" and len(records) == 1
                    row = records[0]
                    assert row["id"] == CASE and row["configuration"] == mode
                    assert all(len(row[name]) == 9 for name in ("physical_ns", "logical_ns", "total_ns", "events"))
                print(f"Planning attribution block {block}/9", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["preflight", "measure"])
    for name in ("protocol", "binding", "proof", "output"):
        parser.add_argument(name, type=lambda value: Path(value).resolve())
    args = parser.parse_args()
    cfg = group.cells.read(args.protocol)
    roots = group.cells.read(args.binding)
    builds = releases(roots, cfg)
    if args.action == "preflight":
        assert args.proof.parent == args.output
        group.cells.write(args.proof, prove(args.protocol, cfg, roots, builds, args.output))
    else:
        measure(args.protocol, cfg, roots, args.proof, args.output, builds)


if __name__ == "__main__":
    main()

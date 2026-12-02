"""Attribute the six group B planning gaps on the native macOS release."""

import argparse
import gzip
import hashlib
import json
from pathlib import Path
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
BENCHES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHES / "macos_rounds"))
import planning_observer as observer
from planning import MODES, SUITE, cells
from build import digest
from native import archive, call, check_host, emit, session
from run import source_receipt


def build_profile(args):
    # Build the complete-result exporter with the same observer as the clocked driver.
    original = observer.mac_build.build

    def both(source, worktree, target, output, targets):
        assert targets == (SUITE,)
        original(source, worktree, target, output, ("planning", SUITE))

    with patch.object(observer.mac_build, "build", both):
        observer.build(args.source, args.worktree, args.target, args.output)


def releases(args, protocol):
    builds = {name: source_receipt(getattr(args, name)) for name in ("canonical", "profile")}
    assert all(receipt["source"] == protocol["staging"] for receipt in builds.values())
    assert all(set(receipt["binaries"]) == {"planning", SUITE} for receipt in builds.values())
    assert builds["profile"]["observer_sha256"] == digest(Path(observer.__file__))
    return builds


def preflight(args, protocol, builds):
    # Checks all 678 plan traces before releasing individual statements for timing.
    args.binaries = args.profile
    observer.preflight(args, builds["canonical"], builds["profile"])
    path = args.output / "proof.json"
    proof = cells.read(path)
    reference = BENCHES / "reports/closing-168-macos-statement-proof.json.gz"
    assert digest(reference) == protocol["reference_sha256"]
    with gzip.open(reference, "rt") as stream:
        frozen = json.load(stream)["planning"]
    excluded = {}
    checks = []
    for case in protocol["statements"]:
        for role in builds:
            status, rows = call(getattr(args, role) / "planning",
                                ["preflight", args.output / "delta", case],
                                args.output / "results" / role / case, 180)
            assert status == "ok" and {r["configuration"] for r in rows} == set(MODES)
            for row in rows:
                mode = row["configuration"]
                result = row["result"]
                encoded = json.dumps([result["schema"], result["arrow_types"], result["rows"]],
                                     sort_keys=True, separators=(",", ":")).encode()
                actual = hashlib.sha256(encoded).hexdigest()
                expected = frozen[f"{SUITE}/{case}/{mode}"]["final"]
                checks.append({"id": case, "role": role, "configuration": mode,
                               "sha256": actual, "reference": expected, "rows": len(result["rows"]),
                               "matches_native": row["matches"], "extra_delta_io": row["extra_delta_io"]})
                if actual != expected or not row["matches"] or row["extra_delta_io"]:
                    excluded[case] = "Result, executed type, or scan differs from its reference."
    proof.update(checks=checks, excluded=excluded)
    cells.write(path, proof)


def measure(args, protocol, builds):
    proof = cells.read(args.proof)
    assert builds == {"canonical": proof["canonical"], "profile": proof["observed"]}
    assert proof["protocol_sha256"] == digest(args.protocol)
    assert digest(observer.planning.NOISE) == protocol["schedule_sha256"]
    assert digest(observer.planning.QUERIES) == protocol["queries_sha256"]
    specs = [s for s in observer.planning.manifest(protocol) if s["id"] not in proof["excluded"]]
    assert protocol["samples_per_process"] == cells.read(observer.planning.NOISE)["samples"][SUITE] == 9
    assert protocol["blocks"] == cells.read(observer.planning.NOISE)["blocks"] == 9
    assert len(proof["checks"]) == 2 * len(MODES) * len(protocol["statements"])
    roots = ((args.output, "SESSION"), (BENCHES.parents[2], "REPOSITORY"))
    deadline = time.monotonic() + protocol["max_seconds"]
    with session(args.protocol) as binding:
        args.output.mkdir()
        fixture = args.output / "delta"
        cells.prepare_planning(args.canonical, fixture)
        with archive(args.output / "samples.jsonl.gz") as stream:
            emit(stream, {"kind": "session", **binding, "builds": builds,
                          "proof_sha256": digest(args.proof), "protocol_sha256": digest(args.protocol)}, roots)
            for block in range(1, 10):
                order = 1 if block % 2 else -1
                for spec in specs[::order]:
                    for arm in ("canonical-a", "profile-a", "canonical-b", "profile-b")[::order]:
                        check_host()
                        role = arm.split("-")[0]
                        output = args.output / str(block) / spec["id"] / spec["configuration"] / arm
                        status, records = cells.process(getattr(args, role), spec, 9, output,
                                                        {"planning_delta": fixture}, deadline, block)
                        emit(stream, {"kind": "process", "block": block, "arm": arm, "cell": spec,
                                      "status": status, "records": records}, roots)
                        assert status == "ok" and len(records) == 1
                        row = records[0]
                        assert row["id"] == spec["id"] and row["configuration"] == spec["configuration"]
                        assert all(len(row[k]) == 9 for k in ("events", *observer.planning.PHASES))
                print(f"Planning attribution block {block}/9", flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="action", required=True)
    build = commands.add_parser("build-profile")
    build.add_argument("source")
    resolve = lambda s: Path(s).resolve()
    for arg in ("worktree", "target", "output"):
        build.add_argument(arg, type=resolve)
    for action in ("preflight", "measure"):
        parser = commands.add_parser(action)
        for arg in ("protocol", "canonical", "profile", "output"):
            parser.add_argument(arg, type=resolve)
        if action == "measure":
            parser.add_argument("--proof", required=True, type=resolve)
    args = cli.parse_args()
    if args.action == "build-profile":
        build_profile(args)
    else:
        cfg = cells.read(args.protocol)
        builds = releases(args, cfg)
        if args.action == "preflight":
            preflight(args, cfg, builds)
        else:
            measure(args, cfg, builds)

"""Pair the typed DATE_FORMAT candidate and the shared FROM_UNIXTIME control."""

import argparse
from collections import defaultdict
from pathlib import Path
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import paired_restricted_1516 as pair

frozen = pair.frozen
TARGET = "scalar.datetime.date_format"
CONTROL = "scalar.datetime.from_unixtime"
CELLS = {TARGET: ["spark-off", "spark-on"], CONTROL: list(frozen.MODES)}


def preflight(args, protocol, releases):
    args.output.mkdir()
    deadline = time.monotonic() + protocol["preflight_seconds"]
    observations = {}
    excluded = {}
    for case in CELLS:
        outcomes = {
            role: pair.verify_results(release / "functions", pair.FULL, case, "full",
                                      args.output / role, deadline, protocol)
            for role, release in (("staging", args.staging), ("candidate", args.candidate))
        }
        observations[case] = outcomes
        if any("reason" in result for result in outcomes.values()):
            excluded[case] = "preflight failed"
            continue
        old, new = outcomes["staging"], outcomes["candidate"]
        assert old["input_rows"] == new["input_rows"] == old["output_rows"] == new["output_rows"] == 1_000_000
        if any(old["modes"][mode][field] != new["modes"][mode][field]
               for mode in frozen.MODES for field in ("types", "rows_sha256", "plan_sha256")):
            excluded[case] = "cross-release rows, executed types or plans differ"
            continue
        reference = old["modes"]["native"]
        match = all(old["modes"][mode][field] == reference[field]
                    for mode in frozen.MODES[1:] for field in ("types", "rows_sha256"))
        if match != (case == CONTROL):
            excluded[case] = "unexpected native comparison status"
    proof = {
        "protocol_sha256": frozen.mac_build.digest(args.protocol), "releases": releases,
        "observations": observations, "excluded": excluded,
    }
    frozen.cells.write(args.output / "proof.json", frozen.safe_record(proof, pair.roots(args)))


def measure(args, protocol, releases):
    proof = frozen.cells.read(args.proof)
    assert proof["protocol_sha256"] == frozen.mac_build.digest(args.protocol)
    assert proof["releases"] == releases
    cells = [(case, mode) for case, modes in CELLS.items() if case not in proof["excluded"] for mode in modes]
    assert cells
    tracks = defaultdict(lambda: defaultdict(list))
    failures = {}
    blocks, samples = protocol["blocks"], protocol["samples"]
    with frozen.session(args.protocol) as binding, patch.object(frozen, "MANIFEST", pair.FULL):
        args.output.mkdir()
        deadline = time.monotonic() + protocol["max_seconds"]
        with frozen.archive(args.output / "samples.jsonl.gz") as stream:
            frozen.emit(stream, {"kind": "session", **binding, "releases": releases, "cells": cells,
                                 "protocol_sha256": frozen.mac_build.digest(args.protocol),
                                 "proof_sha256": frozen.mac_build.digest(args.proof),
                                 "excluded": proof["excluded"]})
            for block in range(1, blocks + 1):
                order = 1 if block % 2 else -1
                for case, mode in cells[::order]:
                    key = f"{case}/{mode}"
                    if key in failures:
                        continue
                    old = proof["observations"][case]["staging"]
                    expected = {"input_rows": old["input_rows"], "output_rows": old["output_rows"],
                                "types": old["modes"][mode]["types"]}
                    for arm in pair.ARMS[::order]:
                        binary = (args.candidate if arm == "after" else args.staging) / "functions"
                        work = args.output / f"{block:02}" / case / mode / arm
                        frozen.check_host()
                        try:
                            status, value, records = frozen.process(
                                binary, case, mode, work, expected, samples, deadline, protocol["process_seconds"],
                            )
                        except TimeoutError:
                            status, value, records = "schedule_timeout", None, []
                        frozen.emit(stream, {"kind": "process", "block": block, "case": case,
                                             "configuration": mode, "arm": arm, "status": status,
                                             "records": records}, pair.roots(args))
                        if status != "ok":
                            failures[key] = {"status": "untimable", "reason": status, "block": block, "arm": arm}
                            break
                        tracks[key][arm].append(value)
                print(f"typed DATE_FORMAT and control: block {block}/{blocks}", flush=True)
    result = {
        key: (failures[key] if key in failures else {"status": "ok", **frozen.paired(tracks[key], blocks)})
        for key in (f"{case}/{mode}" for case, mode in cells)
    }
    frozen.cells.write(args.output / "comparisons.json", result)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest="action", required=True)
    for action, names in (("preflight", ("staging", "candidate")), ("measure", ("staging", "candidate", "proof"))):
        parser = sub.add_parser(action)
        for name in ("protocol", *names, "output"):
            parser.add_argument(name, type=lambda value: Path(value).resolve())
    args = cli.parse_args()
    assert not args.output.is_relative_to(frozen.REPO)
    assert frozen.mac_build.git(frozen.REPO, "show", f"HEAD:{args.protocol.relative_to(frozen.REPO)}") == args.protocol.read_text().strip()
    protocol = frozen.cells.read(args.protocol)
    assert protocol["full_manifest_sha256"] == frozen.mac_build.digest(pair.FULL)
    assert protocol["schedule_sha256"] == frozen.mac_build.digest(frozen.SCHEDULE)
    assert protocol["blocks"] == 9 and protocol["samples"] == frozen.cells.read(frozen.SCHEDULE)["samples"]["functions"]
    assert list(protocol["cells"].items()) == list(CELLS.items())
    releases = pair.release_receipts(args, protocol)
    assert releases["staging"]["overlays"] == releases["candidate"]["overlays"]
    (preflight if args.action == "preflight" else measure)(args, protocol, releases)


if __name__ == "__main__":
    main()

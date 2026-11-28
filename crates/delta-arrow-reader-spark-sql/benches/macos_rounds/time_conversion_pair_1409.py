"""Pair macOS time conversion builds on the committed #1409 statements."""

import argparse
from collections import defaultdict
from pathlib import Path
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import paired_restricted_1516 as pair

frozen = pair.frozen
MANIFEST = frozen.BENCHES / "time_conversions_1409/manifest.json"


def observe(binary, case, modes, work, deadline, limit):
    status, records = frozen.call(
        binary, ["preflight", MANIFEST, case, work / "plans"], work,
        frozen.bounded_timeout(deadline, limit),
    )
    if status != "ok" or len(records) != 1:
        return {"reason": f"preflight {status}"}
    record, = records
    rows = record["input_rows"]
    outcomes = {row["configuration"]: row for row in record["results"]}
    valid = (
        rows == 1_000_000 and tuple(outcomes) == tuple(modes)
        and len(record["baselines"]) == 3
        and all(row["rows"] == rows for row in record["baselines"])
        and all(row["status"] == "ok" and row["rows"] == rows and row["source_guard_rows"] == rows
                for row in outcomes.values())
    )
    if not valid:
        return {"reason": "input, output or projection guard failed", "results": record["results"]}
    if "native" in outcomes and any(
        outcomes[mode]["types"] != outcomes["native"]["types"]
        or not outcomes[mode]["comparison"]["equal"] for mode in frozen.MODES[1:]
    ):
        return {"reason": "value or executed type differs from native", "results": record["results"]}
    return {
        "input_rows": rows, "output_rows": rows,
        "modes": {mode: {"types": row["types"],
                         "rows_sha256": frozen.mac_build.digest(work / "plans" / f"{mode}.rows.json"),
                         "plan_sha256": frozen.mac_build.digest(work / "plans" / f"{mode}.plan")}
                  for mode, row in outcomes.items()},
    }


def preflight(args, protocol, releases):
    args.output.mkdir()
    deadline = time.monotonic() + protocol["preflight_seconds"]
    observations, excluded = {}, {}
    for case, modes in protocol["cells"].items():
        releases_for_case = {
            role: observe(path / "functions", case, modes, args.output / role / case,
                          deadline, protocol["preflight_process_seconds"])
            for role, path in (("staging", args.staging), ("candidate", args.candidate))
        }
        observations[case] = releases_for_case
        old, new = (releases_for_case[role] for role in ("staging", "candidate"))
        if "reason" in old or "reason" in new:
            excluded[case] = "preflight failed"
        elif any(old["modes"][mode][field] != new["modes"][mode][field]
                 for mode in modes for field in ("types", "rows_sha256")):
            excluded[case] = "cross-release decoded rows or executed types differ"
    proof = {"protocol_sha256": frozen.mac_build.digest(args.protocol), "releases": releases,
             "observations": observations, "excluded": excluded}
    frozen.cells.write(args.output / "proof.json", frozen.safe_record(proof, pair.roots(args)))


def measure(args, protocol, releases):
    proof = frozen.cells.read(args.proof)
    assert proof["protocol_sha256"] == frozen.mac_build.digest(args.protocol)
    assert proof["releases"] == releases
    cells = [(case, mode) for case, modes in protocol["cells"].items()
             if case not in proof["excluded"] for mode in modes]
    assert cells
    tracks = defaultdict(lambda: defaultdict(list))
    failures = {}
    blocks, samples = protocol["blocks"], protocol["samples"]
    with frozen.session(args.protocol) as binding, patch.object(frozen, "MANIFEST", MANIFEST):
        args.output.mkdir()
        deadline = time.monotonic() + protocol["max_seconds"]
        with frozen.archive(args.output / "samples.jsonl.gz") as stream:
            frozen.emit(stream, {"kind": "session", **binding, "releases": releases,
                                 "cells": cells, "protocol_sha256": frozen.mac_build.digest(args.protocol),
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
                        path = args.output / f"{block:02}" / case / mode / arm
                        frozen.check_host()
                        try:
                            status, value, records = frozen.process(
                                binary, case, mode, path, expected, samples, deadline, protocol["process_seconds"],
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
                print(f"time conversions: block {block}/{blocks}", flush=True)
    result = {
        key: (failures[key] if key in failures else {"status": "ok", **frozen.paired(tracks[key], blocks)})
        for key in (f"{case}/{mode}" for case, mode in cells)
    }
    frozen.cells.write(args.output / "comparisons.json", result)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="action", required=True)
    for command, names in (("preflight", ("staging", "candidate")), ("measure", ("staging", "candidate", "proof"))):
        parser = commands.add_parser(command)
        for name in ("protocol", *names, "output"):
            parser.add_argument(name, type=lambda value: Path(value).resolve())
    args = cli.parse_args()
    assert not args.output.is_relative_to(frozen.REPO)
    assert frozen.mac_build.git(frozen.REPO, "show", f"HEAD:{args.protocol.relative_to(frozen.REPO)}") == args.protocol.read_text().strip()
    protocol = frozen.cells.read(args.protocol)
    assert protocol["manifest_sha256"] == frozen.mac_build.digest(MANIFEST)
    assert protocol["schedule_sha256"] == frozen.mac_build.digest(frozen.SCHEDULE)
    assert protocol["blocks"] == 9 and protocol["samples"] == frozen.cells.read(frozen.SCHEDULE)["samples"]["functions"]
    cases = {row["id"]: row for row in frozen.cells.read(MANIFEST)["functions"]}
    for case, modes in protocol["cells"].items():
        expected = frozen.MODES if cases[case].get("native_sql") else frozen.MODES[1:]
        assert tuple(modes) == expected
    releases = pair.release_receipts(args, protocol)
    assert releases["staging"]["overlays"] == releases["candidate"]["overlays"]
    (preflight if args.action == "preflight" else measure)(args, protocol, releases)


if __name__ == "__main__":
    main()

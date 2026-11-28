"""Pair sealed #1411 release builds with generator output cardinality guards."""

import argparse
from pathlib import Path
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import paired_restricted_1516 as restricted_pair
import time_conversion_pair_1409 as conversion_pair

frozen = conversion_pair.frozen
HISTORY = frozen.BENCHES / "generators_text_conditionals_1411"
MANIFEST = HISTORY / "manifest.json"


def observe(binary, manifest, case, modes, expected_rows, work, deadline, limit):
    status, records = frozen.call(
        binary, ["preflight", manifest, case, work / "plans"], work,
        frozen.bounded_timeout(deadline, limit),
    )
    if status != "ok" or len(records) != 1:
        return {"reason": f"preflight {status}"}
    record, = records
    results = {row["configuration"]: row for row in record["results"]}
    rows = record["input_rows"]
    valid = (
        rows == 1_000_000 and tuple(results) == tuple(modes)
        and len(record["baselines"]) == 3
        and all(row["rows"] == rows for row in record["baselines"])
        and all(row["status"] == "ok" and row["rows"] == expected_rows
                and row["source_guard_rows"] == rows for row in results.values())
    )
    if not valid:
        return {"reason": "input, output or projection guard failed", "results": record["results"]}
    if "native" in results and any(
        results[mode]["types"] != results["native"]["types"]
        or not results[mode]["comparison"]["equal"] for mode in frozen.MODES[1:]
    ):
        return {"reason": "decoded values or executed types differ from native", "results": record["results"]}
    return {
        "input_rows": rows, "output_rows": expected_rows,
        "modes": {mode: {"types": row["types"],
                         "rows_sha256": frozen.mac_build.digest(work / "plans" / f"{mode}.rows.json"),
                         "plan_sha256": frozen.mac_build.digest(work / "plans" / f"{mode}.plan")}
                  for mode, row in results.items()},
    }


def agrees(old, new, modes):
    return "reason" not in old and "reason" not in new and all(
        old["modes"][mode][field] == new["modes"][mode][field]
        for mode in modes for field in ("types", "rows_sha256")
    )


def preflight(args, protocol, releases):
    args.output.mkdir()
    deadline = time.monotonic() + protocol["preflight_seconds"]
    limit = protocol["preflight_process_seconds"]
    observations, validation, excluded = {}, {}, {}
    builds = (("staging", args.staging / "functions"), ("candidate", args.candidate / "functions"))
    for case, modes in protocol["cells"].items():
        measured = {
            role: observe(binary, MANIFEST, case, modes, protocol["output_rows"][case],
                          args.output / role / case, deadline, limit)
            for role, binary in builds
        }
        observations[case] = measured
        if not agrees(measured["staging"], measured["candidate"], modes):
            excluded[case] = "paired preflight did not establish equal values and types"
    for case, check in protocol.get("validation", {}).items():
        source = HISTORY / check["manifest"]
        assert frozen.mac_build.digest(source) == check["sha256"]
        modes = frozen.MODES[1:]
        observed = {}
        for role, binary in builds:
            work = args.output / "validation" / role / case
            row = observe(binary, source, case, modes, check["output_rows"], work, deadline, limit)
            if "reason" not in row:
                for mode in modes:
                    projection = (work / "plans" / f"{mode}.plan").read_text().splitlines()[0]
                    columns = [name.strip() for name in projection.split(" as ")[1:]]
                    names = [name.split(",", 1)[0].rstrip("]") for name in columns]
                    row["modes"][mode]["names"] = names
            observed[role] = row
        validation[case] = observed
        old, new = observed["staging"], observed["candidate"]
        if not agrees(old, new, modes) or any(
            row["modes"][mode]["names"] != check["names"]
            or row["modes"][mode]["types"] != check["types"]
            for row in (old, new) for mode in modes
        ):
            excluded[check["target"]] = "boundary SQL did not match the committed result shape and rows"
    proof = {"protocol_sha256": frozen.mac_build.digest(args.protocol), "releases": releases,
             "observations": observations, "validation": validation, "excluded": excluded}
    frozen.cells.write(args.output / "proof.json", frozen.safe_record(proof, restricted_pair.roots(args)))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="action", required=True)
    for action, fields in (("preflight", ("staging", "candidate")), ("measure", ("staging", "candidate", "proof"))):
        parser = commands.add_parser(action)
        for name in ("protocol", *fields, "output"):
            parser.add_argument(name, type=lambda value: Path(value).resolve())
    args = cli.parse_args()
    assert not args.output.is_relative_to(frozen.REPO)
    assert frozen.mac_build.git(frozen.REPO, "show", f"HEAD:{args.protocol.relative_to(frozen.REPO)}") == args.protocol.read_text().strip()
    protocol = frozen.cells.read(args.protocol)
    assert protocol["manifest_sha256"] == frozen.mac_build.digest(MANIFEST)
    assert protocol["schedule_sha256"] == frozen.mac_build.digest(frozen.SCHEDULE)
    assert protocol["blocks"] == 9 and protocol["samples"] == frozen.cells.read(frozen.SCHEDULE)["samples"]["functions"]
    cases = {case["id"]: case for case in frozen.cells.read(MANIFEST)["functions"]}
    for case, modes in protocol["cells"].items():
        expected = frozen.MODES if cases[case].get("native_sql") else frozen.MODES[1:]
        assert tuple(modes) == expected and protocol["output_rows"][case] > 0
    releases = restricted_pair.release_receipts(args, protocol)
    assert releases["staging"]["overlays"] == releases["candidate"]["overlays"]
    with patch.object(conversion_pair, "MANIFEST", MANIFEST):
        (preflight if args.action == "preflight" else conversion_pair.measure)(args, protocol, releases)


if __name__ == "__main__":
    main()

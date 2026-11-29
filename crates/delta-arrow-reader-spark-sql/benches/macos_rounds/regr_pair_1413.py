"""Pair the #1413 regression replay and verify its other shared accumulator results."""

import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import generator_pair_1411 as pair

frozen = pair.frozen
MANIFEST = frozen.BENCHES / "functions" / "manifest.json"
base_preflight = pair.preflight


def observe_outcomes(binary, case, work, deadline, process_seconds):
    status, records = frozen.call(
        binary, ["preflight", MANIFEST, case, work / "plans"], work,
        frozen.bounded_timeout(deadline, process_seconds),
    )
    if status != "ok" or len(records) != 1:
        return {"reason": f"preflight {status}"}
    record, = records
    results = {item["configuration"]: item for item in record["results"]}
    if record["input_rows"] != 1_000_000 or tuple(results) != frozen.MODES:
        return {"reason": "input or mode guard changed"}
    expected_rows = 1 if case.startswith("aggregate.") else 1_000_000
    if any(
        row["status"] != "ok" or row["rows"] != expected_rows
        or row["source_guard_rows"] != record["input_rows"]
        for row in results.values()
    ):
        return {"reason": "output or source guard changed"}
    native_types = results["native"]["types"]
    return {
        "modes": {
            mode: {
                "types": row["types"],
                "rows": row["rows"],
                "rows_sha256": frozen.mac_build.digest(work / "plans" / f"{mode}.rows.json"),
            }
            for mode, row in results.items()
        },
        "native_agreement": {
            mode: results[mode]["types"] == native_types and results[mode]["comparison"]["equal"]
            for mode in frozen.MODES[1:]
        },
    }


def preflight(args, protocol, releases):
    deadline = time.monotonic() + protocol["preflight_seconds"]
    base_preflight(args, protocol, releases)
    path = args.output / "proof.json"
    proof = frozen.cells.read(path)
    audit = {}
    for case in protocol["known_native_differences"]:
        observations = {
            arm: observe_outcomes(release / "functions", case, args.output / "other" / arm / case,
                                  deadline, protocol["preflight_process_seconds"])
            for arm, release in (("staging", args.staging), ("candidate", args.candidate))
        }
        audit[case] = observations
        old, new = observations["staging"], observations["candidate"]
        if "reason" in old or "reason" in new or old != new or any(old["native_agreement"].values()):
            for target in protocol["cells"]:
                proof["excluded"].setdefault(target, "shared regression control outcome changed")
    proof["known_native_differences"] = audit
    frozen.cells.write(path, frozen.safe_record(proof, pair.restricted_pair.roots(args)))


if __name__ == "__main__":
    with patch.multiple(pair, MANIFEST=MANIFEST, preflight=preflight):
        pair.main()

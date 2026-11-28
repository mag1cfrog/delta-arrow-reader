"""Pair #1412 releases with outcome checks for the committed boundary SQL."""

import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import generator_pair_1411 as pair

frozen = pair.frozen
HISTORY = frozen.BENCHES / "arithmetic_1412"
MANIFEST = HISTORY / "manifest.json"
base_preflight = pair.preflight


def observe(binary, manifest, case, outcomes, work, deadline, limit):
    status, records = frozen.call(
        binary, ["preflight", manifest, case, work / "plans"], work,
        frozen.bounded_timeout(deadline, limit),
    )
    if status != "ok" or len(records) != 1:
        return {"reason": "boundary preflight incomplete", "status": status}
    record, = records
    if record["input_rows"] != 1_000_000:
        return {"reason": "boundary input guard differs"}
    results = {row["configuration"]: row for row in record["results"]}
    if tuple(results) != tuple(outcomes):
        return {"reason": "boundary mode set differs"}
    receipt = {}
    for mode, expected in outcomes.items():
        result = results[mode]
        if any(result.get(field) != value for field, value in expected.items() if field != "error_class"):
            return {"reason": "boundary outcome differs", "mode": mode, "status": result["status"]}
        if result["status"] == "ok":
            if result.get("source_guard_rows") != record["input_rows"]:
                return {"reason": "boundary query source guard differs", "mode": mode}
            receipt[mode] = {
                "status": "ok", "rows": result["rows"], "types": result["types"],
                "rows_sha256": frozen.mac_build.digest(work / "plans" / f"{mode}.rows.json"),
            }
        else:
            error = result.get("error", "")
            if expected["error_class"] not in error:
                return {"reason": "boundary error class differs", "mode": mode}
            receipt[mode] = {"status": result["status"], "error": error}
    return receipt


def preflight(args, protocol, releases):
    deadline = time.monotonic() + protocol["preflight_seconds"]
    base_preflight(args, protocol, releases)
    path = args.output / "proof.json"
    proof = frozen.cells.read(path)
    receipts = {}
    for boundary in protocol["boundaries"]:
        manifest = HISTORY / boundary["manifest"]
        assert frozen.mac_build.digest(manifest) == boundary["sha256"]
        known = frozen.cells.read(manifest)["functions"]
        assert set(boundary["outcomes"]) == {case["id"] for case in known}
        for case, outcomes in boundary["outcomes"].items():
            observations = {
                arm: observe(release / "functions", manifest, case, outcomes,
                             args.output / "boundaries" / arm / case, deadline,
                             protocol["preflight_process_seconds"])
                for arm, release in (("staging", args.staging), ("candidate", args.candidate))
            }
            receipts[case] = observations
            old, new = observations["staging"], observations["candidate"]
            if "reason" in old or "reason" in new or old != new:
                for target in protocol["cells"]:
                    proof["excluded"].setdefault(target, "boundary rows, types or failures differ")
    proof["boundaries"] = receipts
    frozen.cells.write(path, frozen.safe_record(proof, pair.restricted_pair.roots(args)))


if __name__ == "__main__":
    with patch.multiple(pair, MANIFEST=MANIFEST, preflight=preflight):
        pair.main()

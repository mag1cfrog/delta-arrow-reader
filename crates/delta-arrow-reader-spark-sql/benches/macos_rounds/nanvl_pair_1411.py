"""Pair NANVL releases and guard the committed failing replacement query."""

import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
import generator_pair_1411 as generator

frozen = generator.frozen
base_preflight = generator.preflight


def boundary(binary, manifest, case, work, timeout):
    status, rows = frozen.call(
        binary, ["preflight", manifest, case, work / "plans"], work, timeout,
    )
    if status != "ok" or len(rows) != 1:
        return {"status": "incomplete", "process_status": status}
    results = rows[0]["results"]
    if len(results) != 2 or [row["configuration"] for row in results] != list(frozen.MODES[1:]):
        return {"status": "missing ANSI outcome"}
    off, on = results
    if (off["status"], off.get("rows"), off.get("types")) != ("ok", 24, ["Int64", "Float64"]):
        return {"status": "unexpected ANSI-off result"}
    expected = 'Execution error: [CAST_INVALID_INPUT] Cannot cast string "bad" to Float64'
    if on["status"] != "execution_error" or on.get("error") != expected:
        return {"status": "unexpected ANSI-on result"}
    return {"status": "ok", "rows": 24, "types": off["types"],
            "rows_sha256": frozen.mac_build.digest(work / "plans/spark-off.rows.json"),
            "ansi_on_error": on["error"]}


def preflight(args, protocol, releases):
    base_preflight(args, protocol, releases)
    check = protocol["failing_replacement"]
    manifest = generator.HISTORY / check["manifest"]
    assert frozen.mac_build.digest(manifest) == check["sha256"]
    proof = frozen.cells.read(args.output / "proof.json")
    results = {
        label: boundary(release / "functions", manifest, check["case"],
                        args.output / "failing-replacement" / label, protocol["preflight_process_seconds"])
        for label, release in (("staging", args.staging), ("candidate", args.candidate))
    }
    proof["failing_replacement"] = results
    if results["staging"]["status"] != "ok" or results["staging"] != results["candidate"]:
        proof["excluded"]["scalar.conditional.nanvl"] = "failing replacement values, types or error differ"
    frozen.cells.write(args.output / "proof.json", proof)


if __name__ == "__main__":
    with patch.object(generator, "preflight", preflight):
        generator.main()

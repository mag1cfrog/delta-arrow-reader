"""Pair ENCODE and DECODE releases with the committed malformed UTF-8 guard."""

import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
import generator_pair_1411 as generator

frozen = generator.frozen
base_preflight = generator.preflight


def invalid_utf8(binary, manifest, case, work, timeout):
    status, rows = frozen.call(
        binary, ["preflight", manifest, case, work / "plans"], work, timeout,
    )
    if status != "ok" or len(rows) != 1:
        return {"status": "incomplete", "process_status": status}
    expected = (
        "Execution error: Spark `decode` function: Failed to decode UTF-8 bytes: "
        "invalid utf-8 sequence of 1 bytes from index 1"
    )
    results = rows[0]["results"]
    if [row["configuration"] for row in results] != list(frozen.MODES[1:]) or any(
        row["status"] != "execution_error" or row.get("error") != expected for row in results
    ):
        return {"status": "unexpected outcome"}
    return {"status": "ok", "errors": {row["configuration"]: row["error"] for row in results}}


def preflight(args, protocol, releases):
    base_preflight(args, protocol, releases)
    check = protocol["invalid_utf8"]
    manifest = generator.HISTORY / check["manifest"]
    assert frozen.mac_build.digest(manifest) == check["sha256"]
    results = {
        role: invalid_utf8(release / "functions", manifest, check["case"],
                           args.output / "invalid-utf8" / role, protocol["preflight_process_seconds"])
        for role, release in (("staging", args.staging), ("candidate", args.candidate))
    }
    proof = frozen.cells.read(args.output / "proof.json")
    proof["invalid_utf8"] = results
    if results["staging"]["status"] != "ok" or results["staging"] != results["candidate"]:
        proof["excluded"]["scalar.string.decode"] = "malformed UTF-8 failure differs"
    frozen.cells.write(args.output / "proof.json", proof)


if __name__ == "__main__":
    with patch.object(generator, "preflight", preflight):
        generator.main()

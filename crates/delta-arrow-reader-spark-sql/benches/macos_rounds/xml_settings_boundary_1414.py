"""Check the archived FROM_XML replay at the original Utf8 broadcast boundary."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

sys.dont_write_bytecode = True
import paired_restricted_1516 as pair

frozen = pair.frozen


def observe(binary, manifest, folder, case, timeout):
    folder.mkdir()
    try:
        result = subprocess.run([binary, "preflight", manifest, case, folder / "plans"],
                                capture_output=True, timeout=timeout,
                                env={"PATH": os.defpath, "TZ": "UTC"})
    except subprocess.TimeoutExpired:
        return {"status": "timeout"}
    if b"offset overflow" in result.stdout + result.stderr:
        return {"status": "arrow_offset_overflow", "returncode": result.returncode,
                "panic": b"panicked at" in result.stderr}
    if result.returncode:
        return {"status": "process_error", "returncode": result.returncode}
    records = [json.loads(line) for line in result.stdout.splitlines() if line.startswith(b"{")]
    record, = records
    outputs = {}
    for row in record["results"]:
        mode = row["configuration"]
        outputs[mode] = {key: row[key] for key in ("status", "rows", "types", "source_guard_rows") if key in row}
        if row["status"] == "ok":
            outputs[mode]["rows_sha256"] = frozen.mac_build.digest(folder / "plans" / f"{mode}.rows.json")
    return {"status": "preflight", "returncode": 0, "input_rows": record["input_rows"], "modes": outputs}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("protocol", "staging", "candidate", "output"):
        cli.add_argument(name, type=lambda arg: Path(arg).resolve())
    args = cli.parse_args()
    assert not args.output.is_relative_to(frozen.REPO)
    digest = frozen.mac_build.digest
    assert frozen.mac_build.git(frozen.REPO, "show", f"HEAD:{args.protocol.relative_to(frozen.REPO)}") == args.protocol.read_text().strip()
    protocol = frozen.cells.read(args.protocol)
    assert protocol["manifest_sha256"] == digest(pair.FULL)
    release_builds = pair.release_receipts(args, protocol)
    assert release_builds["staging"]["overlays"] == release_builds["candidate"]["overlays"]

    case = protocol["boundary"]["case"]
    normal, = [entry for entry in frozen.cells.read(pair.FULL)["functions"] if entry["id"] == case]
    schema = protocol["boundary"]["schema"].ljust(protocol["boundary"]["literal_bytes"])
    assert len(schema.encode()) == protocol["boundary"]["literal_bytes"]
    assert normal["spark_sql"].count("x BIGINT") == 1
    restricted = {**normal, "spark_sql": normal["spark_sql"].replace("x BIGINT", schema),
                  "restricted_input_sql": protocol["boundary"]["input_sql"]}
    args.output.mkdir()
    manifest = args.output / "boundary.json"
    frozen.cells.write(manifest, {"functions": [restricted]})
    observations = {role: observe(path / "functions", manifest, args.output / role, case,
                                  protocol["preflight_process_seconds"])
                    for role, path in (("staging", args.staging), ("candidate", args.candidate))}
    frozen.cells.write(args.output / "proof.json", {
        "protocol_sha256": digest(args.protocol), "manifest_sha256": digest(manifest),
        "releases": release_builds, "boundary": protocol["boundary"], "observations": observations,
    })
    print({role: value["status"] for role, value in observations.items()})


if __name__ == "__main__":
    main()

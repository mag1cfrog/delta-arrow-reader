"""Verify the proof receipt, then time the two releases under the committed schedule."""

import argparse
import gzip
import hashlib
import json
from pathlib import Path

from function_table import write_table
from function_sweep import measure, selected_cases
from linux_session import BENCHES, invoke, session
from paired_cells import check_receipt
from verify_sf1 import sha256


def read_proof(path, protocol):
    wanted = {(str(p.relative_to(BENCHES)), c["id"])
              for p, cases in selected_cases(protocol) for c in cases}
    with gzip.open(path, "rt") as raw:
        records = [json.loads(line) for line in raw]
    ids = [(r["manifest"], r["id"]) for r in records]
    assert ids[0][1] == "scalar.array.shuffle"
    assert set(ids) == wanted and len(ids) == len(wanted)
    assert all("time" in r for r in records)
    return records


def check_inputs(args, protocol):
    releases = {"before": args.before, "after": args.after}
    builds = {role: check_receipt(path, protocol[role]) for role, path in releases.items()}
    after_proof = check_receipt(args.after_proof_build, protocol["after"])
    assert all(build["rustc"] == protocol["compiler"] for build in (*builds.values(), after_proof))
    driver_sources = {}
    for name, other in (("functions", args.after), ("functions_proof", args.after_proof_build)):
        source = Path("sources/benches") / (name + ".rs")
        driver_sources[name] = sha256(args.before / source)
        assert sha256(other / source) == driver_sources[name]
    registry = json.loads((BENCHES / "functions/native-registry.json").read_bytes())
    fixtures = {}
    with session(args.protocol) as host:
        assert host["rustc"] == protocol["compiler"]
        assert host["governors"] == protocol["governors"] and host["kernel"] == protocol["kernel"]
        assert host["cpu"].split(" w/")[0] in protocol["machine"]
        for role, path in releases.items():
            for command in ("registry", "fixture"):
                status, rows, _, _ = invoke(path / "functions", [command], 120)
                assert status == "ok" and len(rows) == 1
                row = rows[0]
                if command == "registry":
                    assert row == registry
                else:
                    assert row["rows"] == 1_000_000 and all(
                        c["nulls"] == (0 if c["name"] in ("id", "grp", "high_key") else 62500)
                        for c in row["columns"])
                    fixtures[role] = row
    assert fixtures["before"] == fixtures["after"]
    return {"sources": {role: build["source"] for role, build in builds.items()},
            "compiler": protocol["compiler"], "protocol_sha256": sha256(args.protocol),
            "function_proof_sha256": sha256(args.proof),
            "proof_drivers": {"before": builds["before"]["binaries"]["functions_proof"],
                              "after": after_proof["binaries"]["functions_proof"]},
            "registry_sha256": sha256(BENCHES / "functions/native-registry.json"),
            "driver_sources_sha256": driver_sources,
            "fixture_sha256": hashlib.sha256(json.dumps(fixtures["before"], sort_keys=True).encode()).hexdigest()}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("protocol", "before", "after", "after_proof_build", "proof", "output"):
        cli.add_argument(name, type=lambda p: Path(p).resolve())
    args = cli.parse_args()
    protocol = json.loads(args.protocol.read_bytes())
    records = read_proof(args.proof, protocol)
    receipt = check_inputs(args, protocol)
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "inputs.json").write_text(json.dumps(receipt, indent=2) + "\n")
    try:
        measure(args, protocol)
    except TimeoutError as exc:
        if str(exc) != "function session bound reached":
            raise
        # An expired, predeclared schedule has a different outcome from an interruption.
        (args.output / "schedule-bound.json").write_text(json.dumps({
            "seconds": protocol["timing_seconds"], "protocol_sha256": receipt["protocol_sha256"],
            "reason": str(exc), "raw_sha256": sha256(args.output / "samples.jsonl.gz")}) + "\n")
    write_table(args.output, args.proof, records, protocol)

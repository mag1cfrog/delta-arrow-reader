"""Collect complete typed outputs from a source-pinned ordinary proof binary."""

import argparse
import hashlib
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]
sys.dont_write_bytecode = True
sys.path.insert(0, str(BENCHES / "macos_closing"))
from function_proof import legacy_runner, observe

def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()

def projection_proof(binary, case, directory, runner, binary_hash):
    query = case["projection_sql"]
    name = hashlib.sha256(query.encode()).hexdigest()
    cached = directory / "projections" / (name + ".json")
    if cached.is_file():
        record = json.loads(cached.read_bytes())
        assert record["binary_sha256"] == binary_hash
        return record["outcomes"]
    projected = dict(id=case["id"], spark_sql=query, native_sql=query, projection_sql=query,
                     exclusion=None, **{"class": "paired"})
    with TemporaryDirectory(dir=directory) as temporary:
        work = Path(temporary)
        manifest = work / "projection.json"
        manifest.write_text(json.dumps({"functions": [projected]}))
        proof = observe(binary, projected, manifest, work / "proof", time.monotonic() + 320, runner)
    outcomes = proof["outcomes"]
    for result in outcomes.values():
        result.pop("error", None)
    cached.parent.mkdir(exist_ok=True)
    cached.write_text(json.dumps(dict(binary_sha256=binary_hash, outcomes=outcomes)) + "\n")
    return outcomes

def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("directory", type=Path)
    cli.add_argument("source")
    cli.add_argument("output", type=Path)
    cli.add_argument("--cause", action="append", type=int)
    args = cli.parse_args()
    cases = json.loads((HERE / "statements.json").read_bytes())["functions"]
    inventory = json.loads((HERE / "source-cases.json").read_bytes())
    selected = {r["id"] for r in inventory if not args.cause or set(args.cause).intersection(r["causes"])}
    binary = args.directory.resolve() / "functions"
    receipt = json.loads(binary.with_name("receipt.json").read_bytes())
    assert receipt["source"] == args.source
    assert receipt["binaries"]["functions"] == digest(binary)
    assert receipt["proof_adapter_sha256"] == digest(BENCHES / "macos_closing/function_proof.py")
    args.output.mkdir(exist_ok=True, parents=True)
    with legacy_runner("functions/run.py") as runner:
        for case in cases:
            if case["id"] not in selected:
                continue
            path = args.output / (case["id"] + ".json")
            if path.is_file():
                previous = json.loads(path.read_bytes())
                assert previous["source"] == args.source and previous["id"] == case["id"]
                assert previous["binary_sha256"] == receipt["binaries"]["functions"]
                if "projection_outcomes" in previous:
                    continue
                previous["projection_outcomes"] = projection_proof(binary, case, args.output, runner, previous["binary_sha256"])
                path.write_text(json.dumps(previous, sort_keys=True, separators=(",", ":")) + "\n")
                continue
            with TemporaryDirectory(dir=args.output) as temporary:
                proof = observe(binary, case, HERE / "statements.json", Path(temporary) / "proof",
                                time.monotonic() + 320, runner)
            for result in proof["outcomes"].values():
                result.pop("error", None)
            proof["eligibility"] = {k: v for k, v in proof["eligibility"].items() if k in ("class", "status")}
            proof["projection_outcomes"] = projection_proof(binary, case, args.output, runner, receipt["binaries"]["functions"])
            record = dict(id=case["id"], source=args.source, binary_sha256=receipt["binaries"]["functions"], **proof)
            path.write_text(json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n")
    print("Verified", len(selected), "ordinary cases at", args.source[:12])

if __name__ == "__main__":
    main()

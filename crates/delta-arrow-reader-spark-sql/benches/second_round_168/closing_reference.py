"""Check complete outputs against the closing references before admission."""

import argparse
import gzip
import hashlib
import json
from pathlib import Path

BENCHES = Path(__file__).resolve().parents[1]


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def check(args):
    reference = BENCHES / "reports/closing-168-macos-function-proof.jsonl.gz"
    cfg = json.loads(args.protocol.read_bytes())
    assert digest(reference) == cfg["frozen_proof_sha256"]
    with gzip.open(reference) as stream:
        frozen = {(r["manifest"], r["id"]): r for line in stream if (r := json.loads(line))}
    receipt = json.loads((args.proof / "receipt.json").read_bytes())
    proof = args.proof / "proof.jsonl"
    assert receipt["proof_sha256"] == digest(proof)
    assert receipt["protocol_sha256"] == digest(args.protocol)
    records = [json.loads(line) for line in proof.read_bytes().splitlines()]
    assert len(records) == len(frozen)
    discrepancies = []
    for record in records:
        previous = frozen[record["manifest"], record["id"]]["final"]
        if not record["time"]:
            continue
        failures = []
        for role in ("original", "final"):
            for mode in previous["outcomes"].keys() | record[role]["outcomes"].keys():
                if previous["outcomes"].get(mode) != record[role]["outcomes"].get(mode):
                    failures.append([role, mode, "frozen outcome, executed type or row count"])
            if previous.get("projections") != record[role].get("projections"):
                failures.append([role, "projection", "frozen projection rows or executed types"])
        if failures:
            record["time"] = False
            record["frozen_differences"] = failures
            discrepancies.append({"manifest": record["manifest"], "id": record["id"], "failures": failures})
    args.output.mkdir()
    target = args.output / "proof.jsonl"
    with target.open("x") as stream:
        for row in records:
            stream.write(json.dumps(row, separators=(",", ":")) + "\n")
    receipt.update(observation_sha256=receipt["proof_sha256"], proof_sha256=digest(target),
                   frozen_sha256=digest(reference), frozen_differences=discrepancies,
                   admitted_after_reference=sum(r["time"] for r in records))
    (args.output / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("protocol", "proof", "output"):
        parser.add_argument(key, type=Path)
    check(parser.parse_args())

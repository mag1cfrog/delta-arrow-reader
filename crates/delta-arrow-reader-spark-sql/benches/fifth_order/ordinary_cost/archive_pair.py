"""Archive a cost attempt and reconstruct its reported decisions from the raw samples."""

import argparse
from collections import defaultdict
import gzip
import hashlib
import json
from pathlib import Path
import re
import shutil
import sys

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]
sys.dont_write_bytecode = True
sys.path.insert(0, str(BENCHES / "macos_baseline"))
from cells import metric
from native import paired

def safe(line):
    if re.search(rb"/(?:Users|home)/|/private/tmp/|-----BEGIN [A-Z ]*PRIVATE KEY|github_pat_|gh[pousr]_[A-Za-z0-9]{20,}", line):
        raise ValueError("A record contains material outside the permitted report format")

def emit_gzip(path, data):
    payload = (json.dumps(data, sort_keys=True, separators=(",", ":")) + "\n").encode()
    safe(payload)
    path.write_bytes(gzip.compress(payload, mtime=0))

def unfinished_processes(directory, archived):
    """Recover samples flushed by a child before the session wrote its process record."""
    for file in sorted(directory.glob("*/stdout.jsonl")):
        match = re.fullmatch(r"(\d{2})-\d{3}-(before|after)-(measured|a|b)", file.parent.name)
        if not match:
            continue
        block, source, arm = int(match[1]), match[2], match[3]
        records = []
        with file.open("rb") as stream:
            for line in stream:
                if not line.endswith(b"\n") or not line.startswith(b"{"):
                    continue
                row = json.loads(line)
                if row.get("kind") == "retained_sample" or isinstance(row.get("samples"), list):
                    safe(line)
                    records.append(row)
        if not records:
            continue
        identity, = {(r["id"], r["configuration"]) for r in records}
        if (block, source, arm, *identity) in archived:
            continue
        yield dict(block=block, source=source, arm=arm, id=identity[0],
                   configuration=identity[1], records=records)


def sample_count(records):
    totals = [len(row["samples"]) for row in records if isinstance(row.get("samples"), list)]
    assert len(totals) <= 1
    return totals[0] if totals else sum(row.get("kind") == "retained_sample" for row in records)


def archive(work, cause, attempt):
    pair = work / f"cause-{cause:02}"
    directory = pair / f"attempt-{attempt:02}"
    power = json.loads((directory / "power.json").read_bytes())
    proof_path = pair / "certified/after/proof.json"
    if hashlib.sha256(proof_path.read_bytes()).hexdigest() != power["proof_sha256"]:
        raise ValueError("Archive the exact proof used in this attempt")
    proof = json.loads(proof_path.read_bytes())
    source = directory / "session/samples.jsonl.gz"
    prefix = f"fifth-1804-ordinary-cost-{cause:02}-{attempt:02}"
    destination = BENCHES / "reports"
    evidence = dict(cause=cause, attempt=attempt, power=power, proof=proof)
    medians = defaultdict(dict)
    retained = 0
    archived = set()
    if source.is_file():
        with source.open("rb") as stream:
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
        assert checksum == power["samples_sha256"]
        with gzip.open(source, "rb") as stream:
            for line in stream:
                safe(line)
                row = json.loads(line)
                if row.get("kind") != "process":
                    continue
                recorded = sample_count(row["records"])
                retained += recorded
                cell = row["cell"]
                archived.add((row["block"], row["source"], row["arm"], cell["id"], cell["configuration"]))
                if power["status"] != "complete" or row["status"] != "ok":
                    continue
                if recorded != cell["samples"]:
                    continue
                observed = metric(cell, row["records"], cell["samples"])
                arm = row["source"] if row["arm"] == "measured" else row["arm"]
                slots = medians[cell["label"]]
                index = arm, row["block"]
                assert index not in slots
                slots[index] = observed
        output = destination / (prefix + "-samples.jsonl.gz")
        if output.exists():
            with output.open("rb") as stream:
                assert hashlib.file_digest(stream, "sha256").hexdigest() == checksum
        else:
            shutil.copyfile(source, output)
        evidence["sample_archive"] = output.name
    if power["status"] != "complete":
        pending = list(unfinished_processes(directory / "session", archived))
        if pending:
            output = destination / (prefix + "-unfinished.json.gz")
            emit_gzip(output, pending)
            evidence["unfinished_samples"] = output.name
            retained += sum(sample_count(row["records"]) for row in pending)
    evidence["retained_sample_events"] = retained
    if power["status"] == "complete":
        comparison = json.loads((directory / "session/comparisons.json").read_bytes())
        for label, result in comparison["pairs"]["before-to-after"].items():
            slots = medians[label.removesuffix("/primary")]
            arms = {arm: [slots[arm, b] for b in range(1, 10)] for arm in ("before", "after", "a", "b")}
            assert arms == result["arms"]
            calculated = paired(arms, 9)
            assert all(result[k] == v for k, v in calculated.items())
        evidence["comparisons"] = comparison
    emit_gzip(destination / (prefix + "-receipt.json.gz"), evidence)
    print("Archived cause", cause, "attempt", attempt, power["status"], "retained sample events", retained)

if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("work", type=Path)
    cli.add_argument("cause", type=int)
    cli.add_argument("attempt", type=int)
    args = cli.parse_args()
    archive(args.work.resolve(), args.cause, args.attempt)

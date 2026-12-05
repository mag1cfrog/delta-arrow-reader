"""Reconstruct each function decision from complete Linux process samples."""

import csv
from collections import defaultdict
import gzip
import json
from statistics import median

from cells_linux import frozen
from native import paired
from verify_sf1 import sha256

ARMS = ("before", "after", "a", "b")
MODES = ("native", "spark-off", "spark-on")


def unavailable(record):
    if "reason" in record:
        return record["reason"]
    if not record["repeatable"]:
        return "same-build full typed output changed on repetition"
    if not record["equal"]:
        return "Before and After typed outputs or outcomes differ"
    return " | ".join(dict.fromkeys(
        record[role]["eligibility"]["reason"] for role in ("before", "after")
        if record[role]["eligibility"]["status"] not in ("same_verified", "eligible")))


def write_table(directory, proof_file, records, protocol):
    sample_file = directory / "samples.jsonl.gz"
    bounded = (directory / "schedule-bound.json").exists()
    completed = directory / "cells.jsonl.gz"
    assert bounded != completed.exists(), "requires a completed session or a documented schedule bound"
    if bounded:
        bound = json.loads((directory / "schedule-bound.json").read_bytes())
        assert bound["raw_sha256"] == sha256(sample_file)
    proofs = {(r["manifest"], r["id"]): r for r in records}
    block_medians, failures = defaultdict(dict), {}
    count, blocks = protocol["retained_samples"], protocol["blocks"]
    with gzip.open(sample_file, "rt") as stream:
        header = json.loads(next(stream))
        assert header["proof_sha256"] == sha256(proof_file)
        for line in stream:
            r = json.loads(line)
            mode, arm, block = r["configuration"], r["arm"], r["block"]
            assert mode in MODES and arm in ARMS and 1 <= block <= blocks
            if r["status"] == "ok":
                assert r["process_peak_rss_bytes"] > 0
            for name in r["ids"]:
                label = (r["manifest"], name, mode)
                proof = proofs[label[:2]]
                assert proof["time"]
                try:
                    cell = {"suite": "functions", "id": name, "configuration": mode}
                    row, samples = frozen.function_samples("functions", r["records"], cell, count)
                    side = proof["before" if arm == "before" else "after"]
                    expected = side["outcomes"].get(mode) or side["projections"][mode]
                    assert row["types"] == expected["types"]
                    assert all(s["output_rows"] == expected["rows"] for s in samples)
                except (ValueError, AssertionError, KeyError):
                    error = next((s["status"] for s in r["records"] if s.get("id") == name
                                  and s.get("status") not in (None, "ok")), "incomplete or invalid samples")
                    failures.setdefault(label[:2], f"{mode} block {block} {arm}: {error} (process {r['status']})")
                    continue
                values = block_medians[label, arm]
                assert block not in values
                values[block] = median(s["increment_ns"] / s["input_rows"] for s in samples)
    observed = {}
    if completed.exists():
        with gzip.open(completed, "rt") as stream:
            observed = {(r["manifest"], r["id"], r["configuration"]): r
                        for line in stream if (r := json.loads(line))}
        assert len(observed) == len(records) * len(MODES)
    with (directory / "function-cells.csv").open("x", newline="") as stream:
        fields = ["manifest", "id", "configuration", "before", "after", "delta", "floor", "decision", "reason"]
        writer = csv.DictWriter(stream, fields)
        writer.writeheader()
        for label, proof in proofs.items():
            for mode in MODES:
                key = (*label, mode)
                reason = unavailable(proof) if not proof["time"] else failures.get(label, "")
                arms = {a: [v for _, v in sorted(block_medians[key, a].items())] for a in ARMS}
                if not reason and any(len(v) < blocks for v in arms.values()):
                    assert bounded, "process missing from a completed session"
                    reason = "committed session time bound reached before all arms completed"
                if reason:
                    result = {"decision": "untimed", "reason": reason}
                    assert not observed or observed[key]["status"] == "untimed"
                else:
                    result = paired(arms, blocks)
                    assert not observed or all(observed[key][k] == v for k, v in result.items())
                writer.writerow({**dict(zip(fields[:3], key, strict=True)), **result})

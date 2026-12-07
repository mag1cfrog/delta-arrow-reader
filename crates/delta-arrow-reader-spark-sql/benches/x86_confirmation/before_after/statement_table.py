"""Rebuild the closing SQL table from its per-process Linux samples."""

import argparse
from collections import defaultdict
import csv
import gzip
import json
from pathlib import Path
from statistics import median

from cells_linux import frozen, read_json
from native import paired
from statements import ARMS, selection
from verify_sf1 import sha256


PHASES = ("logical_ns", "physical_ns", "total_ns")
FIELDS = ("cell", "metric", "unit", "before", "after", "delta", "floor", "decision", "reason")


def process_medians(cell, records, count, expected):
    suite = cell["suite"]
    if suite in frozen.PREFIX:
        row, = records
        assert (row["id"], row["configuration"]) == (cell["id"], cell["configuration"])
        samples = row["samples"]
        assert row["process_peak_rss_bytes"] > 0 and len(samples) == count
        assert all(s["rows"] == expected["rows"] and s["source_io"]["counters_complete"] for s in samples)
        return {"primary": median(s["query_complete_ns"] for s in samples)}
    if suite == "functions":
        row, samples = frozen.function_samples(suite, records, cell, count)
        assert row["types"] == expected["types"] and all(s["output_rows"] == expected["rows"] for s in samples)
    if suite == "planning_attribution":
        return {phase: frozen.metric({**cell, "metric": phase}, records, count) for phase in PHASES}
    return {"primary": frozen.metric(cell, records, count)}


def expected_groups(manifest):
    paired_names = [r["id"] for r in manifest if r["suite"] == "planning_attribution"
                    and r["configuration"] == "spark-off" and r["id"].startswith("paired/")]
    assert len(set(paired_names)) == len(paired_names) == 25
    for mode in ("native-configured", "spark-off", "spark-on"):
        yield (f"planning_attribution/paired/logical_median/{mode}", "logical_ns",
               [f"planning_attribution/{name}/{mode}" for name in paired_names], median)
    for r in manifest:
        if "reference_id" in r:
            base = f"{r['suite']}/{r['reference_id']}/{r['reference']}"
            cast = f"{r['suite']}/{r['id']}/{r['configuration']}"
            yield cast + "/minus_projection", "primary", [base, cast], lambda values: values[1] - values[0]


def audit(protocol_file, proof_file, session_dir, destination):
    spec = read_json(protocol_file)
    manifest, cells = selection(spec)
    inputs = {c["label"]: c for c in cells}
    proof = read_json(proof_file)
    with gzip.open(session_dir / "results.json.gz", "rt") as stream:
        summary = json.load(stream)
    failed = summary["excluded"]
    tracks = defaultdict(lambda: defaultdict(dict))
    planned = {}
    with gzip.open(session_dir / "samples.jsonl.gz", "rt") as raw:
        header = json.loads(next(raw))
        assert header["protocol_sha256"] == proof["protocol_sha256"] == sha256(protocol_file)
        assert header["proof_sha256"] == sha256(proof_file)
        for line in raw:
            r = json.loads(line)
            arm, label, block = r["arm"], r["label"], r["block"]
            cell = inputs[label]
            assert arm in ARMS and 1 <= block <= spec["blocks"] and not proof["cells"][label]["errors"]
            if r["status"] == "ok":
                assert r["process_peak_rss_bytes"] > 0
            if label in failed:
                continue
            assert r["status"] == "ok" and r["retained"] == spec["samples"][cell["suite"]]
            release = "before" if arm == "before" else "after"
            expected = proof["cells"][label]["outputs"][release]
            for phase, value in process_medians(cell, r["records"], r["retained"], expected).items():
                series = tracks[label, phase][arm]
                assert block not in series, "duplicate process for cell, arm and block"
                series[block] = value
    for c in cells:
        for phase in PHASES if c["suite"] == "planning_attribution" else ("primary",):
            planned[c["label"], phase] = "ns/input row" if c["suite"] == "functions" else "ns"
    for label, phase, members, combine in expected_groups(manifest):
        planned[label, phase] = "ns"
        if any(member in failed for member in members):
            assert label in failed
            continue
        for arm in ARMS:
            for block in range(1, spec["blocks"] + 1):
                values = [tracks[member, phase][arm][block] for member in members]
                tracks[label, phase][arm][block] = combine(values)
    observed_names = set()
    with destination.open("x", newline="") as out:
        writer = csv.DictWriter(out, FIELDS)
        writer.writeheader()
        for (label, phase), unit in planned.items():
            if label in failed:
                row = {"decision": "untimed", "reason": " | ".join(failed[label])}
            else:
                arms = {a: [tracks[label, phase][a][b] for b in range(1, spec["blocks"] + 1)] for a in ARMS}
                row = paired(arms, spec["blocks"])
                name = label + "/" + phase
                assert summary["measurements"][name] == {"arms": arms, **row}
                observed_names.add(name)
            writer.writerow({"cell": label, "metric": phase, "unit": unit, **row})
    assert observed_names == set(summary["measurements"])
    assert set(failed) <= {label for label, _ in planned}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("protocol", "proof", "session", "output"):
        cli.add_argument(name, type=Path)
    args = cli.parse_args()
    audit(args.protocol, args.proof, args.session, args.output)

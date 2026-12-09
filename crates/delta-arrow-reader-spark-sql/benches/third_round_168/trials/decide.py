"""Replay a planning candidate archive and evaluate the registered timing gates."""
import argparse
from collections import defaultdict
import csv
import gzip
import hashlib
import json
from pathlib import Path
from statistics import median

from pair import PHASES, common
from native import paired


def decide(source, manifest):
    receipt = json.loads((source / "receipt.json").read_bytes())
    assert receipt["status"] == "complete" and not receipt["failure"] and not receipt["events"]
    assert all(receipt[side][key] for side in ("initial", "final") for key in ("on_mains", "lid_open", "high_power"))
    file_hashes = receipt["samples_sha256"]
    assert len(file_hashes) == 9
    observations = defaultdict(dict)
    processes = 0
    samples = 0
    for block in range(1, 10):
        name = f"block-{block:02}.jsonl.gz"
        path = source / name
        with path.open("rb") as stream:
            assert hashlib.file_digest(stream, "sha256").hexdigest() == file_hashes[name]
        with gzip.open(path, "rt") as stream:
            binding = json.loads(next(stream))
            assert binding["block"] == block and binding["binding_sha256"] == common.digest(manifest)
            for line in stream:
                visit = json.loads(line)
                assert visit["status"] == "ok" and visit["block"] == block
                row, = visit["records"]
                samples += visit["count"]
                processes += 1
                for metric in PHASES:
                    sample = row[metric]
                    assert len(sample) == visit["count"]
                    key = row["id"], row["configuration"], visit["count"], metric, visit["arm"]
                    assert block not in observations[key]
                    observations[key][block] = median(sample)
    with common.SCHEDULE.open() as stream:
        selected = [row for row in csv.DictReader(stream) if row["chosen"] == "True"]
    definitions = json.loads(common.DEFINITION.read_bytes())
    members = definitions["derived"]["paired/logical_median"]["members"]
    assert len(members) == 25
    targets = {(t["case"], t["metric"]) for t in json.loads(manifest.read_bytes())["targets"]}
    rows = []
    for row in selected:
        name, mode, metric = (row[k] for k in ("case", "configuration", "metric"))
        count = int(row["retained"])
        arms = {}
        for arm in ("before", "after", "a", "b"):
            if name == "paired/logical_median":
                arms[arm] = [median(observations[m, mode, count, metric, arm][block] for m in members)
                             for block in range(1, 10)]
            else:
                values = observations[name, mode, count, metric, arm]
                assert set(values) == set(range(1, 10))
                arms[arm] = [values[k] for k in range(1, 10)]
        rows.append(dict(case=name, mode=mode, metric=metric, retained=count,
                         target=(name, metric) in targets and mode.startswith("spark-"),
                         **paired(arms, 9)))
    assert len(rows) == 364
    flags = defaultdict(set)
    for row in rows:
        if row["target"]:
            flags[row["case"], row["metric"]].add(row["decision"])
    assert set(flags) == targets
    passed = all("faster" in states and "slower" not in states for states in flags.values())
    return dict(targets_pass=passed, processes=processes, samples=samples, rows=rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("samples", "manifest", "output"):
        parser.add_argument(field, type=Path)
    args = parser.parse_args()
    result = decide(args.samples, args.manifest)
    args.output.write_text(json.dumps(result, indent=2) + "\n")

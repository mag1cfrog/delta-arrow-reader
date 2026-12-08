"""Recompute process medians and the round schedule from complete A/A archives."""

import argparse
from collections import defaultdict
import csv
import gzip
import json
from pathlib import Path
from statistics import median
from floor_study import BENCHES, SUITES, cells, selected, statements


def summarize(folder, proof, output):
    receipt = cells.read(folder / "receipt.json")
    suite = receipt["suite"]
    assert receipt["status"] == "complete" and not receipt["events"]
    raw = folder / "samples.jsonl.gz"
    assert receipt["samples_sha256"] == statements.digest(raw)
    excluded = cells.read(proof)["excluded"]
    specs = {s["label"]: s for s in selected(suite) if s["label"] not in excluded}
    metrics = statements.PHASES if suite == SUITES[0] else ("execution_ns",)
    tracks = defaultdict(dict)
    with gzip.open(raw, "rt") as stream:
        binding = json.loads(next(stream))
        assert binding["proof_sha256"] == statements.digest(proof)
        for line in stream:
            row = json.loads(line)
            if row["status"] != "ok":
                continue
            label, count, arm, block = (row[k] for k in ("label", "count", "arm", "block"))
            for metric in metrics:
                values = tracks[label, metric, count, arm]
                assert block not in values
                values[block] = cells.metric({**specs[label], "metric": metric}, row["records"], count)
    metrics_by_label = {label: metrics for label in specs}
    if suite == "planning_attribution":
        name = "paired/logical_median"
        definition = cells.read(BENCHES / "second_round_168/1390-group-a.json")["derived"][name]
        members = definition["members"]
        metric = definition["metric"]
        assert len(set(members)) == 25 and metric == "logical_ns"
        for mode in cells.CONFIGURATIONS[suite]:
            label = f"{suite}/{name}/{mode}"
            specs[label] = {"id": name, "configuration": mode}
            metrics_by_label[label] = (metric,)
            for count in (9, 36, 144):
                for arm in ("a", "b"):
                    by_member = [tracks[f"{suite}/{case}/{mode}", metric, count, arm]
                                 for case in members]
                    for block in range(1, 10):
                        if all(block in values for values in by_member):
                            tracks[label, metric, count, arm][block] = median(
                                values[block] for values in by_member
                            )
    data = []
    passed = defaultdict(set)
    options = defaultdict(list)
    for label, spec in specs.items():
        for metric in metrics_by_label[label]:
            cell = (label, metric)
            for count in (9, 36, 144):
                row = dict(case=spec["id"], configuration=spec["configuration"], metric=metric,
                           retained=count, cost_ns="", floor_ns="", floor_pct="", limiting_term="",
                           a_min="", a_max="", b_min="", b_max="", chosen=False)
                data.append(row)
                arms = [tracks[label, metric, count, arm] for arm in ("a", "b")]
                if any(set(values) != set(range(1, 10)) for values in arms):
                    row["limiting_term"] = "incomplete"
                    continue
                a, b = [list(v.values()) for v in arms]
                am, bm = median(a), median(b)
                cost = median([am, bm])
                assert cost > 0
                terms = {"arm offset": abs(am - bm), "A half-range": (max(a) - min(a)) / 2,
                         "B half-range": (max(b) - min(b)) / 2}
                floor = max(terms.values())
                pct = 100 * floor / cost
                row.update(cost_ns=cost, floor_ns=floor, floor_pct=pct,
                           limiting_term=", ".join(k for k, v in terms.items() if v == floor),
                           a_min=min(a), a_max=max(a), b_min=min(b), b_max=max(b))
                if pct <= 3:
                    passed[count].add(cell)
                options[cell].append(row)
    total = sum(map(len, metrics_by_label.values()))
    common = next((n for n in (9, 36, 144) if len(passed[n]) == total), None)
    for rows in options.values():
        choices = [r for r in rows if r["retained"] == common] if common else []
        choices = choices or [r for r in rows if r["floor_pct"] <= 3]
        best = choices[0] if choices else min(rows, key=lambda r: (r["floor_pct"], r["retained"]))
        best["chosen"] = True
    with output.open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(data[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(data)
    print(f"{suite}: {total} metrics, {len(options)} decidable, common schedule {common}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("folder", "proof", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    summarize(args.folder, args.proof, args.output)

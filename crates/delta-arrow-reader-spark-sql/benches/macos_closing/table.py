"""Join the closing measurements to all 1,722 original Mac rows."""

import argparse
import csv
import json
from pathlib import Path
from statistics import median
import sys

sys.dont_write_bytecode = True
from statements import ARMS, BENCHES, MANIFEST, cells, paired

BASELINE = BENCHES / "reports/macos-baseline-1560.csv"


def series_result(arms):
    return {"status": "ok", **paired(arms, 9), "arms": arms}


def final_gap(measurement, reference):
    ars, ctrl = measurement["arms"], reference["arms"]
    return paired({"before": ctrl["after"], "after": ars["after"], "a": ctrl["a"], "b": ctrl["b"]}, 9)


def aggregate(data, names, operation):
    return series_result(
        {
            arm: [operation([data[name]["arms"][arm][block] for name in names]) for block in range(9)]
            for arm in ARMS
        }
    )


def run(args):
    with BASELINE.open(newline="") as stream:
        history = list(csv.DictReader(stream))
    assert len(history) == 1722
    first, repeat, stmts = (cells.read(p) for p in (args.sweep, args.repeat, args.statements))
    with args.proof.open() as stream:
        eligibility = {(r["manifest"], r["id"]): r for line in stream if (r := json.loads(line))}
    manifest = cells.read(MANIFEST)["cells"]
    refs = {(r["suite"], r["id"], r["configuration"]): r for r in manifest}
    data = stmts["measurements"]
    errors = stmts["excluded"]
    for mode in ("native-configured", "spark-off", "spark-on"):
        labels = [
            f"planning_attribution/{s['id']}/{mode}/logical_ns"
            for s in manifest
            if s["suite"] == "planning_attribution"
            and s["configuration"] == "spark-off"
            and s["id"].startswith("paired/")
        ]
        assert len(labels) == 25
        key = f"planning_attribution/paired/logical_median/{mode}"
        if all(label in data for label in labels):
            data[key + "/logical_ns"] = aggregate(data, labels, median)
        else:
            errors[key] = "The logical median requires all 25 planning statements"
    extra = (
        "paired_original",
        "paired_final",
        "final_minus_original",
        "closing_floor",
        "closing_decision",
        "final_native_or_projection",
        "final_native_delta",
        "final_native_floor",
        "final_native_status",
        "closing_reason",
        "closing_session",
    )
    expanded = []
    for row in history:
        suite, name, mode, metric = (row[k] for k in ("suite", "case", "configuration", "metric"))
        record = {**row, **dict.fromkeys(extra, "")}
        gap = {}
        if row["session"] != "statements":
            key = name + "/" + mode
            run = repeat if key in repeat else first
            info = eligibility["functions/manifest.json", name]
            candidate = run.get(key)
            record["closing_session"] = "repeat" if key in repeat else "sweep" if candidate else "preflight"
            if candidate is None:
                eligible = info["final"]["eligibility"]
                candidate = {
                    "status": eligible["status"] if info["equal"] else "cross-build mismatch",
                    "reason": eligible["reason"]
                    if info["equal"]
                    else "Typed preflight differs across the two builds",
                }
            gap = candidate.get("final_vs_native", {})
        else:
            label = f"{suite}/{name}/{mode}"
            phase = metric if suite == "planning_attribution" else "primary"
            spec = refs.get((suite, name, mode))
            reference = (
                f"{suite}/{spec.get('reference_id', name)}/{spec['reference']}"
                if spec
                else f"{suite}/{name}/native-configured"
            )
            candidate = data.get(
                label + "/" + phase,
                {"status": "untimable", "reason": errors.get(label, "missing observation")},
            )
            native = data.get(reference + "/" + phase)
            record["closing_session"] = "statements"
            if candidate["status"] == "ok" and native:
                gap = final_gap(candidate, native)
        if candidate["status"] == "ok":
            record.update(
                paired_original=candidate["before"],
                paired_final=candidate["after"],
                final_minus_original=candidate["delta"],
                closing_floor=candidate["floor"],
                closing_decision=candidate["decision"],
            )
        else:
            record.update(closing_decision=candidate["status"], closing_reason=candidate.get("reason", ""))
        if gap:
            record.update(
                final_native_or_projection=gap["before"],
                final_native_delta=gap["delta"],
                final_native_floor=gap["floor"],
                final_native_status=gap["decision"],
            )
        elif candidate["status"] == "ok" and row["reference"] == "projection":
            record["final_native_status"] = "Spark-only, increment above projection"
        expanded.append(record)
    with args.output.open("x", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(expanded[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(expanded)
    print(len(expanded), "baseline rows accounted for", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("proof", "sweep", "repeat", "statements", "output"):
        parser.add_argument(name, type=lambda s: Path(s).resolve())
    run(parser.parse_args())

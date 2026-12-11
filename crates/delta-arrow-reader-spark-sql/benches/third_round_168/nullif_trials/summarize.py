"""Summarize the committed NULLIF accounting schedule and its observed spans."""

import csv
from collections import defaultdict
import gzip
import json
from pathlib import Path
from statistics import median
import sys

sys.dont_write_bytecode = True

NAMES = {
    "first_value": "first argument evaluation",
    "remaining_values": "remaining argument evaluation",
    "arg_fields": "per-batch argument and return fields",
    "computed_right_check": "DOUBLE computed-right eligibility check",
    "filter_batch": "conditional input batch filtering",
    "filter_left": "computed left operand filtering",
    "scatter": "restoring rows after selection",
    "normalize_left": "left DOUBLE normalization",
    "normalize_right": "right DOUBLE normalization",
    "temporal_setup": "temporal comparison conversion lookup",
    "comparison_setup": "comparison type lookup",
    "type_setup_rest": "remaining operand type setup",
    "equality": "equality kernel",
    "validity": "output validity mask",
    "scalar_to_array": "native scalar expansion",
    "output_projection": "single-column output projection",
}
UNKNOWN = ("normalization_rest", "kernel_rest", "dispatch_rest")


def exclusive(sample):
    spans = {event: fields[0] for event, fields in sample.items()}
    spans["type_setup_rest"] = spans["type_setup"] - spans["temporal_setup"] - spans["comparison_setup"]
    spans["normalization_rest"] = spans["normalization"] - spans["normalize_left"] - spans["normalize_right"]
    spans["kernel_rest"] = spans["kernel"] - sum(spans[name] for name in (
        "type_setup", "normalization", "equality", "validity", "scalar_to_array"))
    spans["dispatch_rest"] = spans["dispatch"] - sum(spans[name] for name in (
        "kernel", "first_value", "remaining_values", "arg_fields", "computed_right_check",
        "filter_batch", "filter_left", "scatter"))
    return spans


def aa(a, b):
    return max(abs(median(a.values()) - median(b.values())),
               (max(a.values()) - min(a.values())) / 2,
               (max(b.values()) - min(b.values())) / 2)


def difference(a, b):
    assert set(a) == set(b) == set(range(1, 10))
    return median(a[k] - b[k] for k in a)


def decide(delta, floor):
    return "slower" if delta > floor else "faster" if delta < -floor else "within floor"


def write_csv(path, data):
    with path.open("w", newline="") as stream:
        out = csv.DictWriter(stream, list(data[0]), lineterminator="\n")
        out.writeheader()
        out.writerows(data)


def summarize(raw, manifest, proof, costs_file, phases_file):
    cfg = json.loads(manifest.read_bytes())
    qualification = json.loads(proof.read_bytes())
    elapsed = defaultdict(dict)
    phases = defaultdict(dict)
    field_counts = defaultdict(dict)
    names = None
    with gzip.open(raw, "rt") as stream:
        for line in stream:
            run = json.loads(line)
            if run["kind"] == "session":
                assert names is None
                names = run["phases"]
                continue
            label = (run["cell"]["id"], run["cell"]["configuration"], run["arm"])
            block = run["block"]
            assert run["status"] == "ok" and block not in elapsed[label]
            records = [r["execution_ns"] for r in run["records"] if r["kind"] == "sample"]
            elapsed[label][block] = median(records)
            if run["arm"].startswith("observed"):
                snapshots = run["phase_snapshots"][1:]
                assert len(snapshots) == len(records)
                decoded = [dict(zip(names, sample, strict=True)) for sample in snapshots]
                split = [exclusive(sample) for sample in decoded]
                phases[label][block] = {k: median(sample[k] for sample in split) for k in split[0]}
                field_counts[label][block] = {
                    event: (median(fields[event][1] for fields in decoded),
                            median(fields[event][2] for fields in decoded))
                    for event in names
                }

    costs, evidence = [], []
    for item in cfg["targets"]:
        case, mode = item["case"], item["configuration"]
        if case in qualification["excluded"]:
            continue
        spark = elapsed[case, mode, "before"]
        native = elapsed[case, "native", "before"]
        ref = elapsed[case, "native", "reference"]
        sf = aa(elapsed[case, mode, "a"], elapsed[case, mode, "b"])
        nf = aa(elapsed[case, "native", "a"], elapsed[case, "native", "b"])
        gap = difference(spark, native)
        sem = difference(ref, native)
        rem = difference(spark, ref)
        for name in (*NAMES, *UNKNOWN, *[n for n in names if n not in NAMES]):
            pair = {}
            floors = {}
            counts = {}
            for role in (mode, "native"):
                arms = [{b: events[name] for b, events in phases[case, role, arm].items()}
                        for arm in ("observed-a", "observed-b")]
                floors[role] = aa(*arms)
                pair[role] = {b: median((arms[0][b], arms[1][b])) for b in arms[0]}
                if name in names:
                    calls, rows = zip(*(event[name] for arm in ("observed-a", "observed-b")
                                        for event in field_counts[case, role, arm].values()), strict=True)
                    counts[role] = (median(calls), median(rows))
                else:
                    counts[role] = ("", "")
            delta = difference(pair[mode], pair["native"])
            floor = floors[mode] + floors["native"]
            evidence.append({"case": case, "configuration": mode, "span": name,
                             "spark_ns": median(pair[mode].values()), "native_ns": median(pair["native"].values()),
                             "delta_ns": delta, "floor_ns": floor, "decision": decide(delta, floor),
                             "spark_calls": counts[mode][0], "native_calls": counts["native"][0],
                             "spark_rows": counts[mode][1], "native_rows": counts["native"][1]})
        costs.append({"case": case, "configuration": mode, "spark_ns": median(spark.values()),
                      "native_ns": median(native.values()), "reference_kernel_ns": median(ref.values()),
                      "spark_native_ns": gap, "spark_native_floor_ns": sf + nf,
                      "spark_native_decision": decide(gap, sf + nf),
                      "reference_native_ns": sem, "reference_native_floor_ns": nf,
                      "reference_native_decision": decide(sem, nf),
                      "spark_reference_ns": rem, "spark_reference_floor_ns": sf + nf,
                      "spark_reference_decision": decide(rem, sf + nf),
                      "paired_median_residual_ns": gap - sem - rem})
    assert len(costs) + sum(item["case"] in qualification["excluded"] for item in cfg["targets"]) == 90
    write_csv(costs_file, costs)
    write_csv(phases_file, evidence)


if __name__ == "__main__":
    assert len(sys.argv) == 6
    summarize(*map(Path, sys.argv[1:]))

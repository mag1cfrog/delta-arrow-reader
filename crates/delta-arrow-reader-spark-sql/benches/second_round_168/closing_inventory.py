"""Join the frozen 342 rows to the paired closing measurements."""

import argparse
import csv
import gzip
import json
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median

BENCHES = Path(__file__).resolve().parents[1]
REPORTS = BENCHES / "reports"
KEY = ("suite", "case", "configuration", "metric")


def read_csv(path):
    with path.open() as stream:
        return list(csv.DictReader(stream))


def key(row):
    return tuple(row[k] for k in KEY)


def floor(a, b):
    assert len(a) == len(b) == 9
    return max(abs(median(a) - median(b)), (max(a) - min(a)) / 2, (max(b) - min(b)) / 2)


def projections(raw, wanted):
    tracks = defaultdict(lambda: defaultdict(dict))
    with gzip.open(raw) as stream:
        next(stream)
        for line in stream:
            row = json.loads(line)
            if row["arm"] == "before":
                continue
            mode = row["cell"]["configuration"] if "cell" in row else row["configuration"]
            for event in row["records"]:
                name = event.get("id")
                if (name, mode) not in wanted or not event.get("samples"):
                    continue
                block = row["block"]
                arm = tracks[name, mode][row["arm"]]
                assert block not in arm
                samples = event["samples"]
                arm[block] = tuple(median(s[k] / s["input_rows"] for s in samples)
                                   for k in ("increment_ns", "projection_ns"))
    return tracks


def above_projection(track):
    ordered = {arm: [by_block[b] for b in range(1, 10)] for arm, by_block in track.items()}
    excess = median(v[0] for v in ordered["after"])
    noise = max(floor([v[i] for v in ordered["a"]], [v[i] for v in ordered["b"]]) for i in (0, 1))
    decision = "slower" if excess > noise else "faster" if excess < -noise else "within floor"
    return median(v[1] for v in ordered["after"]), excess, noise, decision


def join(args):
    original = read_csv(REPORTS / "second-round-168-macos-list.csv")
    assert len(original) == len({key(r) for r in original}) == 342
    history = {key(r): r for r in read_csv(args.table)}
    assert len(history) == 1722
    targeted = defaultdict(set)
    for row in read_csv(REPORTS / "second-round-168-x86-cells.csv"):
        if row["role"] == "target":
            targeted[row["suite"], row["case"], row["configuration"]].add(row["product_pr"])
    owners = read_csv(REPORTS / "second-round-1411-owner.csv")
    shared = {(r["case"], r["configuration"]): r["merged_path_prs"] for r in owners}
    missing_native = {(r["case"], r["configuration"]) for r in original
                      if r["comparison_basis"] != "Native statement"}
    assert len(missing_native) == 16
    repeat = projections(args.repeat, missing_native)
    statements = projections(args.statements, missing_native)
    rows = []
    for item in original:
        suite, name, mode, metric = key(item)
        observed = history[key(item)]
        native = (name, mode) not in missing_native
        changes = targeted[suite, name, mode]
        reference = "native" if native else "own projection"
        state = observed["final_native_status"] if native else "no equivalent native statement"
        gap = observed["final_native_delta"]
        noise = observed["final_native_floor"]
        verdict = state
        reference_cost = observed["final_native_or_projection"] if native else ""
        if not native:
            raw = statements if item["session"] == "statements" else repeat
            if (name, mode) in raw and observed["paired_final"]:
                reference_cost, gap, noise, verdict = above_projection(raw[name, mode])
            else:
                gap, noise, verdict = "", "", "unmeasured"
        if not verdict:
            verdict = "unmeasured"
        rows.append({"group": item["group"], "owner": item["owner"], "suite": suite, "case": name,
                     "configuration": mode, "metric": metric, "unit": item["unit"],
                     "baseline": observed["paired_original"], "staging": observed["paired_final"],
                     "paired_change": observed["final_minus_original"], "floor": observed["closing_floor"],
                     "decision": observed["closing_decision"], "native_state": state,
                     "comparison_reference": reference, "reference_cost": reference_cost,
                     "gap": gap, "reference_floor": noise, "reference_decision": verdict,
                     "target_product_prs": ",".join(sorted(changes, key=int)),
                     "owner_shared_path_prs": shared.get((name, mode), ""),
                     "session": observed["closing_session"], "reason": observed["closing_reason"]})
    target_groups = Counter(r["group"] for r in rows if r["target_product_prs"])
    assert target_groups == {"A": 4, "B": 28, "C": 12}
    with args.output.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("table", "repeat", "statements", "output"):
        parser.add_argument(argument, type=Path)
    join(parser.parse_args())

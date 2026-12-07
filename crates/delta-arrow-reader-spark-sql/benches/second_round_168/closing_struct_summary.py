"""Recompute the paired struct planning results and per-event admission tests."""
from collections import Counter
from pathlib import Path
from statistics import median
import csv
import gzip
import json
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "macos_baseline"))
from native import paired

ARMS = ("before", "after", "a", "b")
MODES = ("spark-off", "native-configured")
PHASES = ("logical_ns", "physical_ns", "total_ns")


def summarize(raw):
    slots = {}
    with gzip.open(raw, "rt") as stream:
        assert json.loads(next(stream))["kind"] == "session"
        for line in stream:
            observation = json.loads(line)
            assert observation["kind"] == "process" and observation["status"] == "ok"
            row, = observation["records"]
            assert row["id"] == "paired/struct_access"
            arm = observation["arm"]
            assert observation["source"] == ("original" if arm == "before" else "final")
            for logical, physical, total in zip(*(row[k] for k in PHASES), strict=True):
                assert total == logical + physical
            slot = row["configuration"], observation["build"], arm, observation["block"]
            assert slot not in slots and len(row["events"]) == 9
            metrics = {k: median(row[k]) for k in PHASES}
            counts = []
            for events in row["events"]:
                totals = Counter()
                calls = Counter()
                for name, nanos in events:
                    totals[name] += nanos
                    calls[name] += 1
                counts.append((totals, calls))
            slots[slot] = metrics, counts
    assert len(slots) == 144
    results = []
    for mode in MODES:
        for build in ("canonical", "profile"):
            def lookup(arm, block):
                return slots[mode, build, arm, block]

            def by_arm(get):
                return {arm: [get(*lookup(arm, block)) for block in range(1, 10)] for arm in ARMS}

            for phase in PHASES:
                values = by_arm(lambda metrics, _: metrics[phase])
                results.append(dict(mode=mode, build=build, metric=phase, **paired(values, 9)))
            if build == "canonical":
                continue
            names = {n for arm in ARMS for block in range(1, 10)
                     for _, calls in lookup(arm, block)[1] for n in calls}
            assert "clock/empty" in names
            clock = by_arm(lambda _, plan: median(t["clock/empty"] for t, c in plan))
            empty = max(median(clock["before"]), median(clock["after"]))
            for name in sorted(names):
                values = by_arm(lambda _, plan: median(t[name] for t, c in plan))
                calls = by_arm(lambda _, plan: median(c[name] for t, c in plan))
                presence = {arm: sum(count[name] > 0 for block in range(1, 10)
                                     for _, count in lookup(arm, block)[1]) for arm in ARMS}
                n = max(median(calls["before"]), median(calls["after"]))
                row = dict(mode=mode, build=build, metric=name, **paired(values, 9),
                           present_plans=sum(presence.values()), before_plans=presence["before"],
                           after_plans=presence["after"], calls_before=median(calls["before"]),
                           calls_after=median(calls["after"]), empty_ns=empty, overhead_ns=empty*n)
                physical = [r for r in results if r["metric"] == "physical_ns" and r["mode"] == mode]
                row["qualifies"] = (name.startswith("physical/")
                                    and all(r["decision"] == "slower" for r in physical)
                                    and row["delta"] > max(row["overhead_ns"], row["floor"]))
                results.append(row)
    return results


if __name__ == "__main__":
    rows = summarize(Path(sys.argv[1]))
    with Path(sys.argv[2]).open("w", newline="") as out:
        writer = csv.DictWriter(out, list(dict.fromkeys(k for row in rows for k in row)), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)

"""Recompute the closing phase differences from the three committed sample archives."""
from collections import defaultdict
from pathlib import Path
from statistics import median
import csv
import gzip
import json
import re
import sys

sys.dont_write_bytecode = True
BENCH = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCH / "macos_baseline"))
from native import paired

REPORTS = BENCH / "reports"
CASES = {
    ("paired/struct_access", "spark-off"),
    ("timestamp_ltz", "spark-off"), ("timestamp_ntz", "spark-off"), ("timestamp_ntz", "spark-on"),
}


def components(case, row):
    if case == "paired/struct_access":
        logical, physical, total = (row[k] for k in ("logical_ns", "physical_ns", "total_ns"))
        assert len(total) == 9 and all(l + p == t for l, p, t in zip(logical, physical, total, strict=True))
        return {"logical_ns": logical, "physical_ns": physical, "total_ns": total,
                "physical_over_logical": [p / l for l, p in zip(logical, physical, strict=True)]}
    values = defaultdict(list)
    assert len(row["samples"]) == 9
    for sample in row["samples"]:
        assert sample["rows"] == 6001215
        assert sample["query_complete_ns"] >= sample["execution_complete_ns"] >= sample["execution_first_batch_ns"]
        for field in ("planning_ns", "query_complete_ns", "execution_complete_ns", "execution_first_batch_ns"):
            values[field].append(sample[field])
        values["after_first_batch_ns"].append(sample["execution_complete_ns"] - sample["execution_first_batch_ns"])
        operators = sample["operator_metrics"]
        assert [op["operator"] for op in operators] == ["ProjectionExec", "ProjectionExec", "DeltaScanExec"]
        for label, op in zip(("outer", "inner"), operators[:2], strict=True):
            durations = re.findall(r'name: "expr_2_eval_time", time: Time \{ nanos: (\d+) \}', op["metrics"])
            assert len(durations) == 2
            values[label + "_expression_2_partition_ns"].append(sum(map(int, durations)))
    return values


def comparisons(session):
    values = defaultdict(dict)
    with gzip.open(REPORTS / f"second-round-1695-closing-{session}-samples.jsonl.gz") as raw:
        assert json.loads(next(raw))["kind"] == "session"
        for line in raw:
            observation = json.loads(line)
            cell = observation["cell"]
            case, mode = cell["id"], cell["configuration"]
            if (case, mode) not in CASES or cell["suite"] not in ("parsers", "planning_attribution"):
                continue
            assert observation["status"] == "ok"
            row, = observation["records"]
            source = observation.get("source", "")
            arm, block = observation["arm"], observation["block"]
            for metric, xs in components(case, row).items():
                series = values[case, mode, metric, source, arm]
                assert block not in series
                series[block] = median(xs)
    dimensions = sorted({k[:3] for k in values})
    roles = {
        "statements": [("", "")],
        "planning-history": [("original", "final"), ("original", "pr1711"),
                             ("pr1711", "pr1752"), ("pr1752", "final")],
        "parsers-history": [("original", "final"), ("start", "final"),
                            ("start", "pr1709"), ("pr1709", "final")],
    }[session]
    for left, right in roles:
        before, after = ("measured", "measured") if left else ("before", "after")
        for case, mode, metric in dimensions:
            def blocks(source, arm):
                series = values[case, mode, metric, source, arm]
                assert set(series) == set(range(1, 10))
                return [series[i] for i in range(1, 10)]
            arms = {"before": blocks(left, before), "after": blocks(right, after), "a": blocks(right, "a"), "b": blocks(right, "b")}
            yield dict(session=session, before_release=left or "original", after_release=right or "final",
                       case=case, mode=mode, metric=metric, **paired(arms, 9),
                       slower_blocks=sum(y > x for x, y in zip(arms["before"], arms["after"], strict=True)))


if __name__ == "__main__":
    rows = [r for session in ("statements", "planning-history", "parsers-history") for r in comparisons(session)]
    with (REPORTS / "second-round-1695-statement-phase-breakdown.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)

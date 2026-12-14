"""Summarize paired SQL or kernel timings. A positive delta means stock took longer."""

import csv
import gzip
from collections import defaultdict
from statistics import median
import sys


def summarize(path):
    samples = defaultdict(list)
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt") as file:
        reader = csv.DictReader(file)
        sql = "expr" in (reader.fieldnames or [])
        fields = ["ansi", "expr"] if sql else ["type", "shape", "rows", "workers", "op"]
        for row in reader:
            key = tuple(row[k] for k in fields)
            a, b = int(row["stock_ns"]), int(row["stock_repeat_ns"])
            stock = (a + b) / 2
            fork = int(row["fork_ns"])
            if sql:
                fork = (fork + int(row["fork_repeat_ns"])) / 2
                metrics = stock / 1e6, fork / 1e6
            else:
                rows = int(row["rows"]) * int(row["workers"]) * int(row["reps"])
                metrics = rows / stock, rows / fork
            samples[key].append((100 * (stock / fork - 1), 100 * abs(a - b) / stock, *metrics))

    if sql:
        expected = 30 if ("true", "a DIV b") in samples else 20
        unit = "ms"
    else:
        expected = 228 if any(key[-1] == "arrow_div" for key in samples) else 204
        unit = "grows_s"
    if len(samples) != expected or any(len(group) != 12 for group in samples.values()):
        raise ValueError(f"Incomplete run in {path}")
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow([*fields, "delta_pct", "noise_pct", f"stock_{unit}", f"fork_{unit}",
                     "slower_rounds", "flag"])
    for key, group in samples.items():
        delta, noise, stock, fork = map(median, zip(*group))
        slower = sum(sample[0] > 0 for sample in group)
        flagged = delta > max(5, noise) and slower >= 10
        writer.writerow([*key, round(delta, 2), round(noise, 2), round(stock, 4),
                         round(fork, 4), slower, flagged])


if __name__ == "__main__":
    summarize(sys.argv[1])

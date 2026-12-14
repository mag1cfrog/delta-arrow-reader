"""Summarize paired Arrow timings. A positive delta means stock took longer."""

import csv
import gzip
from collections import defaultdict
from statistics import median
import sys


def summarize(path):
    samples = defaultdict(list)
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt") as file:
        for row in csv.DictReader(file):
            key = (row["type"], row["shape"], row["rows"], row["workers"], row["op"])
            rows = int(row["rows"]) * int(row["workers"]) * int(row["reps"])
            a, b = int(row["stock_ns"]), int(row["stock_repeat_ns"])
            stock = (a + b) / 2
            fork = int(row["fork_ns"])
            samples[key].append((100 * (stock / fork - 1), 100 * abs(a - b) / stock,
                                 rows / stock, rows / fork))

    if len(samples) != 204 or any(len(group) != 12 for group in samples.values()):
        raise ValueError(f"Incomplete run in {path}")
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["type", "shape", "rows", "workers", "op", "delta_pct", "noise_pct",
                     "stock_grows_s", "fork_grows_s", "slower_rounds", "flag"])
    for key, group in samples.items():
        delta, noise, stock, fork = map(median, zip(*group))
        slower = sum(sample[0] > 0 for sample in group)
        flagged = delta > max(5, noise) and slower >= 10
        writer.writerow([*key, round(delta, 2), round(noise, 2), round(stock, 4),
                         round(fork, 4), slower, flagged])


if __name__ == "__main__":
    summarize(sys.argv[1])

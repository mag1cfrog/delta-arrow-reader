"""Interleave two persistent SQL drivers and check all output fingerprints."""

import csv
from itertools import permutations
from statistics import median
import subprocess
import sys

EXPRESSIONS = [
    "a + b", "a - b", "a * b", "a + nb", "x + y", "x - y", "x * y",
    "try_add(x, y)", "x DIV y", "make_ym_interval(yr, mo)",
]
UPSTREAM = [
    "a + CAST(b AS DECIMAL(18, 3))", "a DIV b", "a / b",
    "x DIV NULLIF(y, 7L)", "x DIV 7L",
]


def measure(driver, query):
    print(query, file=driver.stdin, flush=True)
    digest, plan, total = driver.stdout.readline().split()
    return digest, int(plan), int(total)


def compare(stock, fork, expressions=EXPRESSIONS):
    drivers = [stock, fork]
    # Give each process the same number of hot and cold starts across the six orders.
    orders = sorted(set(permutations((0, 0, 1, 1))))
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["ansi", "expr", "round", "digest", "stock_plan_ns", "stock_ns",
                     "stock_repeat_plan_ns", "stock_repeat_ns", "fork_plan_ns", "fork_ns",
                     "fork_repeat_plan_ns", "fork_repeat_ns"])
    for expr in expressions:
        for ansi in ("true", "false"):
            query = f"{ansi} {expr}"
            expected = measure(stock, query)[0]
            if expected != measure(fork, query)[0]:
                raise ValueError(f"Different outputs for {query}")
            deltas, noise = [], []
            for i, order in enumerate(orders * 2):
                times = [[], []]
                for slot in order:
                    digest, plan, total = measure(drivers[slot], query)
                    if digest != expected:
                        raise ValueError(f"Output changed during {query}")
                    times[slot].extend((plan, total))
                writer.writerow([ansi, expr, i, expected, *times[0], *times[1]])
                a, b = times[0][1::2]
                c, d = times[1][1::2]
                deltas.append(100 * ((a + b) / (c + d) - 1))
                noise.append(200 * abs(a - b) / (a + b))
            print(f"{query:32} {median(deltas):+6.1f}%  noise {median(noise):4.1f}%  "
                  f"slower {sum(d > 0 for d in deltas)}/12", file=sys.stderr)


if __name__ == "__main__":
    config = dict(stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    with subprocess.Popen([sys.argv[1]], **config) as stock, subprocess.Popen([sys.argv[2]], **config) as fork:
        compare(stock, fork, EXPRESSIONS + UPSTREAM if "--upstream" in sys.argv else EXPRESSIONS)

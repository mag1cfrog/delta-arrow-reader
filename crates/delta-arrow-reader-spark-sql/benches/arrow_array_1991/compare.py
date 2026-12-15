"""Paired #1991 measurements. Positive deltas mean the candidate took longer."""

import csv
import gzip
import itertools
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

SQL = (
    "a + b", "a - b", "a * b", "a + nb", "a - nb", "a * nb",
    "a + CAST(b AS DECIMAL(18, 3))", "a + CAST(2 AS DECIMAL(16, 2))",
    "a * CAST(1.25 AS DECIMAL(16, 2))", "x + y", "x - y", "x * y",
    "try_add(x, y)", "try_subtract(x, y)", "try_multiply(x, y)",
    "yr + mo", "yr - mo", "yr * mo", "x DIV y", "make_ym_interval(yr, mo)",
)
TYPES = ("i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "decimal")
ORDERS = sorted(set(itertools.permutations((0, 0, 1, 1)))) * 2
# Each pair lists the candidate first, then its baseline.
PAIRS = {
    "release": ("release-stock", "release-fork"),
    "arith": ("registry-fork", "release-fork"),
    "combined": ("registry-stock", "release-fork"),
    "registry": ("registry-stock", "registry-fork"),
    "main": ("main-stock", "main-fork"),
}


def cases(suite):
    if suite == "sql":
        return [f"{ansi} {expr}" for expr in SQL for ansi in ("true", "false")]
    if suite != "kernels":
        raise ValueError(f"Unknown suite {suite}")
    return [" ".join(parts) for parts in itertools.product(
        TYPES, ("dense", "slice", "null"), ("8192", "1000000"), ("1", "2"), ("add", "sub", "mul")
    )]


def measure(driver, query):
    print(query, file=driver.stdin, flush=True)
    fields = driver.stdout.readline().split()
    if len(fields) == 1 and not query.startswith(("true ", "false ")):
        return "", 0, int(fields[0])
    if len(fields) != 3 or len(fields[0]) != 16:
        raise RuntimeError(f"Driver failed on {query}")
    return fields[0], int(fields[1]), int(fields[2])


def run(suite, pair):
    options = dict(stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["case", "round", "digest", *(
        f"{version}{repeat}_{field}_ns" for version in ("stock", "fork")
        for repeat in ("", "_repeat") for field in ("plan", "total")
    )])
    candidate, baseline = PAIRS[pair]
    with subprocess.Popen([f"./{suite}-{candidate}"], **options) as stock, \
            subprocess.Popen([f"./{suite}-{baseline}"], **options) as fork:
        drivers = [stock, fork]
        for case in cases(suite):
            digest = measure(stock, case)[0]
            if measure(fork, case)[0] != digest:
                raise ValueError(f"Different outputs for {case}")
            for i, order in enumerate(ORDERS):
                times = [[], []]
                for arm in order:
                    actual, plan, total = measure(drivers[arm], case)
                    if actual != digest:
                        raise ValueError(f"Output changed for {case}")
                    times[arm].extend((plan, total))
                writer.writerow([case, i, digest, *times[0], *times[1]])
    if stock.returncode or fork.returncode:
        raise RuntimeError(f"Driver failed for {pair} {suite}")


def summarize(path, execution_only=False):
    samples = defaultdict(list)
    digests = {}
    opener = gzip.open if str(path).endswith(".gz") else open
    with opener(path, "rt") as file:
        for row in csv.DictReader(file):
            case = row["case"]
            if digests.setdefault(case, row["digest"]) != row["digest"]:
                raise ValueError(f"Different outputs for {case}")
            if int(row["round"]) != len(samples[case]):
                raise ValueError(f"Unexpected round for {case}")

            def elapsed(key):
                plan, total = int(row[key + "_plan_ns"]), int(row[key + "_total_ns"])
                if not 0 <= plan < total:
                    raise ValueError(f"Invalid timing for {case}")
                return total - plan if execution_only else total

            a, b = elapsed("stock"), elapsed("stock_repeat")
            stock = (a + b) / 2
            fork = (elapsed("fork") + elapsed("fork_repeat")) / 2
            samples[case].append((100 * (stock / fork - 1), 100 * abs(a - b) / stock,
                                  stock / 1e6, fork / 1e6))
    suite = "sql" if any(digests.values()) else "kernels"
    if set(samples) != set(cases(suite)) or any(len(s) != len(ORDERS) for s in samples.values()):
        raise ValueError(f"Incomplete sample in {path}")
    for case, group in samples.items():
        delta, noise, stock, fork = map(median, zip(*group))
        slower = sum(row[0] > 0 for row in group)
        yield case, delta, noise, stock, fork, slower, delta > max(5, noise) and slower >= 10


if __name__ == "__main__":
    if sys.argv[1] == "summary":
        writer = csv.writer(sys.stdout, lineterminator="\n")
        writer.writerow(["case", "delta_pct", "noise_pct", "stock_ms", "fork_ms", "slower_rounds", "flag"])
        for case, delta, noise, stock, fork, slower, flag in summarize(Path(sys.argv[2]), "--execution" in sys.argv):
            writer.writerow([case, round(delta, 2), round(noise, 2), round(stock, 4), round(fork, 4), slower, flag])
    else:
        run(*sys.argv[1:])

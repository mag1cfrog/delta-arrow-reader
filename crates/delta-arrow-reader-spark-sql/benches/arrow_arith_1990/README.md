# Keep the Arrow arithmetic override for now (#1990)

Published `arrow-arith` 60.2.0 gave the same results as staging, but replacing
it increased the time to plan and collect a million-row decimal projection
by 48% to 67% on an M2 Max. The cost also showed up in BIGINT `DIV` with
ANSI off. Keep the fork while we investigate those two paths.

Before removing the override, repeat the SQL comparison on the two-core
Linux worker. Start with `SELECT a + b FROM t` on two non-NULL DECIMAL(16,2)
columns. Check the [decimal planner](../../vendor/sail/crates/sail-plan/src/function/scalar/math.rs)
and [legacy integer division](../../vendor/sail/crates/sail-plan/src/function/scalar/integer_divide.rs)
separately. Any local optimization needs to preserve decimal precision,
scale, overflow behavior and NULL handling. Recheck with the next Arrow
or Rust release before adding engine code.

## Spark SQL

The two release builds used the same staging sources. The candidate
lockfile added only the registry source and checksum for `arrow-arith`.
Both passed all 81 tests in `try_numeric_arithmetic`, `decimal_integer_overflow`,
`values_decimal`, `integer_div_names`, `make_ym_interval` and
`real_delta_integration`. These include Spark 4.2.0 fixtures, native DataFusion
controls and registered Delta tables.

The table shows the median change in total query time with stock Arrow.
Positive numbers mean stock took longer. Bold cells passed the slowdown
threshold in both runs for that ANSI mode.

| Expression | ANSI on, run 1 | ANSI on, run 2 | ANSI off, run 1 | ANSI off, run 2 |
| --- | ---: | ---: | ---: | ---: |
| `a + b` | **+62.2%** | **+62.0%** | **+55.7%** | **+67.1%** |
| `a - b` | **+63.8%** | **+65.5%** | **+58.8%** | **+60.0%** |
| `a * b` | **+47.6%** | **+49.1%** | **+55.2%** | **+47.7%** |
| `a + nb` | +0.3% | +0.1% | +0.9% | +1.1% |
| `x + y` | +3.5% | +8.5% | +3.1% | +2.9% |
| `x - y` | +4.1% | +2.6% | +4.7% | +2.1% |
| `x * y` | +2.6% | +0.2% | +8.3% | +3.2% |
| `try_add(x, y)` | +2.1% | +0.5% | +0.0% | +3.7% |
| `x DIV y` | +5.5% | +4.5% | **+49.2%** | **+33.5%** |
| `make_ym_interval(yr, mo)` | +3.9% | +16.6% | +8.5% | +1.8% |

In run 1, ANSI decimal addition took 1.78 ms with the fork and 2.86 ms
with stock Arrow. Across the six dense decimal cases in both runs,
stock took 68% to 94% longer when we excluded planning. Nullable addition
took almost the same time in both builds.

The large difference in Arrow's checked BIGINT kernels below did not carry
over to ordinary BIGINT SQL. For example, [SparkCheckedArithmetic](../../vendor/sail/crates/sail-function/src/scalar/math/spark_checked_arithmetic.rs)
already handles successful same-width integer arrays locally for ANSI and
TRY operations. The isolated DIV calculation also missed the slowdown
seen in the full ANSI-off query. That difference still needs investigation.

### SQL inputs and timing

The [driver](sql.rs) registers one in-memory partition with 128 batches of
8,192 rows each. Columns `a` and `b` are DECIMAL(16,2). Column `nb` repeats
`b` with one NULL every 13 rows in each batch. Columns `x` and `y` are BIGINT
and `yr` and `mo` are INT. Divisors are nonzero. We time planning and
collecting `SELECT <expression> AS v FROM t` on one thread. This excludes
input creation, storage I/O and result checks. All 20 combinations matched
on row count and fingerprints of schema, validity and values.

An initial schedule gave the stock process more calls than the fork and
skewed the BIGINT controls. The [paired comparison](compare_sql.py) warms
both processes and runs each twice per round in all six possible orders,
twice each. We compare the two mean times within each round. We flag a
slowdown if its median exceeds 5% and the median relative gap between
stock repeats, and stock takes longer in at least 10 of 12 rounds.
[Run 1](sql-1.csv.gz) and [run 2](sql-2.csv.gz) include planning and total
nanoseconds for every call in those rounds.

## Arrow kernels

The two release runs used an Apple M2 Max on macOS 26.7.3, Rust 1.96.0
and AC power in High Power mode. We ran one and two worker threads.
This Mac has 12 cores. The two-worker runs do not establish Linux CI performance.

Each row shows the median percentage change in elapsed time across
the indicated cases. Positive values mean stock Arrow took longer.
The last column counts cases that passed the slowdown threshold in both runs.

| Kernel | Run 1 | Run 2 | Slower in both |
| --- | ---: | ---: | ---: |
| Int8 | -3.5% | -2.3% | 0/24 |
| Int16 | -6.9% | -7.4% | 0/24 |
| Int32 | +11.5% | +11.5% | 16/24 |
| Int64 | +266.3% | +264.7% | 24/24 |
| Decimal128 | +115.1% | +113.6% | 24/24 |
| MAKE_YM_INTERVAL calculation | +8.3% | +7.4% | 7/8 |
| BIGINT DIV calculation | 0.0% | +0.5% | 0/8 |
| All nullable controls | +0.2% | 0.0% | 4/68 |

The first five rows cover checked add, subtract and multiply without NULLs.
For example, one worker adding 8,192 dense BIGINTs processed 0.91 billion
rows/s with stock Arrow and 2.88 billion with the fork in run 1.
The four flagged nullable controls were Decimal128 additions. They take
the same source path, so we cannot attribute their gap to the changed loop.

All 340 successful results and [allocation measurements](allocations.csv.gz)
matched. Adding a million dense BIGINTs took three allocation requests for
8,000,168 bytes in both versions. All 384 overflow errors and 384 cases
where a NULL masked the overflow also matched.

The [staging loop](https://github.com/mag1cfrog/delta-arrow-reader/blob/6894b5e2b4d4ae44bcdf9dd909e3e35310e78b49/crates/delta-arrow-reader-spark-sql/vendor/dependencies/arrow-arith/src/arity.rs#L371-L399)
writes each value to its final position and sets the output length once.
In this ARM64 release binary, stock Arrow's checked 64-bit addition loop
still stores the length on every row. Both implementations allocate the
same amount of space.

[Raw timings for run 1](kernels-1.csv.gz) and [run 2](kernels-2.csv.gz)
include both stock samples for each round.

### Method

Both versions of `arrow-arith` 60.2.0 run in one release binary on the same
arrays. Both use staging's `arrow-array`, so [#1991](https://github.com/mag1cfrog/delta-arrow-reader/issues/1991)
cannot change the comparison. Only batches without NULLs take the changed loop.

- Compare checked addition, subtraction and multiplication for all four
  signed integer widths and Decimal128(16, 2). Also exercise the array
  calculations from [DIV](../../vendor/sail/crates/sail-plan/src/function/scalar/integer_divide.rs)
  and [MAKE_YM_INTERVAL](../../vendor/sail/crates/sail-function/src/scalar/datetime/spark_make_ym_interval.rs)
  through each version of `try_binary`.
- Check types, validity and values on dense and nullable arrays, both whole
  and sliced at offset three. Use 0, 1, 33, 8,192 and 1,000,000 rows.
  A separate build counts allocation requests and bytes, including reallocations.
- Force positive and negative integer overflow in the first or last row of
  batches of 33 and 8,192 rows. Compare error variants and messages. Repeat with
  the offending operand masked by a NULL.
- Time dense arrays, their slices and nullable controls at both large sizes.
  Each worker warms both versions, then processes at least four million
  rows per sample, including output allocation and drop. With two workers,
  divide their combined row count by the longer elapsed time.
- In each of 12 rounds, run stock twice and the fork once. Rotate through
  all six orders twice. Compare the mean stock time to the fork in each
  round. Estimate noise from the absolute difference between the two stock
  times divided by their mean. Flag a case if its median slowdown exceeds
  both 5% and median noise and stock is slower in at least 10 rounds.

## Replay

Run from the Spark SQL crate with Rust 1.96.0, Bash, Python 3 and the
[baseline commit](https://github.com/mag1cfrog/delta-arrow-reader/commit/6894b5e2b4d4ae44bcdf9dd909e3e35310e78b49)
available in Git. The kernel script extracts both Arrow forks and the lockfile from
that commit. The SQL script measures the current Spark crate with and
without the `arrow-arith` override. Both write to fresh directories under
`target/` and print their paths. Run them separately on an idle machine.

```sh
bash benches/arrow_arith_1990/run.sh
bash benches/arrow_arith_1990/run_sql.sh
```

To inspect the recorded medians without rebuilding, run
`python3 benches/arrow_arith_1990/summarize.py benches/arrow_arith_1990/kernels-1.csv.gz`.

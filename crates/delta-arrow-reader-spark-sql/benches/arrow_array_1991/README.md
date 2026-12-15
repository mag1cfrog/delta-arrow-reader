# Arrow overflow formatting in Spark SQL (#1991)

Keep the `arrow-array` fork on staging until a compatible Arrow release includes the
new arithmetic kernels. Removing just this fork from 60.2.0 slowed 10 of
40 SQL cases. Removing both Arrow arithmetic forks together still slowed
seven. On [Arrow main](https://github.com/apache/arrow-rs/commit/013a4bbac6ada1f63a2782b2d4ec0160c200fc3e),
removing our formatter caused no repeatable slowdown in 40 queries or 324
kernel cases.

Retest [#1991](https://github.com/mag1cfrog/delta-arrow-reader/issues/1991)
and [#1990](https://github.com/mag1cfrog/delta-arrow-reader/issues/1990)
together on the two-core Linux runner when that release is available.
Keep a separate comparison for each override. Their costs do not add up.

## Spark SQL

With ANSI on, adding two decimal columns over 1,048,576 rows took 1.77 ms
on staging and 2.81 ms without the formatter in run 1. Adding a decimal
constant took 1.79 ms and 3.30 ms. The same ten decimal cases were slower
in all 24 rounds across both runs, even when we excluded planning.

Each cell shows the percentage change in total query time for runs 1 and 2.
Positive numbers mean the query took longer. Bold cells passed the
[slowdown threshold](#how-to-read-the-results) in both runs. The first
three comparisons start from staging with both patches. "Drop array"
removes the `arrow-array` formatter and "Drop arith" removes the
`arrow-arith` loop. The last column compares two builds of main that
differ only in the formatter.

| Expression | ANSI | Drop array | Drop arith | Drop both | Drop array on main |
| --- | --- | ---: | ---: | ---: | ---: |
| `a + b` | on | **+57.9% / +62.9%** | **+62.2% / +69.6%** | +4.5% / +9.9% | +0.7% / -0.5% |
| `a + b` | off | **+66.5% / +62.7%** | **+56.5% / +65.4%** | +4.1% / +10.7% | +2.3% / -0.2% |
| `a - b` | on | **+60.1% / +73.5%** | **+58.5% / +67.0%** | **+8.4% / +6.8%** | +5.4% / +3.8% |
| `a - b` | off | **+60.4% / +55.5%** | **+66.4% / +66.5%** | **+5.5% / +9.3%** | +0.5% / +0.4% |
| `a * b` | on | **+29.3% / +24.1%** | **+50.6% / +56.1%** | +2.2% / +2.3% | +2.2% / +0.3% |
| `a * b` | off | **+26.9% / +26.9%** | **+46.1% / +52.5%** | +1.9% / +5.7% | +0.7% / +1.8% |
| `a + CAST(2 AS DECIMAL(16, 2))` | on | **+85.6% / +92.6%** | -2.0% / +5.1% | **+99.8% / +77.9%** | +0.8% / +6.8% |
| `a + CAST(2 AS DECIMAL(16, 2))` | off | **+94.8% / +87.2%** | +3.5% / +2.8% | **+102.5% / +76.6%** | +0.5% / +4.3% |
| `a * CAST(1.25 AS DECIMAL(16, 2))` | on | **+80.4% / +83.0%** | -3.4% / +5.1% | **+73.8% / +70.2%** | +2.7% / +6.7% |
| `a * CAST(1.25 AS DECIMAL(16, 2))` | off | **+86.0% / +77.0%** | +4.1% / +1.8% | **+89.4% / +70.5%** | +3.6% / +6.3% |
| `x DIV y` | on | +2.5% / +1.6% | +7.5% / +5.9% | +2.5% / +6.6% | +1.9% / +4.1% |
| `x DIV y` | off | -0.5% / +5.8% | **+44.3% / +46.5%** | **+27.7% / +29.9%** | +2.0% / -0.8% |
| `make_ym_interval(yr, mo)` | on | -0.6% / 0.0% | **+10.4% / +12.7%** | +9.9% / +9.4% | +5.7% / +6.3% |
| `make_ym_interval(yr, mo)` | off | -1.8% / +5.5% | **+9.5% / +9.9%** | +4.1% / +5.6% | +2.6% / +6.0% |

## Why dropping both does not solve it

On published `arrow-arith`, removing the formatter cut the time for
`a + b` by 33% to 35%. That recovered most of the loss from removing
`arrow-arith` alone. But adding a decimal constant still took 77% to 103%
longer without both forks than on staging. ANSI-off BIGINT `DIV` also
took 28% to 30% longer.

Arrow 60.2.0 [uses different loops for columns and constants](https://github.com/apache/arrow-rs/blob/5d46410e46b2f5c09fc5dbdef856efcc28541c85/arrow-arith/src/numeric.rs#L305-L319).
The #1990 patch changes `try_binary` for two columns. A constant uses
`try_unary`, so the #1990 patch never runs there. Both paths call the
checked arithmetic methods changed by #1991.

On main, [decimal arithmetic](https://github.com/apache/arrow-rs/blob/013a4bbac6ada1f63a2782b2d4ec0160c200fc3e/arrow-arith/src/numeric.rs#L1738-L1783)
can check overflow while computing a batch. Successful batches can skip
the checked methods that construct error messages. This comparison isolates
the formatter on main. It does not measure the total cost of upgrading Arrow
or resolve the separate [BIGINT division question](https://github.com/mag1cfrog/delta-arrow-reader/issues/2085).

## Arrow kernels

The percentages are medians across the indicated cases in each run.
Counts in parentheses show how many cases slowed down in both runs.
The type and layout rows overlap.

| Inputs | Drop array | Drop arith | Drop both | Drop array on main |
| --- | ---: | ---: | ---: | ---: |
| All | +11.5% / +11.6% (164/324) | +3.5% / +3.4% (139/324) | +10.0% / +11.5% (165/324) | +0.2% / 0.0% (0/324) |
| Int32 | +12.3% / +12.2% (23/36) | +6.2% / +5.0% (15/36) | +43.6% / +41.6% (24/36) | +0.3% / +0.1% (0/36) |
| Int64 | +19.8% / +24.2% (26/36) | +184.8% / +198.2% (24/36) | +47.4% / +45.3% (24/36) | +0.2% / -0.3% (0/36) |
| Decimal128 | +19.0% / +22.9% (20/36) | +89.2% / +91.3% (24/36) | -1.7% / -1.4% (5/36) | -0.1% / 0.0% (0/36) |
| Dense | +32.6% / +33.6% (80/108) | +12.1% / +12.2% (70/108) | +68.5% / +69.7% (83/108) | +0.1% / 0.0% (0/108) |
| Sliced | +32.8% / +35.2% (80/108) | +12.2% / +11.9% (69/108) | +66.7% / +69.6% (82/108) | +0.4% / +0.1% (0/108) |
| Nullable | -3.3% / -3.5% (4/108) | +0.1% / 0.0% (0/108) | -3.4% / -2.7% (0/108) | +0.1% / +0.1% (0/108) |


## What changed between builds

Staging [moves overflow formatting](https://github.com/mag1cfrog/delta-arrow-reader/blob/ba3e3d168ede52bf981aad93b0411a4c3a2f586d/crates/delta-arrow-reader-spark-sql/vendor/dependencies/arrow-array/src/arithmetic.rs#L174-L222)
out of checked addition, subtraction and multiplication. Both implementations
format a message only on error. Moving that code can change the machine
code for successful rows.

We tested all four combinations of the two Arrow overrides on 60.2.0.
Removing an override added only the registry source and archive checksum
for that crate to the staging lockfile. Each build passed all 82 tests in
`try_numeric_arithmetic`, `decimal_integer_overflow`, `values_decimal`,
`integer_div_names`, `make_ym_interval` and `real_delta_integration`. These
cover Spark 4.2.0 fixtures, native DataFusion queries and Delta scans.

We also built [Arrow main at 013a4bba](https://github.com/apache/arrow-rs/commit/013a4bbac6ada1f63a2782b2d4ec0160c200fc3e)
with and without our formatter. Both builds used that revision's
`arrow-array`, `arrow-arith`, `arrow-buffer`, `arrow-data`, `arrow-schema`
and `arrow-bit-utils`. All other overrides, including `arrow-cast`, stayed
fixed. The lockfiles matched, and only `arrow-array/src/arithmetic.rs`
differed between the two source trees. Upstream has the same version of
that file on 60.2.0 and the pinned main commit.

All six builds agreed on 40 SQL outputs, including the schema and NULLs.
Each build also passed 324 kernel checks, 672 exact overflow variant and
message checks and 672 cases with a NULL in the failing row. We tested
positive and negative overflow where applicable, in the first or last row
of a batch of 33 or 8,192 rows.

## How to read the results

We used Rust 1.96.0 in release mode on a 12-core Apple M2 Max running
macOS 26.7.3 on AC power in High Power mode. Two workers on this machine
do not predict performance on the two-core Linux runner. We repeated
the five runs that overlapped with other Rust jobs and used the
replacement samples in the tables and downloads.

- The [SQL driver from #2083](https://github.com/mag1cfrog/delta-arrow-reader/blob/eaf0d5c8caefd765a696550e429c5c116a723200/crates/delta-arrow-reader-spark-sql/benches/arrow_arith_1990/sql.rs)
  runs `SELECT <expression> AS v FROM t` in both ANSI modes. It plans and
  collects 128 in-memory batches of 8,192 rows on one thread. It hashes
  schemas, validity bits and visible values after the timer stops.
  `a`, `b` and `nb` are DECIMAL(16, 2), with every 13th value in `nb`
  set to NULL. `x` and `y` are BIGINT. `yr` and `mo` are INT.
- The [kernel driver](kernels.rs) calls Arrow's checked add, subtract and
  multiply on all four signed and unsigned integer widths and Decimal128(38, 10).
  It checks the output against scalar arithmetic before timing. Each worker
  processes at least two million rows per sample, in batches of 8,192 or
  1,000,000. Inputs are dense, sliced at offset three, or nullable on the
  right. The timer includes allocating and dropping results. With two workers
  we take the longer elapsed time after a warmup and barrier.
- [Each run](compare.py) warms both builds, then measures each twice per round
  for 12 rounds. Each of the six possible orders occurs twice. For each case
  we report the median percentage change in elapsed time from the baseline to
  the candidate, using the two means within each round. To estimate noise,
  we divide the absolute difference between the two candidate times by
  their mean.
- We count a slowdown if the median exceeds both 5% and the median noise,
  and the candidate takes longer in at least 10 of 12 rounds. The same
  case must meet all three conditions in both runs.

The CSV columns use `stock` for the candidate and `fork` for its baseline.
The [driver](compare.py) defines the pairs and exact SQL expressions.

| Pair | Change from the baseline | SQL | Kernels |
| --- | --- | --- | --- |
| `release` | Drop only `arrow-array` from staging | [run 1](release-sql-1.csv.gz), [run 2](release-sql-2.csv.gz) | [run 1](release-kernels-1.csv.gz), [run 2](release-kernels-2.csv.gz) |
| `arith` | Drop only `arrow-arith` from staging | [run 1](arith-sql-1.csv.gz), [run 2](arith-sql-2.csv.gz) | [run 1](arith-kernels-1.csv.gz), [run 2](arith-kernels-2.csv.gz) |
| `combined` | Drop both from staging | [run 1](combined-sql-1.csv.gz), [run 2](combined-sql-2.csv.gz) | [run 1](combined-kernels-1.csv.gz), [run 2](combined-kernels-2.csv.gz) |
| `registry` | Drop `arrow-array` with `arrow-arith` already on crates.io | [run 1](registry-sql-1.csv.gz), [run 2](registry-sql-2.csv.gz) | [run 1](registry-kernels-1.csv.gz), [run 2](registry-kernels-2.csv.gz) |
| `main` | Drop `arrow-array` on upstream main | [run 1](main-sql-1.csv.gz), [run 2](main-sql-2.csv.gz) | [run 1](main-kernels-1.csv.gz), [run 2](main-kernels-2.csv.gz) |

## Replay

From the Spark SQL crate, run the following on an idle machine with Bash,
Python 3, curl, Rust 1.96.0 and [the staging commit](https://github.com/mag1cfrog/delta-arrow-reader/commit/ba3e3d168ede52bf981aad93b0411a4c3a2f586d)
available in Git. The script prints a fresh directory under `target/` for
the builds and samples. It downloads the pinned Arrow archive and verifies
the SQL driver by SHA-256.

```sh
bash benches/arrow_array_1991/run.sh
```

To inspect the saved samples without rebuilding, run the following from
the Spark SQL crate. Add `--execution` to exclude planning from SQL timings.

```sh
cd benches/arrow_array_1991
python3 compare.py summary release-sql-1.csv.gz
```

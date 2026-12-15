# Can Arrow main replace our arithmetic fork? (#1990)

Keep the override for now. Arrow main closes most of the gap we saw with
[published 60.2.0](README.md). Only one SQL case consistently benefited
from the patch. With ANSI off and no NULLs in either BIGINT column,
`x DIV y` took 31% to 33% longer on main than on staging. On the M2 Max,
that worked out to 0.6 to 0.7 ms per 1,048,576 rows.

Repeat that case on the two-core Linux runner with the first compatible
Arrow release containing the new arithmetic kernels. Check how often the
tests run that expression before deciding whether the cost warrants an
optimization in Spark's integer division code. The decimal results give us
no reason to maintain a local decimal implementation.

## Spark SQL

Columns `a` and `b` are DECIMAL(16,2). Column `nb` is `b` with a NULL every
13 rows. Columns `x` and `y` are BIGINT. All divisors start out nonzero.
`NULLIF(y, 7L)` introduces NULLs and `7L` tests a constant.

Each cell shows the median change in planning plus collection time for
run 1 and run 2. Positive values mean main took longer. Bold cells passed
the slowdown threshold in both runs. The last column compares main with
the same Arrow revision plus our output loop.

| Expression | ANSI | Main vs staging | Main vs patched main |
| --- | --- | ---: | ---: |
| `a + b` | on | -3.2% / -3.5% | +1.0% / +5.5% |
| `a + b` | off | -4.5% / -8.8% | -0.8% / +0.3% |
| `a - b` | on | -5.6% / -11.6% | -1.0% / +2.4% |
| `a - b` | off | -5.0% / -3.2% | -0.4% / +1.5% |
| `a * b` | on | +7.3% / +5.0% | -0.8% / -0.5% |
| `a * b` | off | +4.9% / +7.3% | +0.0% / +1.1% |
| `a + nb` | on | -28.2% / -28.2% | +1.7% / +1.2% |
| `a + nb` | off | -25.9% / -28.0% | +1.1% / +1.9% |
| `a + CAST(b AS DECIMAL(18, 3))` | on | -41.6% / -39.6% | -0.8% / +2.5% |
| `a + CAST(b AS DECIMAL(18, 3))` | off | -40.6% / -42.5% | -1.1% / -1.9% |
| `a DIV b` | on | +0.5% / +2.0% | +0.3% / +1.0% |
| `a DIV b` | off | -0.2% / -0.1% | +0.6% / +0.9% |
| `a / b` | on | -0.3% / -0.8% | +0.6% / -0.6% |
| `a / b` | off | +0.5% / +0.6% | -0.4% / -0.6% |
| `x DIV y` | on | +1.2% / +5.7% | +1.9% / +4.4% |
| `x DIV y` | off | **+32.6% / +30.8%** | **+30.5% / +37.5%** |
| `x DIV NULLIF(y, 7L)` | on | -0.2% / +6.3% | +0.9% / +1.1% |
| `x DIV NULLIF(y, 7L)` | off | +4.3% / +0.6% | +1.1% / -0.5% |
| `x DIV 7L` | on | +2.4% / -2.8% | +8.5% / +6.6% |
| `x DIV 7L` | off | +2.0% / +0.7% | +4.2% / +4.5% |
| `x + y` | on | +4.0% / -4.6% | -3.3% / +0.9% |
| `x + y` | off | +1.4% / +4.5% | +3.5% / +0.7% |
| `x - y` | on | +4.0% / +6.1% | +5.0% / -1.3% |
| `x - y` | off | +1.5% / +6.0% | +7.3% / -1.2% |
| `x * y` | on | -3.5% / -1.0% | +12.7% / +8.3% |
| `x * y` | off | -1.1% / -3.1% | +3.0% / -1.6% |
| `try_add(x, y)` | on | -9.6% / -5.3% | +6.7% / -0.3% |
| `try_add(x, y)` | off | +0.3% / +3.3% | -3.3% / +2.4% |
| `make_ym_interval(yr, mo)` | on | +6.6% / +2.0% | +8.5% / +5.6% |
| `make_ym_interval(yr, mo)` | off | +4.6% / +7.7% | +3.5% / +8.3% |

### Decimal arithmetic

Arrow added fast paths for checked [decimal](https://github.com/apache/arrow-rs/pull/12062)
and [integer](https://github.com/apache/arrow-rs/pull/12058) addition,
subtraction and multiplication. Successful batches can bypass the
[generic fallible loop](https://github.com/apache/arrow-rs/blob/565d3b38d74aec989d93499da4a88c0a4a429eb4/arrow-arith/src/numeric.rs#L1737-L1783)
that we changed.

With published 60.2.0, adding two decimal columns took 56% to 67% longer
than staging. Main took 3% to 9% less time. The biggest gains came from
nullable addition (26% to 28% less time) and addition with different scales
(40% to 43% less time). Multiplication still took about 5% to 7% longer
than staging. Restoring the loop on main did not recover that difference.
Decimal `DIV` and `/` stayed within about 2% of staging.

### BIGINT division

With ANSI off, Spark [guards against zero](../../vendor/sail/crates/sail-plan/src/function/scalar/math.rs#L2316-L2323)
and [uses wrapping division](../../vendor/sail/crates/sail-plan/src/function/scalar/integer_divide.rs#L69-L134)
through `try_binary` for two columns. A batch with NULLs takes a different
loop. A constant divisor uses a unary operation. With ANSI on, BIGINT
division calls Arrow's `numeric::div` directly.

Main took longer than staging in all 24 rounds on ANSI-off `x DIV y`. In run 1, the
median was 2.67 ms on main and 2.06 ms on staging. In run 2, it was
2.56 ms and 1.88 ms. Excluding planning, main took 47% and 50% longer.

Main also took longer than patched main in all 24 rounds. Removing just the loop
change added 30.5% and 37.5% to the total time. No other SQL case met
the slowdown threshold in both runs of that comparison.

The ARM64 code for `SparkIntegerDivide` shows the difference inside
`try_binary_no_nulls`. Upstream stores a result and updates
the buffer length on every row. The patched build stores each result
and sets the length once at the end. The isolated legacy DIV calculation
below misses most of the SQL difference. Use the SQL query when deciding
whether to drop the patch.

## Checks

- All 30 SQL cases returned matching fingerprints across the three builds.
  The main build passed all 81 tests in the [six release suites](README.md#spark-sql).
- The standalone comparison matched 380 successful outputs, 384 integer
  overflow errors and 384 results where a NULL masked an overflow.
- [Allocation counts and bytes](upstream/allocations.csv.gz) matched at
  8,192 and 1,000,000 rows. Main requested fewer bytes for the small
  add, subtract and multiply cases. All division allocations matched.

## Arrow kernels

Each row gives the median percentage change across cases in the group.
The last column counts cases that met the slowdown threshold in both
runs. Only the final row includes inputs with NULLs.

| Kernel | Main vs staging | Slower in both runs |
| --- | ---: | ---: |
| Decimal128 add | -44.9% / -46.7% | 0/8 |
| Decimal128 subtract | -47.3% / -47.1% | 0/8 |
| Decimal128 multiply | 0.0% / +2.6% | 3/8 |
| Decimal128 Arrow division | +2.0% / +1.9% | 0/8 |
| BIGINT legacy DIV calculation | +0.3% / +1.1% | 0/8 |
| Int64 Arrow division | +6.2% / +7.1% | 3/8 |
| Int8 add, subtract, multiply | -90.2% / -89.8% | 0/24 |
| Int16 add, subtract, multiply | -82.9% / -82.5% | 0/24 |
| Int32 add, subtract, multiply | -70.1% / -70.0% | 0/24 |
| Int64 add, subtract, multiply | -23.5% / -23.5% | 0/24 |
| MAKE_YM_INTERVAL calculation | +11.4% / +13.8% | 6/8 |
| All nullable inputs | -59.9% / -57.8% | 0/76 |

The interval calculation, Arrow Int64 division and Decimal128 multiplication
showed repeatable slowdowns in some kernel cases. None met the same
threshold in both SQL runs. The standalone comparison also changes
upstream arithmetic code, so it cannot isolate the cause.

## What changed between builds

The [staging baseline](https://github.com/mag1cfrog/delta-arrow-reader/commit/6894b5e2b4d4ae44bcdf9dd909e3e35310e78b49)
uses the local `arrow-arith` 60.2.0 fork. We built the same Spark SQL crate
twice more with [Arrow main at 565d3b38](https://github.com/apache/arrow-rs/tree/565d3b38d74aec989d93499da4a88c0a4a429eb4).

- **Main** uses upstream `arrow-arith` source and the `arrow-buffer` and
  `arrow-bit-utils` code it needs. All other SQL dependencies stayed fixed,
  including the [arrow-array override](https://github.com/mag1cfrog/delta-arrow-reader/issues/1991).
- **Patched main** uses the same lockfile and source except for staging's
  [output loop](../../vendor/dependencies/arrow-arith/src/arity.rs#L371-L399).
  Upstream's `arity.rs` still matches the published 60.2.0 file byte for byte.
  This pair isolates what we gain by carrying that patch forward.

The standalone kernel comparison uses upstream's entire Arrow dependency
graph for both versions of `arrow-arith`. The SQL comparison changes
only the three Arrow crates listed above.

## How to read the samples

We used Rust 1.96.0 release builds on an Apple M2 Max running macOS 26.7.3
on AC power in High Power mode. The SQL driver uses one thread and one
in-memory partition of 128 batches of 8,192 rows. Each sample times planning
and collecting 1,048,576 rows. Kernels run with one and two workers.
These results do not measure the two-core Linux CI runner.

We repeated runs when we detected another Cargo job during timing.
We used the [same 12-round comparison](README.md#sql-inputs-and-timing) as
the published release. In each SQL round we compare the average of two
main timings with the average of two timings from the other build.
Kernel rounds use two main timings and one staging timing. We flag a
slowdown if the median percentage increase exceeds both 5% and the median
relative gap between main repeats, and main takes longer in at least
10 of 12 rounds.

In the [raw CSV files](upstream/), `stock` means main. The `fork` columns
refer to staging for `vs-staging` and `kernels`, and patched main for
`vs-patched`. We check schema, row count, NULL positions and visible values
outside the SQL timer. Bytes under a NULL can differ between builds.

## Replay

From `crates/delta-arrow-reader-spark-sql` on this revision, use Bash,
curl, tar, Rust 1.96.0 and Python 3. The [script](run_upstream.sh) downloads
the pinned source and builds in a fresh directory under `target/`. Run it
on an idle machine.

```sh
bash benches/arrow_arith_1990/run_upstream.sh
```

To inspect a saved run without rebuilding, pass a timing file to the
summary script. SQL times are in milliseconds and kernel rates are in
billions of rows per second.

```sh
cd benches/arrow_arith_1990
python3 summarize.py upstream/vs-staging-1.csv.gz
python3 summarize.py upstream/vs-patched-1.csv.gz
python3 summarize.py upstream/kernels-1.csv.gz
```

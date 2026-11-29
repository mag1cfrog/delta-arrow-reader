# Paired DOUBLE NULLIF preparation on macOS (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `482672e6`,
candidate product `e61a6ca6`.

## Apple Silicon, native macOS

The [phase attribution](nullif-620-macos-attribution.md) records
the work done before comparing two DOUBLE operands. The candidate
uses the existing native NULLIF when comparison normalization can
leave equality unchanged. It retains the earlier comparison path
for inputs that can require normalization. The original left value
is still the result wherever equality is false or NULL.

Compare all 72 dedicated NULLIF shapes and the general BIGINT
function, each in native SQL and both ANSI modes. Use the #1560
case order by decreasing baseline difference per input row. Run
both builds and two staging A/A arms per cell in one session.
Reverse cell and arm order on every other block. Retain nine
samples per process for nine blocks. The session is bounded at
120 minutes and each process at three minutes.

Run on mains with High Power and caffeinate. Schedule this session
after local builds and tests finish. The adapter sets and verifies
user-interactive QoS on driver and worker threads to favor the
performance cores. It omits macOS equivalents for Linux CPU
pinning, the address-space limit and peak RSS.

Both builds must pass the exact 72-shape native and formula
preflight and the typed BIGINT sweep check. The differential test
compares to the normalized Arrow path with both ANSI modes and
signed zero, NaN, NULL, sliced and empty inputs. Formatting, strict
Clippy and the full Spark workspace suite must pass.

Judge each cell by the median of candidate minus staging process
medians paired by block. Use the maximum of the absolute
difference between A/A medians and either A/A half-range as the
floor. Merge if at least one ANSI cell with measured DOUBLE
preparation is faster beyond its floor, all cells pass correctness,
and no cell is slower beyond its floor after adjudication. A Spark
cell entering the changed kernel retains its slowdown verdict.
A slower native control or Spark cell that bypasses the kernel can
pass under rule 5 of #1560 if its executed routines' normalized
instructions and state layouts agree. Treat incomplete control
proof as a hold. Record both the gaps against native and the gaps
smaller than their floor.

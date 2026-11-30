# WIDTH_BUCKET fixed floating-point bounds (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Compare staging product c7d30957 with candidate 692ef38c.

## Apple Silicon, native macOS

The stage profile measured argument preparation at 0.391/0.389 ns per
input row with ANSI off/on. The array kernel reads and validates both
bounds and the bucket count for each input row. The guarded Float64 path
computes direction, bucket width and the final bucket number once per
batch. Other argument shapes and unsupported bounds use the original
array adapter.

Compare scalar bounds with the original four-array calculation using
NULL, NaN, infinities, subnormal widths, ascending and descending ranges,
near-boundary floats and counts in and outside the guard. Compare
complete million-row values and executed types for both releases before
timing. WIDTH_BUCKET has no stock native reference. Use the original
FLOOR query on the same floating-point input as the native control, in
native DataFusion and both Spark modes. Require Spark and native result
agreement on the control. Exclude a differing case before timing.

Run both releases and two staging A/A arms in one session. Alternate
order over nine blocks and retain nine samples per process. Bound each
process at 120 seconds and the whole run at 60 minutes. Require mains,
High Power, sleep prevention and verified user-interactive QoS on the
main thread and workers. macOS places the threads. Omit Linux CPU
pinning, the address-space limit and peak RSS. No other build or
benchmark runs during measurement.

All costs are ns per input row above projection. For each cell take the
median of nine paired candidate-minus-staging process-median differences.
The A/A floor is the greatest of the absolute arm median difference and
the two half-ranges. Merge when at least one WIDTH_BUCKET mode improves
beyond its floor, neither mode slows beyond its floor, and all controls
pass. An untouched control slower beyond its floor passes only with
identical normalized executed instructions and state layouts. Require
differential and native results, formatting, strict Clippy, the full
Spark workspace tests and review. A failed gate or incomplete result
holds the candidate.

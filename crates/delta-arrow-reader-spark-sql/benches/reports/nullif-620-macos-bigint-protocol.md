# Paired BIGINT NULLIF on macOS (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `b707a1c3`,
candidate product `482672e6`.

## Apple Silicon, native macOS

The [phase attribution](nullif-620-macos-attribution.md) measured the
input filtering and result scatter in the general BIGINT sweep case.
The candidate exposes the direct INT column to the existing NULL-first
evaluator and lets the comparison widen it exactly. The DataFusion
fork is unchanged.

Compare the general sweep's `NULLIF(i, CAST(p AS BIGINT))` in both
ANSI modes and native. This is the sole case in the general sweep
with the affected NULLIF expression. Include sparse 8,192-row
DOUBLE controls for two columns, computed right, literal one and
literal zero, each in both ANSI modes and native. Those paths retain
their original comparison and evaluation routes.

Before timing, compare the full executed results and types to each
build's native reference. Check the dedicated fixture's 72 statement
shapes and both modes against the committed exact NULLIF formula and
IPC eligibility. Verify that the BIGINT plans retain the typed result
and that the candidate uses the direct INT operand. The differential
test compares the candidate to the original selected widening,
including slices, exact integers beyond DOUBLE precision, NULL and
empty input. Formatting, Clippy and the full Spark workspace suite
must pass.

Run both release builds and two staging A/A arms in one session.
Use nine blocks, rotate forward and backward with both cell and arm
order reversed, and retain nine samples per process. Bound the
session at 40 minutes and each process at three minutes. Run on
mains with High Power and caffeinate, with no other local build or
benchmark. The adapter sets and verifies user-interactive QoS on
driver and worker threads to favor performance cores. The adapter
omits Linux CPU pinning, address-space limits and peak RSS.

For each cell, use the median of candidate minus staging process
medians paired by block. The floor is the maximum of the two A/A
median difference in absolute value and either A/A half-range.
Merge only if at least one BIGINT ANSI mode is faster beyond its
floor, no affected mode is slower beyond its floor, and every
control passes. A slower untouched control passes only if the
normalized instructions and state layout of its executed routines
agree. Incomplete evidence, a slower affected cell or a changed
slower control holds the candidate. Record remaining native gaps,
including cells not resolvable on Apple Silicon.

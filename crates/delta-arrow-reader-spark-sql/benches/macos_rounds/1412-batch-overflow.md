# One checked integer overflow flag per batch on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [selection profile](../reports/arithmetic-1412-macos-null-selection.md)
measures 0.340 to 0.420 ns per input row in Arrow's checked integer kernel
on the selected rows. The [scan-operand trial](../reports/checked-scan-1412-macos.md)
removed filtering and scattering. Its remaining checked gaps are about
0.5 ns per row for addition and subtraction and 0.8 ns for multiplication.

For equal-length arrays of one signed integer width, collect wrapping
results and a batch overflow flag. Use the original checked route when
the flag is set. That route identifies an ANSI error or produces TRY
NULLs in the affected rows. Preserve Arrow's NULL storage in successful
batches and use the original path for unsupported inputs.

The [session manifest](1412-batch-overflow.json) pins both native Rust
1.96.0 releases. Use the sealed #1632 candidate as staging and the same
six statements from the arithmetic manifest in reference-gap order.
The three checked ANSI-on operators and six TRY cells are targets.
Native and ANSI-off wrapping operators are controls.

Require exact full results and executed types for all 1,000,000
rows in native and both ANSI modes. Require agreement for the ten
frozen BIGINT boundaries, including exact failures, through the
[arithmetic adapter](arithmetic_pair_1412.py). The candidate test
compares against Arrow's per-row TRY and old checked and wrapping
arithmetic. It covers all four signed widths, both directions of
overflow, safe limits, failures at first, middle and last positions,
NULLs on either side, hidden overflow under a NULL, sliced bitmaps and
both ANSI modes. A changed or incomplete result holds the candidate
before timing. Bound preflight to 300 seconds per process and one hour
overall.

Use mains power, High Power mode and caffeinate. The main thread and
each benchmark worker verify user-interactive QoS. Omit CPU pinning,
Linux address-space limits and peak RSS. Check for other builds and
benchmarks before each measurement process.

Use two staging A/A arms in each cell. Run nine blocks, reversing
cell and arm order in alternate blocks. Retain nine query/projection
pairs per process, with a limit of 648 processes, 130 seconds per
process and three hours overall. Commit the compressed raw samples
with the report.

Use the #1560 paired median and A/A floor. Merge if at least one
target ANSI cell improves beyond its floor and no cell is slower
beyond its floor. For a slower untouched control, compare normalized
instructions and state layouts of its executed routines. Waive only
a matching route as a build-layout shift. Hold for any remaining
slowdown, incomplete case, changed outcome or failed workspace gate.
Changes within their floors are not resolvable on Apple Silicon.

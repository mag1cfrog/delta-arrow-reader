# INLINE_OUTER column mask pairing (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [profile](../reports/inline-generators-1411-macos-attribution.md)
measured 1.927 ns per row in the INLINE_OUTER CASE on a list column.
The separate aligned-list change in #1620 reduced unnesting. This
candidate folds the CASE mask into the existing field projection
for List and LargeList columns. An empty parent becomes NULL and
a NULL parent stays NULL. Original offsets, field types and child
validity are retained. Other inputs use the general CASE.

Compare the two sealed Rust 1.96.0 release executables defined in
the [protocol](1411-inline-outer-list-mask.json). The staging binary
is the #1620 release, whose product and test inputs match the merge.
Use the unchanged #1411 generator manifest. Time INLINE_OUTER
first, then INLINE and STACK, in native and both ANSI modes.

Require exact decoded rows and executed types across the old and
new builds and the native references. The committed boundary
statements check all 24 INLINE and 32 INLINE_OUTER rows in both
ANSI modes, including field names and types. The focused
differential checks the same mask and field projection with both
offset widths, slices, NULLs, empty parents and longer lists.
Exclude any case with a row or type difference and hold the
candidate. Cap preflight at 300 seconds per process and one hour
in total.

Use mains power, High Power mode and caffeinate. The benchmark
main thread and workers verify user-interactive QoS. Leave out
CPU pinning, Linux address-space limits and peak RSS. Verify
that there are no other builds or benchmarks during measurement.

Use nine blocks, reversing cell and arm order in alternate blocks,
with staging, candidate and two staging A/A arms. Retain nine
query/projection pairs per process. This is at most 324 processes,
130 seconds per process and two hours overall. Commit all emitted
raw samples with the report.

Apply the #1560 paired median and A/A floor in ns per input row
above projection. Merge only if at least one INLINE_OUTER ANSI
cell is faster beyond its floor and no cell is slower beyond its
floor. For a slower untouched control, compare the normalized
instructions and state layouts of its executed routines, and
waive the slowdown only if both match. Hold for a remaining
slowdown, failed or incomplete comparison, failed differential
or failed workspace check. A change within its floor is not
resolvable on Apple Silicon.

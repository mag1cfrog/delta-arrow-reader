# INLINE_OUTER and INLINE attribution on macOS (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [archived replay](../reports/inline-1411-macos-archived.md)
left INLINE_OUTER 12.631 to 12.637 ns and INLINE 7.714 to 7.721 ns
per input row above their native references. Attribute those gaps
on the merged product tree in that order. The
[protocol](1411-generator-profile.json) pins the existing SQL,
the frozen session schedule, the checked release source, and the
archived replay's results.

The [adapter](generator_profile_1411.py) adds batch clocks to the
Rust 1.96.0 release in a scratch worktree. Measure the outer
emptiness test and its enclosing CASE, list field projection, and
UnnestExec batch work. Inside unnest, measure list lengths, child
flattening, construction of repeat indices, and taking the
repeated columns. Report calls and rows so that a branch that
did not execute cannot be attributed. CASE includes its
emptiness test, and UnnestExec includes the four inner phases.

Before timing, require exact agreement with the archive replay
for native and both ANSI modes on decoded values, executed types
and physical plans, including the million-row projection guard.
INLINE_OUTER emits one million rows and INLINE emits 937,500.
A failed preflight blocks this session. Allow 300 seconds per
preflight process and 30 minutes in total.

Use mains power, High Power mode and caffeinate. The main thread
and benchmark workers verify user-interactive QoS. Omit CPU
pinning, Linux address-space limits and peak RSS. Check for other
builds and benchmarks before each process. Run two A/A arms of
the instrumented build, reversing cell and arm order in alternate
blocks. Run nine blocks with one warm-up and nine retained
query/projection pairs in each process. Cap the run at 108
processes, 130 seconds per process and 90 minutes in total.

For each phase, report the median of process medians per input
row and its A/A floor. A phase is attributable only if it
executes in every retained sample and its median exceeds the
maximum of the arm median difference and the two arm half-ranges.
Otherwise the phase is unobserved or within the floor. Treat
nested clocks as inclusive and keep absolute instrumented
numbers separate from the archived replay. No candidate is
judged by this attribution session. Commit all raw samples and
phase snapshots with the report.

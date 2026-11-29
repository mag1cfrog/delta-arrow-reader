# Checked and TRY arithmetic attribution on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Both archived candidates were held. The six checked and TRY
integer statements assigned by the #1560 baseline remain slower
than native in the
[integer replay](../reports/checked-bigint-1412-macos-archived.md).
The [division replay](../reports/float-divisor-1412-macos-archived.md)
has a tighter native floor than the baseline. It resolves a
remaining gap in both ANSI modes, so include division after the
integer statements in this same bounded round.

The [session manifest](1412-arithmetic-profile.json) pins the
checked product tree, the unchanged SQL, the session schedule and
the exact uninstrumented preflights from the replays. Require the
Rust 1.96.0 release probe to match all decoded values, executed
types, physical plans and input and output counts with those
references. Each statement reads and returns one million rows.
Stop before timing if that proof fails. Cap preflight at 300
seconds per process and 30 minutes overall.

The [adapter](arithmetic_profile_1412.py) instruments batch calls
in a scratch worktree. Time the checked and TRY UDF, the checked
Arrow call inside it and the row fallback when it runs. Measure
physical binary arithmetic and casts on the executed plans. For
division, time the checked call and zero test with ANSI on and
the NULLIF invocation with ANSI off. Report inclusive clocks,
calls and row counts. The clocks do not alter product sources.

Use mains power, High Power mode and caffeinate. The benchmark
main thread and workers verify user-interactive QoS. Omit CPU
pinning, Linux address-space limits and peak RSS. Check for other
builds and benchmarks before each process.

Run nine blocks, with two A/A arms of the instrumented release in
each cell. Reverse cell and arm order in alternate blocks. Keep
one warm-up and nine query/projection pairs per process. Limit
the run to 378 processes, 130 seconds per process and 90 minutes
overall. Commit all emitted samples and phase snapshots.

Report the median phase cost per input row and the greatest
of the arm median difference and the two arm half-ranges.
Attribute a phase only when it runs in every retained sample
and its median exceeds its floor. Keep the instrumented numbers
separate from the replay sessions. Inclusive phase totals add
clock overhead. No product candidate is judged in this session.

# NANVL and ENCODE attribution on macOS (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The #1560 macOS baseline lists NANVL and then ENCODE among the
remaining slower statements for #1411. Attribute those calls in
that order after the generator changes. The
[session manifest](1411-scalar-profile.json) pins the checked
product tree, existing SQL, frozen schedule and the
[untimed staging reference](../reports/scalars-1411-macos-profile-reference.json).

The [adapter](scalar_profile_1411.py) adds batch clocks to a Rust
1.96.0 release in a scratch worktree. Measure the Spark NANVL
replacement argument, the UDF, the buffer-reuse check and native
fallback. Measure the reference's CASE. In ENCODE, measure the
Spark call, its NULL byte-range check and its UTF-8 binary cast.
Record calls and rows for each phase. The NANVL and ENCODE UDF
clocks include their inner phases.

Require agreement with the uninstrumented release for decoded
rows, executed types and physical plans in native and both ANSI
modes. The two statements each read and return one million rows.
Preflight has a 300-second process limit and a 30-minute overall
limit. Stop the session if preflight cannot establish agreement.

Use mains power, High Power mode and caffeinate. The main thread
and workers verify user-interactive QoS. Leave out CPU pinning,
Linux address-space limits and peak RSS. Check for other builds
and benchmarks before each process.

Run nine blocks, reversing cell and arm order in alternate blocks.
Use two A/A arms of the instrumented release for each cell, one
warm-up and nine retained query/projection pairs. Cap the run at
108 processes, 130 seconds per process and 90 minutes in total.
Commit all raw samples and phase snapshots.

Report the median cost in ns per input row for each phase and
its floor. Use the greatest of the absolute difference between
arm medians and the two arm half-ranges. Attribute a phase only
if it executes in every retained sample and its median is greater
than its floor. The inclusive clocks add overhead and do not
predict a candidate's gain. No candidate is judged by this run.

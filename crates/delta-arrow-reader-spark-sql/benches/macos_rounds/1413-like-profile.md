# LIKE attribution on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Profile the unchanged LIKE statement from the #1413 manifest.
The [Mac baseline](../reports/macos-baseline-1560.csv) placed
both ANSI modes above native. The native physical expression
uses Arrow comparison directly, and the Spark plan retains
its LIKE adapter and first-NULL evaluation boundary.

Use the [instrumented release adapter](like_profile_1413.py)
to measure first-NULL selection, batch filtering, selected
right evaluation, output scatter, LIKE argument preparation
and comparison. Record the outer native and Spark execution
clocks and the inner comparison clocks separately so overlapping
measurements are identifiable. The original binary and probes
use the same product source. Require exact decoded values,
types and physical plans against the committed uninstrumented
observations for all one million rows and three modes.

Use the [session manifest](1413-like-profile.json) with native
Rust 1.96.0 release builds. Both timed arms use the same
instrumented release to estimate phase floors. Run nine blocks,
reverse modes and arm order in alternate blocks, and retain nine
query/projection pairs per process. Include shape and row-count
checks for every timed process.

Use mains power, High Power mode and caffeinate. The main
thread and every benchmark worker verify user-interactive QoS.
Omit CPU pinning, the Linux address-space limit and peak RSS.
Check for other builds and benchmarks before each process.

Limit preflight to 300 seconds per process and 1,800 seconds
overall. Limit measurement to 54 processes, 130 seconds per
process and 90 minutes overall. Commit all phase clocks and
raw samples with the report.

A phase is admitted as attribution when it is executed in the
recorded relevant route, has nonzero calls and its median
exceeds its A/A floor. Report the scopes and shares of the
paired native difference. Incomplete results leave the cause
unresolved. This diagnostic session grants no product merge.

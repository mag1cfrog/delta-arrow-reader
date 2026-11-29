# Archived MIN_BY required-key filter on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [original trial](../reports/functions-1413-min-by-key.md)
was held because both paired improvements were within its
native A/A floor. Replay the archived required-key filter
hunks and tests on current staging. The reducer, sort direction
and explicit-filter behavior stay the same.

The [manifest](1413-min-by-required-key.json) pins the native
Rust 1.96.0 releases and unchanged MIN_BY statement. Both
ANSI modes are targets. The native ordered FIRST_VALUE is an
untouched control. Check the candidate plan omits the redundant
filter for the required key and retains the reducer and ordering.

Require 1,000,000 input rows and an exact single BIGINT result
in each release and all modes with the
[Mac pairing adapter](remaining_pair_1413.py). The archived
differential covers NULL winning values, ties, computed and
nullable keys, all-NULL keys, empty input and grouping. Hold
before timing if any outcome differs or is incomplete. Limit
preflight to 180 seconds per process and 1,800 seconds overall.

Use mains power, High Power mode and caffeinate. The main and
benchmark worker threads verify user-interactive QoS. Omit CPU
pinning, the Linux address-space limit and peak RSS. Check for
other builds and benchmarks before each measurement process.

Use two staging A/A arms per cell. Run nine blocks, reversing
cell and arm order in alternate blocks. Retain nine query and
projection pairs per process. Limit the session to 108
processes, 130 seconds per process and two hours overall.
Commit all compressed raw samples with the report.

Use the #1560 paired median and A/A floor. Merge if at least
one ANSI mode improves beyond its floor and neither slows.
For a slower native control, compare normalized instructions
and state layouts of its executed routines. Waive only a
matching route as a build-layout shift. Hold for any remaining
slowdown, incomplete case, changed outcome or failed workspace
gate. Changes within their floors are not resolvable on Apple
Silicon.

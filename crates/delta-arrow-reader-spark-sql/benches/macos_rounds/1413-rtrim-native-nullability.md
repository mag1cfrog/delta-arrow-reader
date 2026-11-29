# Archived RTRIM nullable-column adapter on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [original replay](../reports/functions-1413.md#remaining-paths)
was held before timing when a filtered LEFT JOIN became an INNER
JOIN and the result field kept the wrong nullability. Replay the
exact source change and its archived differential on current staging.

The [manifest](1413-rtrim-native-nullability.json) pins the two
native Rust 1.96.0 releases and the unchanged RTRIM statement.
The [Mac pairing adapter](remaining_pair_1413.py) verifies all
1,000,000 decoded rows and executed types in native and both
ANSI modes. The archived SQL test also compares complete RTRIM
and explicit trailing-space TRIM results and executed fields.
It covers nullable and required columns, casts, an empty input,
a StringView input and the filtered join in both ANSI modes.

Hold before timing if an executed field or outcome differs or
the preflight is incomplete. Require the focused differential
and full workspace to pass before clocks. Limit preflight to
180 seconds per process and 1,800 seconds overall.

If eligible, use mains power, High Power mode and caffeinate.
Main and benchmark workers verify user-interactive QoS. Omit CPU
pinning, the Linux address-space limit and peak RSS. Check for
other builds and benchmarks before each process.

Use two staging A/A arms per cell. Run nine blocks, reversing
cell and arm order in alternate blocks. Retain nine query and
projection pairs per process. Limit the run to 108 processes,
130 seconds per process and two hours overall. Commit all
compressed raw samples with the report.

Use the #1560 paired median and A/A floor. Merge if at least
one ANSI mode improves beyond its floor and neither slows.
For a slower native control, compare normalized instructions
and state layouts of its executed routines. Waive only a
matching route as a build-layout shift. Hold for any remaining
slowdown, incomplete case, changed outcome or failed workspace
gate. Changes within their floors are not resolvable on Apple
Silicon.

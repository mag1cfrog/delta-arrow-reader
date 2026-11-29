# Archived GROUPING presence filter on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [original trial](../reports/functions-1413-grouping-presence.md)
was held because only GROUPING with ANSI on met its improvement
threshold. This replay preserves the product and test hunks,
with the provenance note appended to today's UPSTREAM.md.

The [manifest](1413-grouping-presence.json) pins the native Rust
1.96.0 release sources and the unchanged GROUPING and GROUPING_ID
statements. The target cells are both ANSI modes for both
statements. Both native cells are untouched controls.

Use the [Mac pairing adapter](remaining_pair_1413.py) to confirm
1,000,000 input rows, all 4,097 output rows and their executed
types across releases and with native. The archived differential
compares the direct predicate with explicit HAVING TRUE. The
committed Spark results cover empty and populated grouping sets,
ROLLUP and CUBE in both ANSI modes. Check both physical plans
reach the archived direct filter where expected. Hold if any
outcome differs or is incomplete. Limit preflight to 180 seconds
per process and 1,800 seconds overall.

Use mains power, High Power mode and caffeinate. The main
and worker threads verify user-interactive QoS. Omit CPU pinning,
Linux address-space limits and peak RSS. Check for other builds
and benchmarks before each measurement process.

Use two staging A/A arms per cell. Run nine blocks, reversing cell
and arm order in alternate blocks, and retain nine query/projection
pairs per process. Bound the run to 216 processes, 130 seconds per
process and two hours overall. Commit compressed raw samples
with the report.

Use the #1560 paired median and A/A floor. Merge if at least one
target ANSI cell improves beyond its floor and no cell is slower.
For a slower untouched control, compare normalized instructions and
state layouts of its executed routines. Waive only a matching route
as a build-layout shift. Hold for any remaining slowdown, incomplete
case, changed outcome or failed workspace gate. Changes within their
floors are not resolvable on Apple Silicon.

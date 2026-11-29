# Archived regression accumulator moments on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [original trial](../reports/functions-1413-regr-moments.md)
was held because INTERCEPT with ANSI on slowed and both SXX
gains were within its floor. Carry the archive's limited-moment
branch forward while preserving #1513's Spark window flag and
frame rebuild behavior.

The [manifest](1413-regr-needed-moments.json) pins both local
Rust 1.96.0 release sources. The unchanged aggregate INTERCEPT,
SLOPE, SXX and SYY are the targets in both ANSI modes. Include
aggregate and window REGR_COUNT as shared accumulator controls
in both ANSI modes. Native references for all six are untouched.

Use the [Mac pairing adapter](regr_pair_1413.py) with the frozen
function manifest. Require one million input rows per case,
exact decoded output and executed types across releases for all
18 regression statements. Twelve have a recorded difference
from native in the #1560 eligibility results. Check that those
outcomes stay identical between releases and leave the twelve out
of timing. Hold if outcomes change, preflight is incomplete, or
the existing full workspace test results change. The archive
test compares result bits through update, merge, retraction
and reuse, and the current workspace includes Spark 4.2.0 window
references. Limit preflight to 180 seconds per process and one
hour overall.

Use mains power, High Power mode and caffeinate. The main and
benchmark worker threads verify user-interactive QoS. Omit CPU
pinning, the Linux address-space limit and peak RSS. Check for
other builds and benchmarks before each measurement process.

Use two staging A/A arms per cell. Run nine blocks, reversing
cell and arm order in alternate blocks. Retain nine query and
projection pairs per process. Limit the run to 648 processes,
130 seconds per process and three hours overall. Commit all
compressed raw samples with the report.

Use the #1560 paired median and A/A floor. Merge if at least
one of the eight target cells improves beyond its floor and
none of the measured cells slows. For a slower untouched
native control, compare normalized instructions and state
layouts of its executed routines. Waive only a matching route
as a build-layout shift. Hold for any remaining slowdown,
incomplete case, changed outcome or failed workspace gate.
Changes within their floors are not resolvable on Apple Silicon.

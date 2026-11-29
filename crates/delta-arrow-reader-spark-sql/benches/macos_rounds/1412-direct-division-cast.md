# Direct conversion of the INT divisor on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [arithmetic profile](../reports/arithmetic-1412-macos-attribution.md)
found three casts in both Spark paths for the division statement
and two in the native reference. The candidate removes the
intermediate BIGINT cast of a plain INT divisor column in division
with a BIGINT dividend. The ANSI-on path retains its zero check.
The ANSI-off path checks the same INT values for zero before
conversion to DOUBLE.

The [session manifest](1412-direct-division-cast.json) pins the
native Rust 1.96.0 releases. Time the unchanged floating division
statement in native and both ANSI modes. Both Spark modes are
targets. Native is the untouched control. Check both candidate
physical plans reach the direct INT conversion and retain their
existing zero policy before timing.

Require exact decoded values and executed types over the one
million rows across releases and with native. Check the nine
frozen floating division and modulo boundaries through the
[arithmetic adapter](arithmetic_pair_1412.py). The focused stored
SQL differential also compares INT and BIGINT divisors at the
integer limits, zero and NULL in both ANSI modes, including
the exact failure. A changed or incomplete result holds the
candidate before timing. Bound preflight to 300 seconds per
process and one hour overall.

Use mains power, High Power mode and caffeinate. The main and
benchmark worker threads verify user-interactive QoS. Omit CPU
pinning, Linux address-space limits and peak RSS. Check for
other builds and benchmarks before each process.

Use two staging A/A arms in each cell. Run nine blocks and
reverse cell and arm order in alternate blocks. Keep nine
query/projection pairs per process, with a limit of 108
processes, 130 seconds per process and two hours overall.
Commit the compressed raw samples with the report.

Use the #1560 paired median and A/A floor. Merge if at least one
target ANSI cell improves beyond its floor and neither slows.
For a slower native control, compare normalized instructions
and state layouts of its executed routines. Waive only a
matching route as a build-layout shift. Hold for any remaining
slowdown, incomplete case, changed outcome or failed workspace
gate. Changes within their floors are not resolvable on Apple
Silicon.

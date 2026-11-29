# Archived checked BIGINT arithmetic replay on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Replay the [archived bounded BIGINT candidate](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1412-bound-checked-bigint-arithmetic)
first, as directed by the [scope](https://github.com/mag1cfrog/delta-arrow-reader/issues/1412#issuecomment-7154431511).
The candidate uses Arrow wrapping addition, subtraction and
multiplication only when every stored operand of both BIGINT
arrays fits signed INT. It retains checked execution on the
other inputs. The replay retains the exact archived product
hunks. Its UPSTREAM.md note was appended to current staging.

The [session manifest](1412-bounded-checked-bigint.json) pins
both Rust 1.96.0 release executables. The sealed #1625 release
matches staging's current product and test inputs. Use the
unchanged #1412 operator SQL and run all three operators in
native, ANSI off and ANSI on. The checked ANSI-on cells are
targets. The native and wrapping ANSI-off cells are controls.
Also run the three TRY statements and their native references
in the same schedule. TRY returns before the archived guard,
but shares the UDF's compiled routine.

Use the [adapter](arithmetic_pair_1412.py) to require equal
decoded rows and executed types across builds and against
native. All measured statements return 1,000,000 rows. The
[ten archived boundary statements](../arithmetic_1412/checked-bigint-validation.json)
check every overflow direction, signed INT limits, full-width
BIGINT, NULLs, scalars and empty input. Require the same rows
and types, or the exact original overflow failure in both modes.
A failed result comparison excludes its case and holds the
candidate. Limit preflight to 300 seconds per process and an
hour overall.

Use mains power, High Power mode and caffeinate. The benchmark
main thread and workers verify user-interactive QoS. Omit CPU
pinning, Linux address-space limits and peak RSS. Check for
other builds and benchmarks before each process.

Run nine blocks with staging, candidate and two staging A/A
arms in each cell. Reverse cell and arm order in alternate
blocks. Retain nine query and projection pairs per process.
Cap the run at 648 processes, 130 seconds per process and three
hours overall. Commit all emitted raw samples with the report.

Judge ns per input row above projection by the #1560 paired
median and floor. Merge if at least one checked ANSI-on target
is faster beyond its floor and none is slower. If an untouched
control is slower, compare the normalized instructions and
state layouts of its executed routines. Matching comparisons
qualify as a build-layout shift. Hold for an incomplete cell,
failed correctness or workspace check, or any remaining
slowdown. Changes within their floors are not resolvable
on Apple Silicon.

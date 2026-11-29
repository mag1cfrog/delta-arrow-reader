# Archived direct zero-divisor replay on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Replay the second archive named in the
[scope](https://github.com/mag1cfrog/delta-arrow-reader/issues/1412#issuecomment-7154431511).
The [archived branch](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1412-find-zero-divisors-without-a-mask)
scans floating array divisors, consulting both validity masks only
at zero slots. The replay retains the exact product hunk and
appends the original UPSTREAM.md note. Scalar and length paths
retain their original handling.

The [session manifest](1412-direct-zero-divisor.json) pins two
native Rust 1.96.0 releases. Staging reuses the sealed #1625
release, which matches current product and test inputs. Use
the unchanged archived floating division SQL. ANSI on takes
the checked division route. Native and ANSI off are controls.

The [preflight adapter](arithmetic_pair_1412.py) requires the
same million rows and executed types in both releases and
against native. Run the
[nine archived boundary statements](../arithmetic_1412/float-divisor-validation.json)
in both modes. Compare exact values, executed types and errors
for positive and negative zero, masked zero, NaNs, infinity,
scalars, empty input and Float32 and Float64 modulo using the
shared checker. A result difference excludes timing and holds
the candidate. Cap preflight at 300 seconds per process and
one hour overall.

Use mains power, High Power mode and caffeinate. The main thread
and all benchmark workers verify user-interactive QoS. Omit CPU
pinning, Linux address-space limits and peak RSS. Check for
other builds and benchmarks before each process.

Use nine blocks with staging, candidate and two staging A/A
arms per cell. Reverse cell and arm order in alternate blocks.
Retain nine query/projection pairs per process. Limit the run
to 108 processes, 130 seconds per process and two hours overall.
Commit all emitted raw samples with the report.

Use the #1560 paired median and A/A floor in ns per input row
above projection. Merge only if the checked ANSI-on cell is
faster beyond its floor and no control is slower beyond its
floor. For a slower untouched control, compare normalized
instructions and state layouts of its executed routines. A
match qualifies as a build-layout shift. Hold for any remaining
slowdown, incomplete cell, failed differential or failed
workspace check. Changes within the floor are not resolvable
on Apple Silicon.

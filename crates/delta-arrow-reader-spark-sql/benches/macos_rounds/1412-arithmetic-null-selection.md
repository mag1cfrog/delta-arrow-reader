# Checked arithmetic NULL row selection on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [first profile](../reports/arithmetic-1412-macos-attribution.md)
measured 0.340 to 0.419 ns per input row in the checked integer
kernel and a 3.168 to 3.203 ns gap above native. The checked and
TRY kernels receive 937,500 of the million input rows. This
second probe measures the first-NULL path around those kernels
before any product change.

The [session manifest](1412-arithmetic-null-selection.json)
pins the checked product tree and the six unchanged integer
statements. Require the instrumented Rust 1.96.0 release to match
the archived replay's uninstrumented rows, executed types and
physical plans, including the million-row input and output
guards. Stop if preflight fails. Cap preflight at 300 seconds
per process and 30 minutes overall.

The [adapter](arithmetic_null_selection_1412.py) retains the kernel
clocks. Time input batch filtering, evaluation of the selected right
argument and scattering the results back to input length. Measure
the selection branch's inclusive cost and record actual calls and
rows of each phase. The native and wrapping cells should have no
first-NULL selection.

Use mains power, High Power mode and caffeinate. The main thread
and workers verify user-interactive QoS. Omit CPU pinning, Linux
address-space limits and peak RSS. Check for other builds and
benchmarks before each process.

Run nine blocks with two A/A arms of the instrumented release in
each cell. Reverse cells and arms in alternate blocks. Keep one
warm-up and nine query/projection pairs per process. Limit the run
to 324 processes, 130 seconds per process and 90 minutes overall.
Commit all emitted samples and phase snapshots.

Report ns per input row above projection and each phase median
with its A/A floor. The floor is the greatest of the absolute arm
median difference and both arm half-ranges. Attribute a phase
only if it runs in every retained sample and is above its floor.
The clocks are nested and add overhead. No candidate is judged
by this run.

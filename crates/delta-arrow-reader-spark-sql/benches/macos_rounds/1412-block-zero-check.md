# Block zero checks for floating divisors on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [arithmetic profile](../reports/arithmetic-1412-macos-attribution.md)
measured 0.157 ns per input row in ANSI-on division's zero
check. The [direct conversion](../reports/direct-division-cast-1412-macos.md)
removed a separate widening cast. Its ANSI-on division still
costs 0.091 ns per row more than native against a 0.008 ns
floor. An archived scalar scan slowed beyond its floor.

This candidate reduces blocks of 64 floating divisor values
before consulting validity on blocks with a zero. Scalars and
arrays shorter than a block use the existing check. A focused
test compares the block path with the original Arrow mask for
both float widths, signed zeros, NULLs, NaN, sliced input,
block transitions and a partial final block.

The [session manifest](1412-block-zero-check.json) pins the
two native Rust 1.96.0 releases. Time the unchanged division
statement in native and both ANSI modes. ANSI on is the target.
ANSI off and native are untouched controls. Check agreement on
all 1,000,000 decoded rows and executed types across both
releases and with native. The
[arithmetic adapter](arithmetic_pair_1412.py) verifies nine
frozen boundaries, including floating modulo, which shares the
zero check. The measured remainder statement uses integer
operands and does not use the changed check. Hold before
timing if an outcome differs or is incomplete. Bound
preflight to 300 seconds per process and one hour overall.

Use mains power, High Power mode and caffeinate. The main
thread and each benchmark worker verify user-interactive QoS.
Omit CPU pinning, Linux address-space limits and peak RSS.
Check for other builds and benchmarks before each process.

Use two staging A/A arms in each cell. Run nine blocks and
reverse the arm and cell order in alternate blocks. Retain
nine query/projection pairs per process. Bound the run to
108 processes, 130 seconds per process and two hours overall.
Commit all compressed raw samples with the report.

Use the #1560 paired median and A/A floor. Merge if ANSI on
improves beyond its floor and no cell slows beyond its floor.
For a slower untouched control, compare normalized instructions
and state layouts of its executed routines. Waive only a
matching route as a build-layout shift. Hold for any remaining
slowdown, incomplete case, changed outcome or failed workspace
gate. Changes within their floors are not resolvable on Apple
Silicon.

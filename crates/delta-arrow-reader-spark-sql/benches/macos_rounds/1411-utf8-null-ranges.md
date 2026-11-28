# Contiguous UTF-8 NULL runs on macOS (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [profile](../reports/scalars-1411-macos-attribution.md)
measured 0.569 ns per input row in ENCODE's check of NULL byte
ranges. The helper also serves DECODE. Compare the offsets at
the start and end of each contiguous NULL run. Monotone offsets
make this equivalent to checking every NULL slot. The guard
keeps the original handling of hidden bytes and invalid UTF-8.

The [session manifest](1411-utf8-null-ranges.json) pins both
Rust 1.96.0 releases. Staging is the checked #1624 product tree.
Use the unchanged #1411 ENCODE and DECODE statements and their
native casts. Time ENCODE first. DECODE is an affected control
because it calls the same guard.

Use the [adapter](utf8_pair_1411.py) to check every decoded row
and executed type across the two builds, native and both ANSI
modes. Both statements return 1,000,000 rows. The committed
[boundary SQL](../generators_text_conditionals_1411/decode-validation.json)
must preserve 24 rows, executed types and column names for
DECODE, TO_CHAR and TO_VARCHAR, and the original malformed
UTF-8 failure in both ANSI modes. The focused differential
compares the bitmap-run check with the old per-row check on
both offset widths and sliced masks. Keep the existing
per-row conversion and error tests. A correctness difference
excludes its statement and holds the candidate. Limit preflight
to 300 seconds per process and one hour overall.

Use mains power, High Power mode and caffeinate. The main
thread and workers verify user-interactive QoS. Omit CPU
pinning, Linux address-space limits and peak RSS. Check for
other builds and benchmarks before each process.

Run nine blocks with staging, candidate and two staging A/A
arms in each cell. Reverse cells and arms in alternate blocks.
Retain nine query and projection pairs per process. Cap the
session at 216 processes, 130 seconds per process and two hours
overall. Commit all emitted raw samples.

Use the #1560 paired median and A/A floor. Merge only if at
least one ENCODE ANSI mode improves beyond its floor and no
ENCODE or DECODE cell is slower beyond its floor. For a slower
native cast control, compare normalized instructions and state
layouts. Waive only a matching route as a build-layout shift.
Hold for any other slowdown, incomplete cell, failed correctness
check or failed workspace gate. Changes within their floor are
not resolvable on Apple Silicon.

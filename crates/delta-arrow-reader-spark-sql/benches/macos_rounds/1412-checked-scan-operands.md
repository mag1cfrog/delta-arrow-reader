# Checked arithmetic over proven scan operands on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [selection profile](../reports/arithmetic-1412-macos-null-selection.md)
measured 2.661 to 2.667 ns per input row in batch filtering and
0.526 to 0.534 ns in scattering. These stages surround the checked
and TRY arithmetic calls when the left operand is nullable.

The candidate uses the existing stored-column and widening-cast
proof. When both operands satisfy it, the checked kernel can
combine their validity directly. Other inputs retain first-NULL
selection and its protection for fallible right operands. The
arithmetic and error handling within the UDF stay the same.

The [session manifest](1412-checked-scan-operands.json) pins both
native Rust 1.96.0 releases. Staging uses the sealed #1625 release.
Use the unchanged six integer statements in reference-gap order.
Time native, both ANSI modes and two staging A/A arms in each
cell. The checked ANSI-on operators and both TRY modes are
targets. Native and the ANSI-off wrapping operators are controls.

Require equality of all 1,000,000 decoded values and executed
types across releases and with native. Use the
[arithmetic adapter](arithmetic_pair_1412.py) for the ten frozen
BIGINT boundaries, including exact overflow details. The focused
SQL test checks physical route selection, nullable scan inputs,
ANSI overflow, TRY NULLs and a computed cast whose error the
left NULL masks. A failed proof excludes timing and holds the
candidate. Limit preflight to 300 seconds per process and one hour
overall.

Use mains power, High Power mode and caffeinate. The main thread
and benchmark workers verify user-interactive QoS. Omit CPU
pinning, Linux address-space limits and peak RSS. Check for
other builds and benchmarks before each measurement process.

Run nine blocks, reversing cell and arm order in alternate
blocks. Keep nine query/projection pairs in each process. Limit
the run to 648 processes, 130 seconds per process and three
hours overall. Commit all raw samples with the report.

Use the #1560 paired median and A/A floor. Merge if at least
one target ANSI cell improves beyond its floor and no cell is
slower beyond its floor. For a slower untouched control, compare
normalized instructions and state layouts of its executed
routines. Waive only a matching route as a build-layout shift.
Hold for any remaining slowdown, incomplete case, changed
outcome or failed workspace gate. Changes within their floors
are not resolvable on Apple Silicon.

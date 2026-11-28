# Aligned singleton BIGINT UNNEST pairing (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [macOS profile](../reports/inline-generators-1411-macos-attribution.md)
found that general list expansion costs about 10.35 ns per row for
INLINE_OUTER and 8.90 ns for INLINE. Both statements start with
one stored child position per input row, including under NULL parents.

Compare two native Rust 1.96.0 releases. The staging build is the
sealed #1618 executable, which matches the current product tree.
The [candidate](1411-aligned-unnest-pair.json) changes the
DataFusion physical-plan fork to reuse the aligned BIGINT child.
Outer unnest unions parent and child NULL masks. Inner unnest uses
the parent validity to filter the inputs. The general path handles
unaligned lists, other types and other forms of unnest.

Use the [selection manifest](1411-aligned-unnest-statements.json).
It retains the committed INLINE, INLINE_OUTER and STACK statements
and adds native UNNEST and Spark EXPLODE over one aligned BIGINT list.
The native UNNEST control must execute UnnestExec on that shape.
Run native and both ANSI modes for all four statements.

Before measuring, compare every decoded row and executed type with
staging and native. Both builds also run the existing INLINE and
INLINE_OUTER boundary SQL in both ANSI modes, checking all 24 and
32 result rows, names and executed types. Exercise sliced child
positions with independent NULL parents and children, nullable ids,
all-NULL batches and non-singleton offsets in the fork differential.
Suppress timing for any case that fails its row or type comparison,
and hold the candidate. Limit preflight to 300 seconds per process
and one hour overall.

Use mains power, High Power mode and caffeinate. The main thread
and all benchmark workers verify user-interactive QoS. Omit CPU
pinning, Linux address-space limits and peak RSS. Check for other
builds and benchmarks before each process.

Use the #1560 nine blocks and nine retained query/projection pairs
per process, with staging, candidate and two staging A/A arms.
Reverse cell and arm order in alternate blocks. Cap the session at
432 processes, 130 seconds per process and two hours overall.
Commit all emitted raw samples with the report.

Measure median candidate minus staging in ns per input row. Use
the #1560 per-block pairing and greatest of the three A/A floors.
Merge if a target ANSI cell is faster beyond its floor and no
affected cell is slower beyond its floor. Native aligned UNNEST
executes the new route and must meet the native timing gate. The
other native references and STACK's general expansion are controls.
For a slower untouched control, apply the normalized instruction
and state-layout check. Hold for any remaining slowdown, incomplete
cell, failed differential or failed workspace gate. Report cells
within their floors as not resolvable on Apple Silicon.

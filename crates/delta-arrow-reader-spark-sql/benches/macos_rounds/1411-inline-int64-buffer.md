# Archived BIGINT INLINE projection replay (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Replay the [saved INLINE branch](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1411-reuse-inline-int64-child-buffer)
as directed in the [scope](https://github.com/mag1cfrog/delta-arrow-reader/issues/1411#issuecomment-7154431102).
The original product commit `89a7c3d6` and test commit `503ff44a`
have the same code and test changes on top of current staging.
The provenance entry was appended to the current UPSTREAM.md.
The candidate reuses a BIGINT child only when its existing validity
covers the parent STRUCT's NULLs. Other input shapes use the original
projection.

The [session manifest](1411-inline-int64-buffer.json) pins both native
Rust 1.96.0 releases, built on this Mac with the same function overlay.
The sealed #1615 release matches all current staging product and test
inputs. Use the unchanged #1411 manifest for INLINE, INLINE_OUTER
and STACK. Time native, ANSI off and ANSI on for each.

Require equality of every decoded output and executed type across
both release builds and with the committed native reference.
Each statement starts with one million input and projection rows.
INLINE emits 937,500 rows, INLINE_OUTER one million and STACK two
million. The committed boundary SQL checks 24 mixed-field INLINE
rows, the id, x and y names and the executed types in both ANSI modes.
Run the archived focused differential and the full Spark workspace.
Suppress timing for a case whose values or executed types differ or
whose preflight cannot complete. Those cases also hold the candidate.
Bound preflight to five minutes per process and an hour overall.

Follow the [paired Mac conditions](1409-checked-utc-output-tag.md)
for power, QoS, sleep prevention and omitted Linux controls.
Run staging, candidate and two staging A/A arms for every cell.
Reverse cell and arm order in alternating blocks. Use the frozen
nine blocks and nine retained query and projection pairs per
process. Bound the session to 324 processes, 130 seconds per
process and two hours overall. Commit all emitted raw samples.

Measure ns per input row above projection. Apply the #1560 paired
median and A/A floor. Merge only if INLINE is faster beyond its
floor in at least one ANSI mode and no affected cell is slower.
The native references, INLINE_OUTER and STACK are untouched
controls. When an untouched control exceeds its floor, compare
normalized instructions and state layouts for its executed
routines. Matching code and state qualify as a build-layout shift.
Hold for any remaining slowdown, incomplete comparison, failed
differential or failed workspace gate. A change within its floor is
not resolvable on Apple Silicon.

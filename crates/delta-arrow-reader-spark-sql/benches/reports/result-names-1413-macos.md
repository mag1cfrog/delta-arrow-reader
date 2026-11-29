# Archived result projection aliases on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [original trial](functions-1413-result-aliases.md) was held
because no statement met the gate in both ANSI modes. RIGHT and
ROW_NUMBER passed with ANSI on only.

Hold the Mac replay before timing. The full Spark workspace
caught four failures. The archived projection changes the
physical planning callback count, two retained plan contracts
and one previously recorded error message.

## Apple Silicon, native macOS

| Check | Staging | Archived replay |
| --- | --- | --- |
| Archived 37-statement release preflight | Matched | Matched |
| Physical CASE probe callbacks | At most 2, test passes | 4, test fails |
| Retained literal preparation plans | Tests pass | 42 mismatches |
| Retained local producer plans | Tests pass | 6 mismatches |
| Recorded timezone error column | `#4` | `result` |
| Paired timing | No session | No session |

The test is
`tests/array_access/array_index_error_timing.rs::array_preparation_preserves_callback_boundaries_and_live_errors`.
For `SELECT ARRAY(bounds_producer(7))[1] AS r`, the recorded
contract allows at most two physical CASE probe callbacks when
the producer is volatile and folds. The exact staging product
passed the full workspace in #1634. The archived replay fails
at the callback assertion before the test checks the intended
array bounds error.

The replay constructs a new ProjectionExec over the existing
result expressions to assign their public names. That constructor
derives a new projector schema, including expression field, type
and nullability probes. Staging assigns public names by projecting
columns from the already planned execution node. The replay adds
a second planning pass over the CASE expression even though the
final projected fields are the same.

In `tests/regexp_extract_literal_preparation.rs`, the literal
preparation and local producer tests compared against their stored
native observations. The mismatches in 42 and 6 observations
respectively change the recorded `physical_plan` field. The existing
tests require those plans to retain their recorded shapes.

In `tests/timezone_conversion_values.rs`, the existing extreme
`to_utc_timestamp(ltz,'+18:00')` error with input
`-8334601228800000000` microseconds in session UTC and ANSI off
reports column `result` instead of `#4`. Both releases reject
the declared non-nullable column because it contains NULL.
The test preserves the original exact failure text.

The exact product and test hunks of `72ea6160` build in release.
All 37 query results and executed types match across releases
and in native and both ANSI modes. All 74 Spark query plans
remove one projection, and the native plans are byte-identical.
The archived result tests and strict Spark-package Clippy and
formatting pass. The full workspace reports 3,343 passing
tests, 4 failures and 3 skipped tests across 249 targets.
The [protocol](../macos_rounds/1413-result-names.md) was committed
at `87a5ca256e41835825d12cef3212b09e2a81b100`. The workspace failure resolves its preflight
gate, so there are no timing samples for this replay.

- [Original archive](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1413-project-result-names-once)
- [Physical plans and route classification](result-names-1413-macos-plans.json)
- [Preflight and release receipts](result-names-1413-macos-preflight.json)

# Prepared UTC metadata for typed DATE_FORMAT on macOS (#1516)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Hold this candidate. Typed DATE_FORMAT improves by 80.723 / 80.639
ns per input row with ANSI off / on. The shared FROM_UNIXTIME
formatter control becomes slower by 3.283 / 3.571 ns per row,
above both floors. Its executed formatter dispatcher differs.

The [profile](typed-date-format-1516-macos-profile.md) counted
937,500 resolutions of the same UTC metadata in each typed query.
The candidate uses a prepared zero offset, name and abbreviation
for the UTC microsecond array and scalar pattern. It retains
timestamp conversion and formatting for each non-NULL value.
The typed route removes the two per-row time zone parses
and the abbreviation lookup.

The [protocol](../macos_rounds/1516-typed-date-format-utc.md)
pins sealed staging release `5da5ce01` and candidate `d3ddbbb8`.
Staging `1f6b7451` uses the same product inputs as the sealed
stage release. Both Rust 1.96.0 releases use the same overlay.
The run used mains power, High Power mode, `caffeinate` and
verified user-interactive QoS on all benchmark threads. Linux
CPU pinning, the address-space limit and peak RSS were omitted.

**Apple Silicon, native macOS.** Query cost above projection in
ns per input row. Change is the median of candidate minus staging
process medians across nine blocks. A/A floors use both staging arms.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Judgment |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| DATE_FORMAT | ANSI off | 251.213 | 169.960 | -80.723 | 5.741 | faster |
| DATE_FORMAT | ANSI on | 250.099 | 169.979 | -80.639 | 4.939 | faster |
| FROM_UNIXTIME | Native | 197.920 | 197.358 | -0.519 | 1.114 | not resolvable on Apple Silicon |
| FROM_UNIXTIME | ANSI off | 121.412 | 124.738 | +3.283 | 1.007 | slower |
| FROM_UNIXTIME | ANSI on | 120.720 | 124.538 | +3.571 | 2.636 | slower |

The FROM_UNIXTIME plans are identical and call the shared
`SparkDateFormat::invoke_with_args` dispatcher on a UTC
timestamp-second array. That routine changes from 2,617 to
2,668 instructions. In the staged executable the timestamp-second
formatter call returns to a result-tag load and comparison. In the
candidate it returns to a branch. The stack allocation remains the
same. The method slots, object sizes and alignments match for
SparkDateFormat, ScalarFunctionExpr and ProjectionStream. The
linked comparison retains unresolved operands for two helpers.
The dispatcher difference is sufficient for the control gate to
stand under rule 5.

The million-row target and control inputs match across the releases
in complete rows, executed types and physical plans. The independent
target audit found 937,500 instances of `2020-01-01` and 62,500 NULLs.
The native DATE_FORMAT statement interprets the pattern as literal
Chrono text, so the target timing uses both Spark modes.

The focused differential covered date bounds, five patterns, zone
names and offsets, fixed display names, NULLs and both conversion
overflow extremes. Formatting, strict root-package Clippy and the
full Spark workspace suite passed at `d3ddbbb8`. The suite completed
249 targets, with 3,335 tests passed and three ignored.

Nine reversed blocks completed 180 processes and retained 1,620
query/projection pairs. The candidate is preserved on
`perf/1516-macos-typed-date-format-utc` ([#1605](https://github.com/mag1cfrog/delta-arrow-reader/pull/1605)).

- [Exact preflight and release identities](typed-date-format-1516-macos-utc-preflight.json)
- [Paired comparisons](typed-date-format-1516-macos-utc-comparisons.json)
- [Control instruction and state comparison](typed-date-format-1516-macos-utc-control-layout.json)
- [Compressed raw samples](typed-date-format-1516-macos-utc-samples.jsonl.gz)

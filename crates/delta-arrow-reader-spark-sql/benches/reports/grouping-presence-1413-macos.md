# Archived GROUPING presence filter on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [archived Linux trial](functions-1413-grouping-presence.md)
was held because only GROUPING with ANSI on met its original
improvement gate.

Hold the Mac replay. All six cells are within their paired floors, so the direct
predicate does not establish a benefit on this Mac. The staging
gap is 2.389 to 2.398 ns per input row in this smaller-floor
session. Both Spark paths still count the rows of each group
and filter the synthetic total on empty input.

The archived product and test hunks match commit `a33865a9`.
The provenance note was appended to resolve its placement in
today's UPSTREAM.md. Both Spark plans now apply the direct
positive-count filter while the native plans are byte-identical.

## Apple Silicon, native macOS

Times are ns per input row above projection. Each paired change
and native gap is the median of within-block differences. The
floor for each cell comes from two staging A/A arms.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| GROUPING | Native | 14.963 | 14.963 | -0.009 | 0.058 | within floor |
| GROUPING | ANSI off | 17.353 | 17.352 | -0.003 | 0.064 | within floor |
| GROUPING | ANSI on | 17.357 | 17.374 | +0.012 | 0.023 | within floor |
| GROUPING_ID | Native | 14.964 | 14.958 | -0.013 | 0.021 | within floor |
| GROUPING_ID | ANSI off | 17.360 | 17.351 | -0.002 | 0.136 | within floor |
| GROUPING_ID | ANSI on | 17.359 | 17.350 | -0.013 | 0.030 | within floor |

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| GROUPING | ANSI off | +2.389 | +2.377 | 0.058 |
| GROUPING | ANSI on | +2.398 | +2.411 | 0.058 |
| GROUPING_ID | ANSI off | +2.389 | +2.393 | 0.021 |
| GROUPING_ID | ANSI on | +2.397 | +2.390 | 0.021 |

The two statements consumed 1,000,000 rows each. Both builds
and both ANSI modes match all 4,097 decoded results and their
executed types with native. The archived differential checks
explicit HAVING TRUE, and the committed Spark fixtures cover
empty inputs, mixed grouping sets, ROLLUP and CUBE. Formatting,
strict Spark-package Clippy and the full workspace passed with
3,346 passing tests, 3 skipped tests and 249 targets.

The [protocol](../macos_rounds/1413-grouping-presence.md) was
committed at `0adacde419b236d2a240db62f992645a5a9bda42` before the run. All 216 processes and
1,944 retained query/projection pairs completed.

- [Original archive](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1413-grouping-presence-filter)
- [Physical plan comparison](grouping-presence-1413-macos-plans.json)
- [Preflight and release receipts](grouping-presence-1413-macos-preflight.json)
- [Exact paired estimates and native gaps](grouping-presence-1413-macos-comparisons.json)
- [Compressed raw samples](grouping-presence-1413-macos-samples.jsonl.gz)

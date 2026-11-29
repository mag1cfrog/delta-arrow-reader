# Archived required-key MIN_BY filter on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [archived Linux trial](functions-1413-min-by-key.md) was
held because both paired improvements fell inside its A/A floor.

Hold the Mac replay. ANSI on slows by 0.551 ns per input row against a 0.431 ns
floor. ANSI off and the native control stay within their
paired floors. The current staging gaps to native are also
within this session's native floor.

The archived product and test hunks match commit `107ddd5d`.
Its provenance note is appended to today's UPSTREAM.md. The
only Spark plan difference is removal of the constant-true
filter. The reducer still uses LAST_VALUE in descending key
order. The native plan is byte-identical.

## Apple Silicon, native macOS

Times are ns per input row above projection. Each paired change
and native gap is the median of within-block differences. The
floor for each cell comes from two staging A/A arms.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| MIN_BY | Native | 2.751 | 2.755 | +0.122 | 0.456 | within floor |
| MIN_BY | ANSI off | 2.312 | 2.460 | +0.005 | 0.355 | within floor |
| MIN_BY | ANSI on | 2.340 | 2.821 | +0.551 | 0.431 | slower |

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| MIN_BY | ANSI off | -0.389 | -0.267 | 0.456 |
| MIN_BY | ANSI on | -0.289 | -0.071 | 0.456 |

Both releases consumed 1,000,000 rows in each mode and produced
the same BIGINT as the native reference. The archived differential
covers NULL winning values, ties, nullable and computed keys,
all-NULL keys, empty input and grouping. Formatting, strict
Spark-package Clippy and the full workspace passed with
3,346 passing tests, 3 skipped tests and 249 targets.

The [protocol](../macos_rounds/1413-min-by-required-key.md) was
committed at `151fdd2330660d3c7e331707e3afe4c752f604a5` before the run. All 108 processes and
972 retained query/projection pairs completed.

- [Original archive](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1413-min-by-required-key)
- [Physical plan comparison](min-by-required-key-1413-macos-plans.json)
- [Preflight and release receipts](min-by-required-key-1413-macos-preflight.json)
- [Exact paired estimates and native gaps](min-by-required-key-1413-macos-comparisons.json)
- [Compressed raw samples](min-by-required-key-1413-macos-samples.jsonl.gz)

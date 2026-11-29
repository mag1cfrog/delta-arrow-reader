# Archived regression accumulator moments on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [original trial](functions-1413-regr-moments.md) was held
because ANSI-on INTERCEPT slowed and both SXX gains were within
its floor.

Hold the Mac replay. All eight target cells improve by 0.252 to 0.273 ns per input
row. Aggregate REGR_COUNT with ANSI off slows by 0.008 ns
against a 0.007 ns floor. It executes the changed accumulator
construction and update dispatch, so the gate stands. The
other Spark controls and all six native controls pass.

The replay carries forward the archive's limited-moment update
for INTERCEPT, SLOPE, SXX and SYY. It passes through the current
Spark window flag and keeps the frame rebuild behavior from #1512.
The archived direct accumulator test uses the non-window flag
and checks exact result bits through update, merge and retraction.
The full workspace includes the Spark 4.2 window cases.

## Apple Silicon, native macOS

Times are ns per input row above projection. Paired changes and
native gaps are medians of within-block differences. The floors
come from two A/A arms for each cell.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| REGR_INTERCEPT | Native | 5.658 | 5.655 | -0.009 | 0.151 | within floor |
| REGR_INTERCEPT | ANSI off | 5.501 | 5.241 | -0.257 | 0.152 | faster |
| REGR_INTERCEPT | ANSI on | 5.507 | 5.234 | -0.273 | 0.042 | faster |
| REGR_SLOPE | Native | 5.800 | 5.666 | -0.009 | 0.151 | within floor |
| REGR_SLOPE | ANSI off | 5.506 | 5.246 | -0.259 | 0.008 | faster |
| REGR_SLOPE | ANSI on | 5.500 | 5.244 | -0.262 | 0.056 | faster |
| REGR_SXX | Native | 5.711 | 5.736 | -0.006 | 0.140 | within floor |
| REGR_SXX | ANSI off | 5.508 | 5.248 | -0.252 | 0.008 | faster |
| REGR_SXX | ANSI on | 5.504 | 5.242 | -0.267 | 0.031 | faster |
| REGR_SYY | Native | 5.812 | 5.661 | -0.000 | 0.147 | within floor |
| REGR_SYY | ANSI off | 5.509 | 5.250 | -0.258 | 0.173 | faster |
| REGR_SYY | ANSI on | 5.504 | 5.248 | -0.254 | 0.011 | faster |
| REGR_COUNT | Native | 5.789 | 5.665 | +0.018 | 0.213 | within floor |
| REGR_COUNT | ANSI off | 5.505 | 5.510 | +0.008 | 0.007 | slower |
| REGR_COUNT | ANSI on | 5.504 | 5.511 | +0.004 | 0.059 | within floor |
| Window REGR_COUNT | Native | 383.224 | 379.939 | -3.105 | 2.842 | faster |
| Window REGR_COUNT | ANSI off | 385.951 | 383.543 | -2.205 | 2.952 | within floor |
| Window REGR_COUNT | ANSI on | 385.435 | 383.286 | -2.358 | 2.508 | within floor |

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| REGR_INTERCEPT | ANSI off | -0.154 | -0.426 | 0.151 |
| REGR_INTERCEPT | ANSI on | -0.137 | -0.399 | 0.151 |
| REGR_SLOPE | ANSI off | -0.292 | -0.526 | 0.151 |
| REGR_SLOPE | ANSI on | -0.307 | -0.535 | 0.151 |
| REGR_SXX | ANSI off | -0.183 | -0.415 | 0.140 |
| REGR_SXX | ANSI on | -0.222 | -0.487 | 0.140 |
| REGR_SYY | ANSI off | -0.202 | -0.411 | 0.147 |
| REGR_SYY | ANSI on | -0.231 | -0.567 | 0.147 |
| REGR_COUNT | ANSI off | -0.142 | -0.153 | 0.213 |
| REGR_COUNT | ANSI on | -0.278 | -0.154 | 0.213 |
| Window REGR_COUNT | ANSI off | +2.727 | +3.604 | 2.842 |
| Window REGR_COUNT | ANSI on | +2.787 | +3.274 | 2.842 |

The six timed statements matched exact rows, executed types and
physical plans in both releases. Each consumed 1,000,000 rows.
The twelve other accumulator statements retain their recorded
differences from native and match across releases in all three
configurations. The native-mismatch audit excludes these from clocks.

- Aggregates AVGX, AVGY, R2 and SXY.
- Windows AVGX, AVGY, INTERCEPT, R2, SLOPE, SXX, SXY and SYY.

Formatting, strict Spark-package Clippy and the full workspace
passed with 3,346 passing tests, 3 skipped and 249 targets.
The [protocol](../macos_rounds/1413-regr-needed-moments.md) was
committed at `aed92e13db8a50260d7aead37b157d789d6de809` before timing. All 648 processes
and 5,832 retained query/projection pairs completed.

- [Original archive](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1413-regr-needed-moments)
- [Preflight, excluded controls and release receipts](regr-moments-1413-macos-preflight.json)
- [Exact paired estimates and native gaps](regr-moments-1413-macos-comparisons.json)
- [Compressed raw samples](regr-moments-1413-macos-samples.jsonl.gz)

# Boundary validation after calendar projection (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The candidate stays unmerged on its trial branch. These targets did not improve beyond the floor in either ANSI mode: `convert_timezone.los_angeles`, `to_utc_timestamp.los_angeles`, `from_utc_timestamp.los_angeles`.

The [profile](time-conversions-1409-macos-calendar-profile.md) found
an ordinary-path read and write of the fallible calendar projection
result. The trial moves the two destination-zone checks into the
callers' boundary branches, preserving their order relative to the
source-zone checks. The linked projection body shrank from 107 to
92 instructions. Ordinary conversion keeps the same Chrono offset
lookup and checked addition.

All six Los Angeles paired changes were negative, from -1.500 to
-0.633 ns per row. Their floors ranged from 2.430 to 5.057 ns.
The timing effect is not resolvable on Apple Silicon. All 15 controls
were within their floors. The trial branch retains the full source
and report, and staging retains the measured baseline.

## Results and types

The [preflight](time-conversions-1409-macos-calendar-projection-preflight.json) checked the one million full
decoded results and executed types in all 21 configurations. The
three paired literal cases agreed with their native references.
The six other cases matched corrected Spark staging. Formatting,
Clippy and the full Spark workspace passed locally, with
3,336 tests passed and three skipped in 249 targets.
The existing #1513 Spark 4.2.0 captures passed unchanged.

## Apple Silicon, native macOS

Times are ns per input row above projection. The paired change is
the median of nine block differences. The A/A floor is the largest
of the two A/A medians' absolute difference and either A/A arm's
half-range. Timing shifts within the floor are not resolvable on
Apple Silicon.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing verdict |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `convert_timezone.los_angeles` | spark-off | 114.405 | 112.928 | -1.500 | 5.057 | within floor |
| `convert_timezone.los_angeles` | spark-on | 113.206 | 112.887 | -0.931 | 4.432 | within floor |
| `to_utc_timestamp.los_angeles` | spark-off | 73.461 | 71.460 | -1.464 | 2.554 | within floor |
| `to_utc_timestamp.los_angeles` | spark-on | 71.838 | 70.500 | -1.327 | 2.604 | within floor |
| `from_utc_timestamp.los_angeles` | spark-off | 68.095 | 68.834 | -1.009 | 2.766 | within floor |
| `from_utc_timestamp.los_angeles` | spark-on | 69.281 | 68.648 | -0.633 | 2.430 | within floor |
| `convert_timezone` | native | 0.074 | 0.074 | 0.001 | 0.003 | within floor |
| `convert_timezone` | spark-off | 0.151 | 0.152 | -0.000 | 0.016 | within floor |
| `convert_timezone` | spark-on | 0.156 | 0.152 | -0.004 | 0.010 | within floor |
| `to_utc_timestamp` | native | 0.048 | 0.049 | 0.000 | 0.003 | within floor |
| `to_utc_timestamp` | spark-off | 0.574 | 0.571 | -0.002 | 0.012 | within floor |
| `to_utc_timestamp` | spark-on | 0.577 | 0.569 | -0.004 | 0.015 | within floor |
| `from_utc_timestamp` | native | 0.048 | 0.049 | 0.001 | 0.004 | within floor |
| `from_utc_timestamp` | spark-off | 0.570 | 0.571 | -0.005 | 0.022 | within floor |
| `from_utc_timestamp` | spark-on | 0.570 | 0.568 | -0.000 | 0.020 | within floor |
| `convert_timezone.offset` | spark-off | 24.426 | 24.361 | -0.024 | 0.541 | within floor |
| `convert_timezone.offset` | spark-on | 24.462 | 24.375 | -0.030 | 0.675 | within floor |
| `to_utc_timestamp.offset` | spark-off | 5.191 | 5.216 | 0.040 | 0.186 | within floor |
| `to_utc_timestamp.offset` | spark-on | 5.320 | 5.170 | -0.011 | 0.164 | within floor |
| `from_utc_timestamp.offset` | spark-off | 5.165 | 5.258 | 0.012 | 0.145 | within floor |
| `from_utc_timestamp.offset` | spark-on | 5.228 | 5.220 | -0.004 | 0.148 | within floor |

## Apple Silicon, native macOS native-reference gaps

Gaps are same-session block-aligned Spark minus native differences,
with the native A/A floor.

| Statement | Mode | Spark before | Native before | Gap before | Spark after | Native after | Gap after | Native A/A floor |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `convert_timezone` | spark-off | 0.151 | 0.074 | 0.078 | 0.152 | 0.074 | 0.077 | 0.003 |
| `convert_timezone` | spark-on | 0.156 | 0.074 | 0.081 | 0.152 | 0.074 | 0.078 | 0.003 |
| `to_utc_timestamp` | spark-off | 0.574 | 0.048 | 0.525 | 0.571 | 0.049 | 0.522 | 0.003 |
| `to_utc_timestamp` | spark-on | 0.577 | 0.048 | 0.532 | 0.569 | 0.049 | 0.521 | 0.003 |
| `from_utc_timestamp` | spark-off | 0.570 | 0.048 | 0.521 | 0.571 | 0.049 | 0.522 | 0.004 |
| `from_utc_timestamp` | spark-on | 0.570 | 0.048 | 0.521 | 0.568 | 0.049 | 0.520 | 0.004 |

## Reproduction

The [protocol](../macos_rounds/1409-calendar-projection.md) was committed
before timing. Staging source `5043874b` matched the
product and test inputs of staging head `2b9b0739`.
Candidate source `d5f9b906` was built with the same
native Rust 1.96.0 overlay. The session recorded protocol commit
`6a157af9`.

The [raw archive](time-conversions-1409-macos-calendar-projection-samples.jsonl.gz) preserves 756
process records and 6,804 retained query and projection pairs.
The [comparison data](time-conversions-1409-macos-calendar-projection-comparisons.json) reproduces the paired
results and native gaps. The Mac was on mains power in High Power
mode with sleep prevented and verified user-interactive QoS.

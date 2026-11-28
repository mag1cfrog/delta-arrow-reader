# Infallible fixed-offset array addition (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The candidate passed the paired merge rule.

The [calendar profile](time-conversions-1409-macos-calendar-profile.md)
measured 3.182 to 5.162 ns per row in the fallible fixed-offset
collection. The candidate checks the stored values against the same
calendar margin and applies an infallible array addition inside it.
The existing iterator retains the checked conversions for exceptional
batches. The fixed-zone unit differential covers both calendar
adapters, the two input limits and both directions.

The six targets improved by 2.806 to 4.040 ns per row. No control
slowed beyond its floor. The offset CONVERT_TIMEZONE cells still
cost about 21.5 ns per input row in the whole SQL path. The
fixed-offset shift cells cost 1.128 to 1.145 ns per input row.

## Results and types

The [preflight](time-conversions-1409-macos-fixed-collection-preflight.json) checked the one million full
decoded results and executed types in all 21 configurations. The
three paired literal cases agreed with their native references.
The six other cases matched corrected Spark staging. Formatting,
Clippy and the full Spark workspace passed locally, with
3,337 tests passed and three skipped in 249 targets.
The existing #1513 Spark 4.2.0 captures passed unchanged.

## Apple Silicon, native macOS

Times are ns per input row above projection. The paired change is
the median of nine block differences. The A/A floor is the largest
of the two A/A medians' absolute difference and either A/A arm's
half-range. Timing shifts within the floor are not resolvable on
Apple Silicon.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing verdict |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `convert_timezone.offset` | spark-off | 24.341 | 21.520 | -2.815 | 0.733 | faster |
| `convert_timezone.offset` | spark-on | 24.356 | 21.539 | -2.806 | 0.725 | faster |
| `to_utc_timestamp.offset` | spark-off | 5.168 | 1.128 | -4.040 | 0.154 | faster |
| `to_utc_timestamp.offset` | spark-on | 5.159 | 1.138 | -4.032 | 0.181 | faster |
| `from_utc_timestamp.offset` | spark-off | 5.158 | 1.145 | -4.032 | 0.161 | faster |
| `from_utc_timestamp.offset` | spark-on | 5.161 | 1.129 | -4.028 | 0.163 | faster |
| `convert_timezone.los_angeles` | spark-off | 22.071 | 22.039 | -0.034 | 0.598 | within floor |
| `convert_timezone.los_angeles` | spark-on | 22.035 | 22.040 | -0.003 | 0.753 | within floor |
| `to_utc_timestamp.los_angeles` | spark-off | 1.449 | 1.435 | -0.002 | 0.135 | within floor |
| `to_utc_timestamp.los_angeles` | spark-on | 1.448 | 1.437 | -0.011 | 0.053 | within floor |
| `from_utc_timestamp.los_angeles` | spark-off | 1.436 | 1.439 | -0.001 | 0.045 | within floor |
| `from_utc_timestamp.los_angeles` | spark-on | 1.437 | 1.438 | 0.001 | 0.085 | within floor |
| `convert_timezone` | native | 0.074 | 0.074 | -0.000 | 0.004 | within floor |
| `convert_timezone` | spark-off | 0.159 | 0.155 | -0.002 | 0.007 | within floor |
| `convert_timezone` | spark-on | 0.160 | 0.155 | -0.006 | 0.005 | faster |
| `to_utc_timestamp` | native | 0.047 | 0.048 | 0.001 | 0.005 | within floor |
| `to_utc_timestamp` | spark-off | 0.572 | 0.570 | -0.001 | 0.022 | within floor |
| `to_utc_timestamp` | spark-on | 0.572 | 0.570 | -0.002 | 0.015 | within floor |
| `from_utc_timestamp` | native | 0.047 | 0.049 | 0.002 | 0.002 | within floor |
| `from_utc_timestamp` | spark-off | 0.570 | 0.578 | 0.003 | 0.025 | within floor |
| `from_utc_timestamp` | spark-on | 0.572 | 0.569 | -0.001 | 0.009 | within floor |

## Apple Silicon, native macOS native-reference gaps

Gaps are same-session block-aligned Spark minus native differences,
with the native A/A floor.

| Statement | Mode | Spark before | Native before | Gap before | Spark after | Native after | Gap after | Native A/A floor |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `convert_timezone` | spark-off | 0.159 | 0.074 | 0.083 | 0.155 | 0.074 | 0.081 | 0.004 |
| `convert_timezone` | spark-on | 0.160 | 0.074 | 0.085 | 0.155 | 0.074 | 0.081 | 0.004 |
| `to_utc_timestamp` | spark-off | 0.572 | 0.047 | 0.525 | 0.570 | 0.048 | 0.521 | 0.005 |
| `to_utc_timestamp` | spark-on | 0.572 | 0.047 | 0.525 | 0.570 | 0.048 | 0.522 | 0.005 |
| `from_utc_timestamp` | spark-off | 0.570 | 0.047 | 0.523 | 0.578 | 0.049 | 0.529 | 0.002 |
| `from_utc_timestamp` | spark-on | 0.572 | 0.047 | 0.526 | 0.569 | 0.049 | 0.521 | 0.002 |

## Reproduction

The [protocol](../macos_rounds/1409-fixed-collection.md) was committed
before timing. Staging source `d3cea820` matched the
product and test inputs of staging head `b633df11`.
Candidate source `8d71062d` was built with the same
native Rust 1.96.0 overlay. The session recorded protocol commit
`b3eff69e`.

The [raw archive](time-conversions-1409-macos-fixed-collection-samples.jsonl.gz) preserves 756
process records and 6,804 retained query and projection pairs.
The [comparison data](time-conversions-1409-macos-fixed-collection-comparisons.json) reproduces the paired
results and native gaps. The Mac was on mains power in High Power
mode with sleep prevented and verified user-interactive QoS.

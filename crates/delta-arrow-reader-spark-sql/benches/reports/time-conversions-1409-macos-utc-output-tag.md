# Direct UTC output tagging (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Both literal UTC shifts passed the merge gate in both ANSI modes. Their
paired improvements were 19.184 to 19.405 ns per input row. The four
Los Angeles and fixed-offset shifts improved by 18.634 to 25.258 ns per
input row. No measured cell slowed beyond its A/A floor. The literal
shifts still cost about 0.52 ns per row above the native references.
The UTC-to-UTC CONVERT_TIMEZONE path still costs 35.803 to 36.175 ns per
row above native and is a separate cause in #1409.

The [attribution](time-conversions-1409-macos-literal-profile.md) placed
about 99% of the literal shift UDF time in its strict UTC output cast.
The direct path checks the complete microsecond buffer against Chrono's
inclusive range and shares the values and validity bitmap. Other units,
zones and batches outside the guard use the checked conversion. The
named-zone and fixed-offset shifts reach the same output cast. The
classic CONVERT_TIMEZONE cases have an untagged output.

## Results and types

The new focused differential agrees with the checked cast on both Chrono
limits, NULLs, empty arrays and slices. Out-of-range ticks take the
existing path. Formatting, Clippy and the full Spark workspace passed
on the candidate, with 3,335 tests passed and 3 skipped in 249 targets.
The existing #1513 Spark 4.2.0 capture still passes for 2,318 inputs per
ANSI mode and 56 public observations.

The [preflight](./time-conversions-1409-macos-utc-output-tag-preflight.json) confirms one million complete
decoded rows for each statement and mode. All 21 configurations keep the
same values, executed types, projection row counts and physical plans
across releases. The three paired literal statements also agree with
native. The Los Angeles and fixed-offset cells use corrected Spark
staging as their reference.

## Apple Silicon, native macOS

Times are ns per input row above projection. The paired change is the
median of nine block differences. The floor is the largest of the two
A/A medians' absolute difference and either A/A arm's half-range.
The decisions use unrounded values. Timing shifts within the floor are
not resolvable on Apple Silicon. No slower control needed a layout check.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing verdict |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `to_utc_timestamp` | native | 0.048 | 0.049 | 0.001 | 0.001 | within floor |
| `to_utc_timestamp` | spark-off | 19.826 | 0.569 | -19.255 | 0.526 | faster |
| `to_utc_timestamp` | spark-on | 19.793 | 0.569 | -19.223 | 0.563 | faster |
| `from_utc_timestamp` | native | 0.048 | 0.049 | 0.001 | 0.002 | within floor |
| `from_utc_timestamp` | spark-off | 19.974 | 0.568 | -19.405 | 0.771 | faster |
| `from_utc_timestamp` | spark-on | 19.751 | 0.570 | -19.184 | 0.446 | faster |
| `convert_timezone` | native | 0.072 | 0.072 | -0.001 | 0.002 | within floor |
| `convert_timezone` | spark-off | 36.634 | 35.874 | -0.471 | 1.396 | within floor |
| `convert_timezone` | spark-on | 36.420 | 36.246 | -0.174 | 1.341 | within floor |
| `convert_timezone.los_angeles` | spark-off | 145.979 | 144.977 | -1.032 | 2.185 | within floor |
| `convert_timezone.los_angeles` | spark-on | 146.603 | 143.657 | -3.240 | 2.245 | faster |
| `from_utc_timestamp.los_angeles` | spark-off | 93.691 | 68.185 | -25.192 | 1.376 | faster |
| `from_utc_timestamp.los_angeles` | spark-on | 92.448 | 67.294 | -25.258 | 2.306 | faster |
| `to_utc_timestamp.los_angeles` | spark-off | 90.260 | 71.008 | -19.180 | 1.887 | faster |
| `to_utc_timestamp.los_angeles` | spark-on | 90.215 | 70.202 | -19.711 | 1.397 | faster |
| `convert_timezone.offset` | spark-off | 61.612 | 61.495 | -0.055 | 1.873 | within floor |
| `convert_timezone.offset` | spark-on | 61.099 | 60.738 | -0.033 | 1.274 | within floor |
| `to_utc_timestamp.offset` | spark-off | 28.358 | 5.166 | -23.173 | 0.076 | faster |
| `to_utc_timestamp.offset` | spark-on | 28.383 | 5.167 | -23.213 | 0.149 | faster |
| `from_utc_timestamp.offset` | spark-off | 23.797 | 5.164 | -18.634 | 0.656 | faster |
| `from_utc_timestamp.offset` | spark-on | 23.842 | 5.163 | -18.671 | 0.148 | faster |

## Apple Silicon, native macOS native-reference gaps

Each gap is the median block-aligned Spark minus native difference.
The native A/A floor in the same session is used for these gaps.

| Statement | Mode | Spark before | Native before | Gap before | Spark after | Native after | Gap after | Native A/A floor |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `to_utc_timestamp` | spark-off | 19.826 | 0.048 | 19.780 | 0.569 | 0.049 | 0.521 | 0.001 |
| `to_utc_timestamp` | spark-on | 19.793 | 0.048 | 19.744 | 0.569 | 0.049 | 0.520 | 0.001 |
| `from_utc_timestamp` | spark-off | 19.974 | 0.048 | 19.926 | 0.568 | 0.049 | 0.520 | 0.002 |
| `from_utc_timestamp` | spark-on | 19.751 | 0.048 | 19.703 | 0.570 | 0.049 | 0.521 | 0.002 |
| `convert_timezone` | spark-off | 36.634 | 0.072 | 36.562 | 35.874 | 0.072 | 35.803 | 0.002 |
| `convert_timezone` | spark-on | 36.420 | 0.072 | 36.348 | 36.246 | 0.072 | 36.175 | 0.002 |

## Reproduction

The [protocol](../macos_rounds/1409-checked-utc-output-tag.md) was
committed at `4137030d` before timing. The session bound both native
Rust 1.96.0 releases, the protocol and the preflight at `0b93ec44`.
The sealed staging source was `5da5ce01` and had the same product and
test inputs as staging head `8ad7e6e7`. The candidate source was
`be8ef627`. Both builds used the same source overlay.

The [raw archive](./time-conversions-1409-macos-utc-output-tag-samples.jsonl.gz) contains all 756 successful
processes and 6,804 retained query and projection pairs. The
[comparison data](./time-conversions-1409-macos-utc-output-tag-comparisons.json) reproduces the paired
decisions and native gaps. The Mac stayed on mains power in High Power
mode with sleep prevented. User-interactive QoS was set and verified on
the benchmark main and worker threads.

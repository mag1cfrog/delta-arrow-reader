# UTC TIMESTAMP to TIMESTAMP_NTZ arrays (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The candidate passed the paired merge gate. Literal UTC CONVERT_TIMEZONE went from 36.289 to 0.152 ns per row (paired -36.141, floor 1.951)
with ANSI off and from 36.132 to 0.152 ns per row (paired -35.977, floor 0.576) with ANSI on.
The native-reference gaps remain in the second table.

The [literal profile](time-conversions-1409-macos-literal-profile.md)
found 36.107 and 36.093 ns per input row in the timestamp lambda's
TIMESTAMP-to-NTZ conversion. The new UTC array path changes the type
metadata and shares the value buffer and validity bitmap. The existing
calendar conversion still handles scalars and other session zones.

## Results and types

The focused differential tested both BIGINT limits, NULLs, empty and
nonempty slices, and both overflow modes. Formatting, Clippy and the
full Spark workspace passed locally, with 3,336 tests passed and three
skipped in 249 targets. The #1513 Spark 4.2.0 captures still pass.

The [preflight](time-conversions-1409-macos-utc-ntz-array-preflight.json) checked all one million decoded
rows, executed types and physical plans for each of 21 configurations.
The three paired literal statements agreed with native. The Los Angeles
and fixed-offset statements agreed with corrected Spark staging.

## Apple Silicon, native macOS

Times are ns per input row above projection. The paired changes use
nine block differences. The A/A floor is the largest of the absolute
difference of the A/A medians and the half-range of either arm. Cells
within their floor are not resolvable on Apple Silicon.

The paired gate uses the measured decisions in the table.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing verdict |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `convert_timezone` | native | 0.072 | 0.073 | -0.000 | 0.004 | within floor |
| `convert_timezone` | spark-off | 36.289 | 0.152 | -36.141 | 1.951 | faster |
| `convert_timezone` | spark-on | 36.132 | 0.152 | -35.977 | 0.576 | faster |
| `convert_timezone.los_angeles` | spark-off | 144.812 | 108.677 | -35.295 | 2.258 | faster |
| `convert_timezone.los_angeles` | spark-on | 144.939 | 108.483 | -35.745 | 2.835 | faster |
| `convert_timezone.offset` | spark-off | 61.581 | 24.316 | -37.222 | 1.198 | faster |
| `convert_timezone.offset` | spark-on | 61.091 | 24.335 | -36.731 | 0.755 | faster |
| `to_utc_timestamp` | native | 0.048 | 0.049 | 0.000 | 0.002 | within floor |
| `to_utc_timestamp` | spark-off | 0.571 | 0.567 | -0.004 | 0.007 | within floor |
| `to_utc_timestamp` | spark-on | 0.569 | 0.568 | -0.001 | 0.018 | within floor |
| `from_utc_timestamp` | native | 0.049 | 0.048 | -0.000 | 0.002 | within floor |
| `from_utc_timestamp` | spark-off | 0.570 | 0.568 | -0.002 | 0.004 | within floor |
| `from_utc_timestamp` | spark-on | 0.571 | 0.568 | -0.003 | 0.005 | within floor |
| `from_utc_timestamp.los_angeles` | spark-off | 67.933 | 67.359 | -0.303 | 1.354 | within floor |
| `from_utc_timestamp.los_angeles` | spark-on | 67.417 | 67.315 | -0.288 | 1.114 | within floor |
| `to_utc_timestamp.los_angeles` | spark-off | 70.786 | 70.784 | -0.224 | 1.106 | within floor |
| `to_utc_timestamp.los_angeles` | spark-on | 70.561 | 70.480 | -0.508 | 2.032 | within floor |
| `to_utc_timestamp.offset` | spark-off | 5.168 | 5.156 | -0.011 | 0.073 | within floor |
| `to_utc_timestamp.offset` | spark-on | 5.175 | 5.161 | -0.009 | 0.078 | within floor |
| `from_utc_timestamp.offset` | spark-off | 5.169 | 5.153 | -0.016 | 0.095 | within floor |
| `from_utc_timestamp.offset` | spark-on | 5.167 | 5.162 | -0.010 | 0.013 | within floor |

## Apple Silicon, native macOS native-reference gaps

Gaps use same-session block-aligned Spark minus native differences and
the native A/A floor.

| Statement | Mode | Spark before | Native before | Gap before | Spark after | Native after | Gap after | Native A/A floor |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `convert_timezone` | spark-off | 36.289 | 0.072 | 36.216 | 0.152 | 0.073 | 0.080 | 0.004 |
| `convert_timezone` | spark-on | 36.132 | 0.072 | 36.060 | 0.152 | 0.073 | 0.082 | 0.004 |
| `to_utc_timestamp` | spark-off | 0.571 | 0.048 | 0.522 | 0.567 | 0.049 | 0.518 | 0.002 |
| `to_utc_timestamp` | spark-on | 0.569 | 0.048 | 0.521 | 0.568 | 0.049 | 0.520 | 0.002 |
| `from_utc_timestamp` | spark-off | 0.570 | 0.049 | 0.522 | 0.568 | 0.048 | 0.521 | 0.002 |
| `from_utc_timestamp` | spark-on | 0.571 | 0.049 | 0.522 | 0.568 | 0.048 | 0.519 | 0.002 |

## Reproduction

The [protocol](../macos_rounds/1409-utc-ntz-array.md) was committed
before the run. Both native Rust 1.96.0 release binaries read the
same committed manifest and used the same harness overlay. Staging
source `be8ef627` matched all product and test inputs on staging
head `0545830f`. The candidate was `5043874b`. The session bound the
protocol and preflight at `9462bc4a`.

The [raw archive](time-conversions-1409-macos-utc-ntz-array-samples.jsonl.gz) contains 756
process records and 6,804 retained query and projection pairs.
The [comparison data](time-conversions-1409-macos-utc-ntz-array-comparisons.json) reproduces the paired
timings and native gaps. The Mac stayed on mains power in High Power
mode with sleep prevented and verified user-interactive QoS on its
benchmark threads.

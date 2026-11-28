# Los Angeles offset reuse within a batch (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The candidate passed the paired merge rule. The build-layout rule cleared `convert_timezone/spark-on`. [Instruction and state comparison](time-conversions-1409-macos-los-angeles-span-control-layout.json).

The [profile](time-conversions-1409-macos-calendar-profile.md) found
a Los Angeles lookup for each live row. The new path checks the
inclusive start and exclusive end of the batch's certified UTC
span. For local inputs it also excludes the gap and overlap
margins. The committed fixture occupies one day inside a stable
span, so it uses one named lookup per eligible batch. The existing
calendar resolver handles mixed spans and boundary values. The
focused differential covers all 310 bounds and 309 complete spans
in both directions and both calendar adapters, with unsorted rows
and NULLs.

All six named-zone cells improved, with paired changes of -88.092
to -66.296 ns per input row. The literal UTC CONVERT_TIMEZONE
ANSI-on control measured +0.005125 ns against a 0.0029995 ns floor.
The plan uses the literal lazy identity, its timestamp lambda and
the UTC NTZ coercion. The compiled check found matching normalized
instructions in 20 routines (7,250 instructions) and 25 vtable
methods. ConvertTzLazy, SparkTimestampToNtz and SparkResultMetadata
retain sizes of 160, 96 and 40 bytes at eight-byte alignment.
The two relocated bounds-panic records have the same file and
column and updated source line numbers. The three-lambda plan
never takes those branches. The observed control flag is a
build-layout shift under rule 5. The other controls are within
their floors.

## Results and types

The [preflight](time-conversions-1409-macos-los-angeles-span-preflight.json) checked the one million full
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
| `convert_timezone.los_angeles` | spark-off | 109.386 | 22.000 | -87.328 | 1.999 | faster |
| `convert_timezone.los_angeles` | spark-on | 110.276 | 22.022 | -88.092 | 5.157 | faster |
| `to_utc_timestamp.los_angeles` | spark-off | 71.175 | 1.436 | -69.734 | 1.478 | faster |
| `to_utc_timestamp.los_angeles` | spark-on | 71.173 | 1.439 | -69.743 | 1.473 | faster |
| `from_utc_timestamp.los_angeles` | spark-off | 67.729 | 1.434 | -66.296 | 0.973 | faster |
| `from_utc_timestamp.los_angeles` | spark-on | 68.024 | 1.437 | -66.588 | 1.316 | faster |
| `convert_timezone` | native | 0.072 | 0.073 | 0.001 | 0.002 | within floor |
| `convert_timezone` | spark-off | 0.151 | 0.157 | 0.005 | 0.006 | within floor |
| `convert_timezone` | spark-on | 0.152 | 0.157 | 0.005 | 0.003 | slower |
| `to_utc_timestamp` | native | 0.048 | 0.047 | -0.001 | 0.006 | within floor |
| `to_utc_timestamp` | spark-off | 0.568 | 0.569 | 0.003 | 0.004 | within floor |
| `to_utc_timestamp` | spark-on | 0.568 | 0.568 | 0.000 | 0.005 | within floor |
| `from_utc_timestamp` | native | 0.048 | 0.048 | -0.001 | 0.001 | within floor |
| `from_utc_timestamp` | spark-off | 0.569 | 0.569 | 0.000 | 0.003 | within floor |
| `from_utc_timestamp` | spark-on | 0.566 | 0.571 | 0.005 | 0.005 | within floor |
| `convert_timezone.offset` | spark-off | 24.396 | 24.341 | -0.047 | 0.226 | within floor |
| `convert_timezone.offset` | spark-on | 24.353 | 24.363 | 0.004 | 0.235 | within floor |
| `to_utc_timestamp.offset` | spark-off | 5.159 | 5.152 | 0.006 | 0.034 | within floor |
| `to_utc_timestamp.offset` | spark-on | 5.156 | 5.158 | -0.008 | 0.020 | within floor |
| `from_utc_timestamp.offset` | spark-off | 5.157 | 5.162 | -0.007 | 0.218 | within floor |
| `from_utc_timestamp.offset` | spark-on | 5.157 | 5.150 | -0.005 | 0.135 | within floor |

## Apple Silicon, native macOS native-reference gaps

Gaps are same-session block-aligned Spark minus native differences,
with the native A/A floor.

| Statement | Mode | Spark before | Native before | Gap before | Spark after | Native after | Gap after | Native A/A floor |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `convert_timezone` | spark-off | 0.151 | 0.072 | 0.078 | 0.157 | 0.073 | 0.085 | 0.002 |
| `convert_timezone` | spark-on | 0.152 | 0.072 | 0.079 | 0.157 | 0.073 | 0.085 | 0.002 |
| `to_utc_timestamp` | spark-off | 0.568 | 0.048 | 0.519 | 0.569 | 0.047 | 0.523 | 0.006 |
| `to_utc_timestamp` | spark-on | 0.568 | 0.048 | 0.520 | 0.568 | 0.047 | 0.523 | 0.006 |
| `from_utc_timestamp` | spark-off | 0.569 | 0.048 | 0.521 | 0.569 | 0.048 | 0.521 | 0.001 |
| `from_utc_timestamp` | spark-on | 0.566 | 0.048 | 0.518 | 0.571 | 0.048 | 0.524 | 0.001 |

## Reproduction

The [protocol](../macos_rounds/1409-los-angeles-span.md) was committed
before timing. Staging source `5043874b` matched the
product and test inputs of staging head `ebf2c406`.
Candidate source `d3cea820` was built with the same
native Rust 1.96.0 overlay. The session recorded protocol commit
`fb42de03`.

The [raw archive](time-conversions-1409-macos-los-angeles-span-samples.jsonl.gz) preserves 756
process records and 6,804 retained query and projection pairs.
The [comparison data](time-conversions-1409-macos-los-angeles-span-comparisons.json) reproduces the paired
results and native gaps. The Mac was on mains power in High Power
mode with sleep prevented and verified user-interactive QoS.

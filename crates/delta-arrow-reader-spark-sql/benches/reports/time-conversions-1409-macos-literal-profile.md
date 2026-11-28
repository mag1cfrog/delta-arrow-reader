# Literal UTC conversion attribution on macOS (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The strict UTC output tag inside ConvertTz takes 19.338 to 19.473
ns per input row for the two shifts, about 99% of the conversion
clock. The outer physical plans already remove the final cast to
the same tagged type. In CONVERT_TIMEZONE, the timestamp-to-NTZ
input coercion takes 36.107 / 36.093 ns per row in ANSI off / on.
It accounts for almost the entire timestamp lambda.

The [committed protocol](../macos_rounds/1409-literal-utc-profile.md)
pins staging `284946ed` and three unchanged million-row statements.
The probe and the uninstrumented #1603 release match in complete
decoded rows, executed types and physical plans in all three modes.
Spark also matches the native reference on each statement.

**Apple Silicon, native macOS.** Probe median / A/A floor in ns per
input row. Whole query excludes the matching projection. Other
rows show nested work within the query.

| Statement | Mode | Whole query | ConvertTz | Strict tag | Physical untag |
| --- | --- | ---: | ---: | ---: | ---: |
| TO_UTC_TIMESTAMP | Native | 0.044 / 0.002 | N/A | N/A | N/A |
| TO_UTC_TIMESTAMP | ANSI off | 19.692 / 0.440 | 19.597 / 0.436 | 19.457 / 0.438 | 0.030 / 0.002 |
| TO_UTC_TIMESTAMP | ANSI on | 19.571 / 0.506 | 19.474 / 0.510 | 19.338 / 0.505 | 0.030 / 0.002 |
| FROM_UTC_TIMESTAMP | Native | 0.044 / 0.003 | N/A | N/A | N/A |
| FROM_UTC_TIMESTAMP | ANSI off | 19.660 / 0.402 | 19.568 / 0.398 | 19.431 / 0.396 | 0.030 / 0.001 |
| FROM_UTC_TIMESTAMP | ANSI on | 19.697 / 0.289 | 19.610 / 0.263 | 19.473 / 0.261 | 0.031 / 0.002 |

**Apple Silicon, native macOS.** CONVERT_TIMEZONE probe median /
A/A floor in ns per input row. The timestamp coercion is nested
inside the lambda. Native uses the metadata untag cast.

| Mode | Whole query | Lambda setup | Timestamp lambda | Timestamp to NTZ | Extract array |
| --- | ---: | ---: | ---: | ---: | ---: |
| Native | 0.075 / 0.004 | N/A | N/A | N/A | N/A |
| ANSI off | 36.284 / 0.653 | 0.069 / 0.002 | 36.146 / 0.653 | 36.107 / 0.652 | 0.002 / 0.000 |
| ANSI on | 36.262 / 1.834 | 0.070 / 0.005 | 36.133 / 1.808 | 36.093 / 1.807 | 0.002 / 0.000 |

The two shift plans execute `convert_tz(UTC, UTC, CAST(ts AS
Timestamp(µs)))`. Each measured Spark call handles 123 batches.
The singleton converter already returns the original microseconds
for equal UTC zones. The next candidate can tag the same buffer
directly when the strict UTC cast would accept every value.
Range exceptions retain the checked path. The same strict tagged
output call also runs in the non-UTC shift statements.

CONVERT_TIMEZONE executes `convert_tz_lazy` and reaches the
`spark_timestamp_to_ntz` call in its timestamp lambda 123 times.
Setup takes about 0.07 ns per row and array extraction takes
about 0.002 ns. The attributed repeated work is converting
each timestamp to its UTC session wall clock.

The phase clocks include overhead. The whole statement medians
in this probe belong to this instrumented release. The stored
#1560 baseline selects the cases. Candidate decisions use a
new same-session pair of uninstrumented executables.

The scratch cast probe failed to compile on its first attempt
because the timestamp variant was qualified in the wrong scope.
That was corrected before preflight and timing. No initial
timing samples were produced. The final run completed all 162
processes with 1,458 retained query/projection pairs and their
snapshots. Formatting, strict root-package Clippy and the full
workspace suite passed on identical product and test inputs
at `5da5ce01`.

- [Exact preflight and physical plans](time-conversions-1409-macos-literal-profile-preflight.json)
- [Phase medians, floors and counts](time-conversions-1409-macos-literal-profile-phases.json)
- [Compressed raw samples and phase snapshots](time-conversions-1409-macos-literal-profile-samples.jsonl.gz)

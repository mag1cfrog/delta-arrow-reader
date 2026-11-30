# Sharing parser error finalization (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release, staging product `2f8e6fd4`, candidate `f3d31498`.

## Apple Silicon, native macOS

Sharing error extraction across parser result types saved 115,408
stripped bytes in the linked CLI, from 161,352,688 to 161,237,280.
The two parser builds agreed on outputs, errors and state across 18
inputs. The full Spark workspace passed 3,352 tests, with three
ignored, across 252 test binaries. Formatting and Clippy passed.
[Size receipt](footprint-1561-macos-parser-finalization-size.json).

Both startup commands finished within their session's A/A floor. The
paired change is the median of nine block differences. The floor is the
larger of the two builds' A/A floors.

| Command | Staging ms | Candidate ms | Paired change ms | Floor ms |
| --- | ---: | ---: | ---: | ---: |
| dar --version | 208.969 | 208.035 | -0.977 | 4.264 |
| Trivial BIGINT query | 214.659 | 213.510 | -1.322 | 4.239 |

All 324 fresh processes exited successfully. The ordinary and timed
executables returned the same version and typed query result.
[Startup decisions](footprint-1561-macos-parser-finalization-startup-decisions.json),
[raw samples](footprint-1561-macos-parser-finalization-startup-samples.jsonl.gz),
[startup preflight](footprint-1561-macos-parser-finalization-startup-preflight.json).

Both SQL planners passed 120 result and type checks, and all 678
planning trace records agreed. The 31 SF1 execution cells matched
across builds, including 18 comparisons with native results and two
between ANSI modes. Of the 19 scalar functions, 18 qualified for
timing in 49 modes. DATE_FORMAT returned the same executed types as
native, but the formatted strings differed in both Spark modes on
both builds. The earlier DATE_FORMAT round records the pattern
difference. The Spark EXISTS result below keeps this candidate on its held branch.
[Planning checks](footprint-1561-macos-parser-finalization-plan-preflight.json),
[SF1 checks](footprint-1561-macos-parser-finalization-execution-preflight.json),
[function checks](footprint-1561-macos-parser-finalization-functions-preflight.json),
[DATE_FORMAT](functions-1516-macos-round.md),
[session protocol](footprint-1561-macos-parser-finalization-hot-protocol.md).

## SQL planning on Apple Silicon, native macOS

The session retained 38,880 observations in 4,320 processes. Across 120 cells, 2 improved beyond the A/A floor, 2 slowed beyond it and 116 fell within it.
The cell table gives staging, candidate, paired change and floor in total planning ns.

[Cell table](footprint-1561-macos-parser-finalization-plan-cells.csv), [all decisions](footprint-1561-macos-parser-finalization-plan-comparisons.json),
[raw samples](footprint-1561-macos-parser-finalization-plan-samples.jsonl.gz).

With ANSI off, the Spark EXISTS statement took 493.834 us on staging
and 778.126 us on the candidate. Its paired increase of 270.417 us
exceeded the 235.416 us floor. This statement runs the changed Spark
parser, so the candidate fails the planning gate. The Spark array
projection improved by 141.792 us against a floor of 124.249 us.
The native inner join also crossed its floor (+173.667 us against
172.541 us). The native DISTINCT projection improved by 72.042 us
against a floor of 51.730 us.

## SF1 execution on Apple Silicon, native macOS

The session retained 8,748 observations in 1,116 processes. Across 31 cells, 0 improved beyond the A/A floor, 12 slowed beyond it and 19 fell within it.
The cell table gives staging, candidate, paired change and floor in query completion ns.

[Cell table](footprint-1561-macos-parser-finalization-execution-cells.csv), [all decisions](footprint-1561-macos-parser-finalization-execution-comparisons.json),
[raw samples](footprint-1561-macos-parser-finalization-execution-samples.jsonl.gz).

The native, Spark ANSI-off and Spark ANSI-on cells crossed their floors
for the same four statements. This metric includes planning and the
complete query execution.

| SF1 statement | Native change / floor (ms) | Spark ANSI off (ms) | Spark ANSI on (ms) |
| --- | ---: | ---: | ---: |
| date_fallback | +5.170 / 1.654 | +5.125 / 2.569 | +5.273 / 2.414 |
| timestamp_ltz | +4.695 / 1.769 | +3.151 / 1.639 | +3.843 / 1.327 |
| timestamp_ntz | +3.101 / 1.971 | +3.483 / 1.688 | +3.465 / 2.195 |
| date_format_string | +4.295 / 4.264 | +11.426 / 2.708 | +12.438 / 3.360 |

## Scalar execution on Apple Silicon, native macOS

The session retained 15,876 observations in 1,764 processes. Across 49 cells, 2 improved beyond the A/A floor, 2 slowed beyond it and 45 fell within it.
The cell table gives staging, candidate, paired change and floor in ns per input row above projection.

[Cell table](footprint-1561-macos-parser-finalization-functions-cells.csv), [all decisions](footprint-1561-macos-parser-finalization-functions-comparisons.json),
[raw samples](footprint-1561-macos-parser-finalization-functions-samples.jsonl.gz).

With ANSI off and on respectively, VARIANT_GET went from 695.170 to
702.797 and from 697.571 to 703.494 ns per input row. Its paired
increases of 7.506 and 8.575 exceeded floors of 4.616 and 6.048.
FROM_UNIXTIME improved by 10.309 and 10.596 against floors of 1.944
and 1.119. Every native scalar control stayed within its floor.
Across all four sessions, the report retains 63,828 observations from
7,524 processes.

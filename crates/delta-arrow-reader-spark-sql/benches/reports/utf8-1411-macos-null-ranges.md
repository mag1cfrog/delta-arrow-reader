# Contiguous UTF-8 NULL runs on macOS (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The candidate passes. The contiguous UTF-8 guard shared by
ENCODE and DECODE compares offsets at each NULL run's endpoints.
Monotone offsets give the same decision as testing every NULL
slot. Hidden bytes and invalid UTF-8 retain the existing paths.
The [attribution](scalars-1411-macos-attribution.md) measured
0.569 ns per input row in ENCODE's previous check.

## Apple Silicon, native macOS

Times are ns per input row above projection. Changes are paired
by block. The A/A floor is the maximum of the difference between
the two arm medians and their half-ranges.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| ENCODE | Native | 0.072 | 0.071 | -0.001 | 0.002 | within floor |
| ENCODE | ANSI off | 0.591 | 0.192 | -0.399 | 0.012 | faster |
| ENCODE | ANSI on | 0.592 | 0.190 | -0.403 | 0.012 | faster |
| DECODE | Native | 0.899 | 0.904 | +0.004 | 0.027 | within floor |
| DECODE | ANSI off | 1.444 | 1.023 | -0.414 | 0.007 | faster |
| DECODE | ANSI on | 1.440 | 1.024 | -0.417 | 0.030 | faster |

ENCODE and DECODE improve in both ANSI modes. The native casts
are within their floors, so their changes are not resolvable
on Apple Silicon. The next table gives the remaining
Spark-minus-native gaps from the same session.

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| ENCODE | ANSI off | +0.519 | +0.121 | 0.002 |
| ENCODE | ANSI on | +0.521 | +0.120 | 0.002 |
| DECODE | ANSI off | +0.544 | +0.118 | 0.027 |
| DECODE | ANSI on | +0.542 | +0.117 | 0.027 |

Both builds and both ANSI modes matched native on all 1,000,000
rows and executed types for each statement. The 24-row boundary
comparison preserves DECODE, TO_CHAR and TO_VARCHAR results,
names and types. Both ANSI modes retain the exact malformed
UTF-8 failure. The guard differential covers runs across bitmap
boundaries, slices, empty batches, hidden bytes and both offset
widths. The existing per-row conversion and error tests passed.
Formatting, strict Spark-package Clippy and the full workspace
passed, with 3,342 tests passing and 3 skipped across 249 targets.

The [protocol](../macos_rounds/1411-utf8-null-ranges.md) was
committed at `580fcf114efe3b4bd80dd9743e8e3a3a61501f4e` before
timing. All 216 processes and 1,944 retained query/projection
pairs completed.

- [Preflight and release receipts](utf8-1411-macos-null-ranges-preflight.json)
- [Exact paired estimates and native gaps](utf8-1411-macos-null-ranges-comparisons.json)
- [Compressed raw samples](utf8-1411-macos-null-ranges-samples.jsonl.gz)

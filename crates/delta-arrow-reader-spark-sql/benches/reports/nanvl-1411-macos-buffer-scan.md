# NANVL buffer check on macOS (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The candidate passes. It checks contiguous DOUBLE values for
NaNs in blocks and checks only NULL positions for positive-zero
storage. The accepted buffer and the result of the fallback
match the original. Both arguments still evaluate. The
[attribution](scalars-1411-macos-attribution.md) measured about 1.015
ns per input row in the previous check.

## Apple Silicon, native macOS

Times are ns per input row above projection. Changes are paired
by block. Each floor is the maximum of the absolute difference
between the A/A medians and the two arm half-ranges.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| NANVL | Native | 0.223 | 0.221 | -0.004 | 0.008 | within floor |
| NANVL | ANSI off | 1.209 | 0.493 | -0.716 | 0.111 | faster |
| NANVL | ANSI on | 1.208 | 0.489 | -0.717 | 0.014 | faster |

The native CASE is within its floor. Its change is not resolvable
on Apple Silicon. The paired Spark-minus-native gaps remain open.

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| NANVL | ANSI off | +0.987 | +0.272 | 0.008 |
| NANVL | ANSI on | +0.981 | +0.268 | 0.008 |

Both releases and both ANSI modes matched native on all one million
rows and executed types. The committed failing replacement query
returned the same 24 Float64 results with ANSI off and the same
CAST_INVALID_INPUT failure with ANSI on. The block differential
matched the original per-row check across bitmap boundaries,
including sliced arrays, hidden NULL payloads and NaNs. The
existing NANVL bit and error differential passed. Formatting,
strict Spark-package Clippy and full workspace tests passed,
with 3,340 tests passing and 3 skipped across 249 targets.

The [protocol](../macos_rounds/1411-nanvl-buffer-scan.md)
was committed at `a3986690f3d1ce89909f8b9e2c402dbeacb2b19f`
before measurement. All 108 processes and 972 retained
query/projection pairs completed.

- [Preflight and release receipts](nanvl-1411-macos-buffer-scan-preflight.json)
- [Exact paired estimates and native gaps](nanvl-1411-macos-buffer-scan-comparisons.json)
- [Compressed raw samples](nanvl-1411-macos-buffer-scan-samples.jsonl.gz)

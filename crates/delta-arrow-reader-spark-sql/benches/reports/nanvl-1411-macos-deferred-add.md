# Deferred NANVL DOUBLE addition on macOS (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The candidate passes. For a DOUBLE column and the same column
plus a DOUBLE literal, the left-buffer check can return the
result before the replacement addition. If a batch needs the
addition, it uses the same borrowed DOUBLE operation and the
native NANVL kernel. Other Spark plans keep eager evaluation.

The first untimed preflight exposed a missed planner shape.
Spark resolves the tested addition with an identity DOUBLE cast
on the column and a DECIMAL literal cast to DOUBLE. The final
candidate recognizes the identity cast and retains conversion of
the literal. Both ANSI plans reach the candidate route. Only the
final executable was measured.

## Apple Silicon, native macOS

Times are ns per input row above projection. Changes are paired
by block. Each floor is the maximum of the difference between
A/A arm medians and the two arm half-ranges.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| NANVL | Native | 0.222 | 0.224 | +0.002 | 0.028 | within floor |
| NANVL | ANSI off | 0.512 | 0.212 | -0.291 | 0.080 | faster |
| NANVL | ANSI on | 0.526 | 0.248 | -0.299 | 0.062 | faster |

The same-session Spark-minus-native gaps are within the native
floor after the change. Any remaining gap is not resolvable
on Apple Silicon.

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| NANVL | ANSI off | +0.277 | -0.015 | 0.028 |
| NANVL | ANSI on | +0.283 | -0.014 | 0.028 |

All 1,000,000 rows and executed types matched across both
releases and native in both ANSI modes. The failing replacement
kept the original eager NANVL plan, returned the same 24 rows
with ANSI off and raised the same CAST_INVALID_INPUT failure
with ANSI on. The differential preserves exact NaN and signed
zero bits, infinity, sliced arrays and visible and hidden NULL
positions. Formatting, strict Spark-package Clippy and the full
workspace passed. The workspace ran 249 targets with 3,341
tests passing and 3 skipped.

The [protocol](../macos_rounds/1411-nanvl-deferred-add.md)
was committed at `113b5185116ea23435d463e00c788abd9b6c74b4`
before timing. All 108 processes and 972 retained
query/projection pairs completed.

- [Preflight and release receipts](nanvl-1411-macos-deferred-add-preflight.json)
- [Exact paired estimates and native gaps](nanvl-1411-macos-deferred-add-comparisons.json)
- [Compressed raw samples](nanvl-1411-macos-deferred-add-samples.jsonl.gz)

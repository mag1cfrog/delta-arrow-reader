# INLINE_OUTER masks empty list columns during projection (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The candidate passes. Field projection handles the empty-list
mask as part of reading a List or LargeList column. It retains the
parent validity when offsets already describe nonempty lists. Empty
parents become NULL so outer expansion still preserves a row for
them. Other forms use the general CASE. The
[profile](inline-generators-1411-macos-attribution.md) measured
1.927 ns per row in that CASE on the committed list-column input.

## Apple Silicon, native macOS

Times are ns per input row above projection. Changes use the
median of the block-level differences. Each A/A floor is the
maximum of the arm median difference and the two arm half-ranges.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| INLINE_OUTER | Native | 0.046 | 0.047 | +0.001 | 0.001 | within floor |
| INLINE_OUTER | ANSI off | 2.741 | 0.805 | -1.936 | 0.082 | faster |
| INLINE_OUTER | ANSI on | 2.742 | 0.806 | -1.932 | 0.010 | faster |
| INLINE | Native | 1.689 | 1.694 | +0.008 | 0.018 | within floor |
| INLINE | ANSI off | 2.112 | 2.115 | +0.002 | 0.012 | within floor |
| INLINE | ANSI on | 2.112 | 2.106 | -0.001 | 0.010 | within floor |
| STACK | Native | 42.866 | 43.210 | +0.377 | 0.696 | within floor |
| STACK | ANSI off | 42.806 | 43.062 | +0.230 | 1.015 | within floor |
| STACK | ANSI on | 42.824 | 43.063 | +0.178 | 0.652 | within floor |

INLINE_OUTER improves by 1.936 ns with ANSI off and 1.932 ns
with ANSI on. All seven controls fall within their floors and
are not resolvable on Apple Silicon.

The next table gives the within-block Spark-minus-native gaps
from this session. Field projection and unnesting remain in both
Spark plans. INLINE and INLINE_OUTER still have open differences.

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| INLINE_OUTER | ANSI off | +2.695 | +0.758 | 0.001 |
| INLINE_OUTER | ANSI on | +2.695 | +0.758 | 0.001 |
| INLINE | ANSI off | +0.420 | +0.414 | 0.018 |
| INLINE | ANSI on | +0.424 | +0.413 | 0.018 |
| STACK | ANSI off | -0.033 | -0.156 | 0.696 |
| STACK | ANSI on | -0.028 | -0.080 | 0.696 |

Both builds matched complete decoded rows and executed types
against native and in both ANSI modes. INLINE returned 937,500
rows, INLINE_OUTER 1,000,000 and STACK 2,000,000. The 24-row INLINE
and 32-row INLINE_OUTER boundary cases matched decoded rows,
executed types and column names. Both candidate plans omit
the CASE and emptiness UDF and retain field projection and
UnnestExec. The new differential in the full workspace exercises
both offset widths, empty and NULL lists, NULL STRUCTs and children,
slices, multi-item lists and field metadata. Formatting, strict
Spark-package Clippy and the workspace passed, with 3,339 tests
passing and 3 skipped across 249 targets.

The [protocol](../macos_rounds/1411-inline-outer-list-mask.md)
was committed at `1c4b170dcc606aa7bc07154e114ee0f2261f9be3`
before timing. All 324 processes and 2,916 retained pairs completed.

- [Preflight and release receipts](inline-outer-1411-macos-column-mask-preflight.json)
- [Exact paired estimates and native gaps](inline-outer-1411-macos-column-mask-comparisons.json)
- [Compressed raw samples](inline-outer-1411-macos-column-mask-samples.jsonl.gz)

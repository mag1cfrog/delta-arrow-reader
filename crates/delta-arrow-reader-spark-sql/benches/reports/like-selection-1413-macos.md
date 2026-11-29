# Plain-prefix LIKE selection on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Merge the candidate. LIKE improves by 3.608 ns per input row in ANSI off and 3.612
ns in ANSI on. Its remaining gaps to native are -0.038 and
-0.036 ns against a 0.133 ns native floor. All seven controls
stay within their paired floors. The tighter native comparison
still resolves a separate ILIKE gap of 0.285 and 0.252 ns
with a 0.200 ns native floor, and the ILIKE control did not slow.

The [LIKE profile](like-1413-macos-attribution.md) measured the
batch filter and result scatter around the nullable source.
The candidate marks a plain default-escape ASCII prefix over
a Utf8 column. The existing physical evaluator checks the right
operand before passing the unfiltered values and validity into
Spark LIKE. The original Spark UDF and mandatory literal
initialization remain in the plan.

## Apple Silicon, native macOS

Times are ns per input row above projection. Paired changes
and native gaps are medians of within-block differences. Each
floor uses two staging A/A arms.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| LIKE | Native | 2.169 | 2.164 | -0.002 | 0.133 | within floor |
| LIKE | ANSI off | 5.735 | 2.126 | -3.608 | 0.270 | faster |
| LIKE | ANSI on | 5.738 | 2.126 | -3.612 | 0.187 | faster |
| ILIKE | Native | 3.644 | 3.619 | -0.017 | 0.200 | within floor |
| ILIKE | ANSI off | 3.895 | 3.908 | -0.008 | 0.238 | within floor |
| ILIKE | ANSI on | 3.912 | 3.876 | -0.039 | 0.165 | within floor |
| Dynamic LIKE | Native | 11.012 | 11.005 | -0.009 | 0.387 | within floor |
| Dynamic LIKE | ANSI off | 7.170 | 7.167 | -0.006 | 0.333 | within floor |
| Dynamic LIKE | ANSI on | 7.172 | 7.213 | +0.032 | 0.296 | within floor |

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| LIKE | ANSI off | +3.567 | -0.038 | 0.133 |
| LIKE | ANSI on | +3.577 | -0.036 | 0.133 |
| ILIKE | ANSI off | +0.255 | +0.285 | 0.200 |
| ILIKE | ANSI on | +0.270 | +0.252 | 0.200 |
| Dynamic LIKE | ANSI off | -3.843 | -3.831 | 0.387 |
| Dynamic LIKE | ANSI on | -3.846 | -3.827 | 0.387 |

Rows and executed types match in both releases and all modes
for all one million rows of each statement. The focused
differential verifies the plain prefix admission and the
dynamic pattern fallback in both ANSI modes. Its invalid
dynamic pattern is masked by a NULL source. Existing fixtures
cover escaped prefixes, UTF-8 arrays and views, empty input,
and local assertion errors under LIMIT 0.

Formatting, strict Spark-package Clippy and the full workspace
passed with 3,346 passing tests, 3 skipped and 249 targets.
The [protocol](../macos_rounds/1413-like-selection.md) was
committed at `a74d7d9aec2151dcbd1659d0f7f03665b0a35f64` before timing. All 324 processes completed
with 2,916 retained query/projection pairs.

- [Preflight and release receipts](like-selection-1413-macos-preflight.json)
- [Exact paired estimates and native gaps](like-selection-1413-macos-comparisons.json)
- [Compressed raw samples](like-selection-1413-macos-samples.jsonl.gz)

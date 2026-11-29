# BIGINT NULLIF selection on macOS (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `b707a1c3`, candidate
product `482672e6`.

## Apple Silicon, native macOS

The candidate passes the frozen merge rule in both ANSI modes. The
physical plan reads the INT column directly. The exact BIGINT widening
moves into the existing NULLIF comparison and the evaluator skips the
input filter and output scatter. The original selected route still handles
unknown or fallible right expressions.

| BIGINT mode | Staging | Candidate | Paired change | A/A floor |
| --- | ---: | ---: | ---: | ---: |
| native | 0.585 | 0.587 | +0.006 | 0.018 |
| spark-off | 4.864 | 0.521 | -4.328 | 0.051 |
| spark-on | 4.859 | 0.531 | -4.330 | 0.118 |

Values are ns per input row after subtracting plain projection in each process.
Spark minus native goes from +4.271/+4.281 ns to -0.064/-0.059 ns,
ANSI off/on, against a 0.018 ns native A/A floor.

All DOUBLE controls land within their floors. Values below are
execution ms per 262,144 rows.

| DOUBLE control | Mode | Staging | Candidate | Paired change | A/A floor |
| --- | --- | ---: | ---: | ---: | ---: |
| computed_right-sparse-8192 | native | 0.1959 | 0.1953 | +0.0002 | 0.0209 |
| computed_right-sparse-8192 | spark-off | 0.3023 | 0.2997 | -0.0046 | 0.0047 |
| computed_right-sparse-8192 | spark-on | 0.3009 | 0.3007 | -0.0002 | 0.0043 |
| columns-sparse-8192 | native | 0.1103 | 0.1110 | +0.0009 | 0.0164 |
| columns-sparse-8192 | spark-off | 0.2306 | 0.2326 | -0.0004 | 0.0103 |
| columns-sparse-8192 | spark-on | 0.2310 | 0.2319 | +0.0004 | 0.0134 |
| column_zero-sparse-8192 | native | 0.0774 | 0.0769 | -0.0006 | 0.0079 |
| column_zero-sparse-8192 | spark-off | 0.1548 | 0.1546 | +0.0003 | 0.0042 |
| column_zero-sparse-8192 | spark-on | 0.1540 | 0.1542 | +0.0008 | 0.0052 |
| column_nonzero-sparse-8192 | native | 0.0770 | 0.0773 | +0.0003 | 0.0025 |
| column_nonzero-sparse-8192 | spark-off | 0.0899 | 0.0895 | -0.0001 | 0.0137 |
| column_nonzero-sparse-8192 | spark-on | 0.0900 | 0.0900 | -0.0003 | 0.0117 |

Both releases passed the exact 72-shape native and formula preflight in
both ANSI modes, plus the general BIGINT sweep case. The preflight
retains the physical plans and typed reference comparisons. The new
differential test checks the original selection against the candidate
on the signed INT limits, BIGINT values beyond DOUBLE precision, NULLs,
sliced inputs and empty inputs. Local formatting and strict Clippy
passed. The full Spark workspace passed 3,347 tests with three skipped
across 249 test binaries. Existing recorded outcomes are unchanged.

The [committed protocol](nullif-620-macos-bigint-protocol.md),
[preflight](nullif-620-macos-bigint-preflight.json), and
[comparison details](nullif-620-macos-bigint-comparisons.json) bind
the two release builds. The [compressed raw samples](nullif-620-macos-bigint-samples.jsonl.gz)
retain 540 processes and 4,860 observations.

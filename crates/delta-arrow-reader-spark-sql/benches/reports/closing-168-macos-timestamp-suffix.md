# Empty suffix in the default timestamp formatter

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The candidate passes the merge rule. Default FROM_UNIXTIME improved by 9.092 ns/input row with ANSI off and 9.588 with ANSI on, against floors of 2.859 and 2.875. The explicit default pattern also improved in both modes. Six staging-to-candidate comparisons were faster, 12 were within their floors and none were slower.

The measured staging formatter has 487 instructions and calls a separate 105-instruction append routine. In the candidate, the compiler inlined row finalization in the 559-instruction formatter. The Arrow builder still records the row validity and final byte offset. Timing measures the whole query, including the effect of this change on generated code.

The original baseline is still faster than the candidate for default FROM_UNIXTIME. The residual paired differences are +3.373 ns/input row with ANSI off (floor 2.859) and +3.048 with ANSI on (floor 2.875). Both closing differences remain open. The comparison identifies the cost recovered by specializing the suffix. It does not isolate a further source change responsible for the residual.

The [14-release date history](https://github.com/mag1cfrog/delta-arrow-reader/blob/6e53e7d6/crates/delta-arrow-reader-spark-sql/benches/reports/closing-168-macos-datetime-history.md) traced a change in generated code at #1649 to the empty suffix appended after writing each non-NULL timestamp. The candidate passes a zero-sized empty suffix to the existing Arrow string builder. It keeps the formatter and all decisions about NULLs, offsets and errors. The [protocol and pass rule](https://github.com/mag1cfrog/delta-arrow-reader/blob/5514f58e/crates/delta-arrow-reader-spark-sql/benches/macos_closing/timestamp-suffix.md) specify the three releases and their A/A arms.

**Apple Silicon, native macOS.** All values are ns per input row after projection subtraction. The change and floor in each column come from that pair in this session. Before and after are marginal medians. Decisions use the median of the nine paired differences.

| Statement | Mode | Baseline | Staging | Candidate | Candidate minus staging / floor | Candidate minus baseline / floor |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| FROM_UNIXTIME | native | 197.027 | 201.398 | 196.259 | -4.831 / 3.924 | -0.686 / 3.924 |
| FROM_UNIXTIME | spark-off | 120.875 | 133.211 | 124.252 | -9.092 / 2.859 | +3.373 / 2.859 |
| FROM_UNIXTIME | spark-on | 121.023 | 133.430 | 123.654 | -9.588 / 2.875 | +3.048 / 2.875 |
| TIMESTAMP_SECONDS | native | 21.797 | 22.032 | 21.911 | +0.076 / 0.508 | +0.048 / 0.508 |
| TIMESTAMP_SECONDS | spark-off | 4.427 | 4.447 | 4.409 | +0.014 / 0.245 | +0.015 / 0.245 |
| TIMESTAMP_SECONDS | spark-on | 4.426 | 4.412 | 4.408 | +0.008 / 0.217 | -0.006 / 0.217 |
| TO_UNIX_TIMESTAMP | native | 23.024 | 22.920 | 22.930 | -0.053 / 0.997 | -0.029 / 0.997 |
| TO_UNIX_TIMESTAMP | spark-off | 12.845 | 12.870 | 12.851 | +0.032 / 0.543 | -0.023 / 0.543 |
| TO_UNIX_TIMESTAMP | spark-on | 12.818 | 12.728 | 12.842 | +0.108 / 0.540 | -0.052 / 0.540 |
| UNIX_TIMESTAMP | native | 22.948 | 22.873 | 23.013 | +0.120 / 0.631 | -0.160 / 0.631 |
| UNIX_TIMESTAMP | spark-off | 12.746 | 12.736 | 12.799 | +0.090 / 0.452 | +0.042 / 0.452 |
| UNIX_TIMESTAMP | spark-on | 12.760 | 12.827 | 12.939 | +0.078 / 0.433 | +0.104 / 0.433 |
| FROM_UNIXTIME.EXPLICIT_DEFAULT | native | 196.934 | 200.558 | 196.351 | -4.391 / 3.494 | -0.574 / 3.494 |
| FROM_UNIXTIME.EXPLICIT_DEFAULT | spark-off | 121.381 | 132.340 | 124.476 | -7.898 / 3.411 | +3.559 / 3.411 |
| FROM_UNIXTIME.EXPLICIT_DEFAULT | spark-on | 120.795 | 132.745 | 124.497 | -7.892 / 3.582 | +3.736 / 3.582 |
| FROM_UNIXTIME.DATE_ONLY | native | 114.710 | 116.306 | 114.817 | -1.357 / 2.568 | +0.084 / 2.568 |
| FROM_UNIXTIME.DATE_ONLY | spark-off | 250.897 | 252.411 | 250.897 | -2.043 / 6.445 | +0.132 / 6.445 |
| FROM_UNIXTIME.DATE_ONLY | spark-on | 252.537 | 253.584 | 249.295 | -3.816 / 8.030 | -0.830 / 8.030 |

The historical DATE_FORMAT reference mismatch was present in all three builds. Its native and both Spark configurations were excluded before timing. All other full results and types agreed, including the two added explicit format statements. The two committed tests passed on the candidate, covering NULL allocation and year-boundary formatting. [Staging typed outcomes](closing-168-macos-timestamp-suffix-proof-staging.json.gz), [candidate typed outcomes](closing-168-macos-timestamp-suffix-proof-candidate.json.gz), [called append routines and differential tests](closing-168-macos-timestamp-suffix-append.json.gz).

The nine blocks completed on mains. An independent audit reproduced all 54 paired decisions from 10,206 samples in 1,134 processes. [Raw process samples](closing-168-macos-timestamp-suffix-samples.jsonl.gz), [complete comparisons](closing-168-macos-timestamp-suffix-cells.csv), [nine-block arms](closing-168-macos-timestamp-suffix-comparisons.json.gz), [archive checksum and power checks](closing-168-macos-timestamp-suffix-audit.json).

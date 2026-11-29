# NULLIF macOS round (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Shipped product `482672e6`.

## Apple Silicon, native macOS

The [all-cell table](nullif-620-macos-round.csv) gives the #1560
baseline and the same-session native, Spark, paired gap and A/A
floor for the shipped state. It covers 72 dedicated input shapes
with both ANSI modes, plus the BIGINT function sweep case. Use
each session's own floor. The #1560 baseline had 86 dedicated slow
comparisons. On the retained build in the later DOUBLE session,
100 are slower, 30 are faster and 14 are not resolvable on Apple
Silicon.

One candidate merged. For the general BIGINT case, Spark medians
moved from 4.864/4.859 to 0.521/0.531 ns per input row, ANSI off/on,
against 0.587 ns for native in the candidate. The paired Spark
minus native gaps moved from +4.271/+4.281 to -0.064/-0.059 ns,
with a 0.018 ns floor. The later session recorded -0.057/-0.058 ns
against a wider 0.061 ns native floor. The change removes filtering
and scatter for the exact widened INT column while preserving the
earlier selected path for other operands. See the
[BIGINT report](nullif-620-macos-bigint.md).

| Retained DOUBLE input shape | ANSI | Native | Spark | Paired gap | A/A floor |
| --- | --- | ---: | ---: | ---: | ---: |
| Computed left, no NULL, 1024 | Off | 0.558042 | 0.792250 | +0.245791 | 0.068396 |
| Computed right, sparse NULL, 1024 | On | 0.574333 | 0.811375 | +0.233791 | 0.060042 |
| Columns, sparse NULL, 8192 | Off | 0.110583 | 0.231250 | +0.120958 | 0.004730 |
| Columns, sparse NULL, 8192 | On | 0.110583 | 0.231584 | +0.120167 | 0.004730 |
| Computed right, sparse NULL, 8192 | Off | 0.196000 | 0.300375 | +0.104041 | 0.019854 |
| Computed right, sparse NULL, 8192 | On | 0.196000 | 0.299792 | +0.104417 | 0.019854 |

The table uses execution ms per 262,144 rows. DOUBLE retains its
earlier comparison preparation. [The phase attribution](nullif-620-macos-attribution.md)
measures operand normalization as the main cost inside the two-array
dispatch and shows the existing computed-right selection shortcut.
The total statement gap also includes work outside the measured
dispatch. The small-batch nonzero scalar shapes already delegate
equality to the native kernel after Spark comparison setup.

The [DOUBLE trial](nullif-620-macos-float64.md) gained 0.016667 and
0.015750 ms on the two-column 8,192-row target. It slowed 13
affected Spark cells beyond their floors, including computed-right
and single-batch cases. Its proof matched the one slower native
control's executed code and state. The candidate remains on
`perf/620-macos-float64-nullif-preparation`. The already merged
pre-rebase change on `perf/620-nullif-selection` had no candidate
left to replay.

The #620 item remains open for Linux x86 confirmation. The
[attribution](nullif-620-macos-phase-samples.jsonl.gz),
[BIGINT](nullif-620-macos-bigint-samples.jsonl.gz) and
[DOUBLE](nullif-620-macos-float64-samples.jsonl.gz) archives total
111,294 observations.

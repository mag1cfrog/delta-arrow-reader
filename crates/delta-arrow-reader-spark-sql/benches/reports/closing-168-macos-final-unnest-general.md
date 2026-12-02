# General UNNEST on the final dependency graph

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Hold the [general UNNEST branch](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/168-closing-unnest-general) at `9ff95cf122a76eab588c85620c3c9422bbcc0fb3`. Restoring the general path improved three closing cells. It slowed all six directly affected Spark generator cells beyond their floors. The [preregistered merge rule](../macos_closing/final-unnest-general.md) keeps the aligned implementation in staging.

All 70 configurations matched the baseline's full rows and executed types on both releases. The original aligned-versus-general differential test passed with the timing build's runtime dependencies. The linked projection implementation went from 299 to 297 instructions and the physical filter constructor from 422 to 421. Both restored sequences match the baseline in the normalized comparison. [Linked routines, state layouts and differential test](closing-168-macos-final-unnest-general-layout.json.gz).

**Apple Silicon, native macOS.** Times are ns per input row. Each change is the median of nine paired differences. Each floor comes from the later build's two A/A arms for that cell.

| Cell | Staging | General | General minus staging | Floor |
| --- | ---: | ---: | ---: | ---: |
| LEVENSHTEIN native | 42.097 | 38.537 | -4.259 | 1.020 |
| LEVENSHTEIN ANSI on | 42.632 | 38.598 | -3.726 | 1.647 |
| TRY_MAKE_INTERVAL ANSI off | 11.207 | 10.315 | -1.113 | 0.993 |
| INLINE ANSI off | 2.587 | 10.332 | +7.784 | 0.935 |
| INLINE ANSI on | 2.489 | 10.310 | +7.859 | 0.673 |
| INLINE_OUTER ANSI off | 0.876 | 11.796 | +10.947 | 1.121 |
| INLINE_OUTER ANSI on | 0.847 | 11.715 | +10.818 | 0.644 |
| Single BIGINT UNNEST ANSI off | 16.345 | 24.312 | +7.968 | 0.845 |
| Single BIGINT UNNEST ANSI on | 16.324 | 23.777 | +7.413 | 1.683 |

General versus baseline was within the floor for all three improved cells. The paired changes were -0.520 for native LEVENSHTEIN, +0.177 for ANSI on and -0.687 for TRY_MAKE_INTERVAL ANSI off. The six generator regressions leave these improvements unavailable on staging. The [#1675 layout comparison](closing-168-macos-1675-layout.md) and the [date history](closing-168-macos-datetime-history.md) describe the separate effect at that historical boundary. [Original closing changes, floors and all three replay pairs](closing-168-macos-final-unnest-general-closing-flags.csv).

The nine blocks completed on mains without a power transition. The audit reproduced all 234 decisions from 4,410 processes and 29,484 samples. Against staging the general branch was faster in three comparisons, within the floor in 69 and slower in six. [Complete cell table](closing-168-macos-final-unnest-general-cells.csv), [compressed raw samples](closing-168-macos-final-unnest-general-samples.jsonl.gz), [block comparisons](closing-168-macos-final-unnest-general-comparisons.json.gz), [audit](closing-168-macos-final-unnest-general-audit.json), [staging row proof](closing-168-macos-final-unnest-general-proof-staging.json.gz), [general row proof](closing-168-macos-final-unnest-general-proof-general.json.gz).

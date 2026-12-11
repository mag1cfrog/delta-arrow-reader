# Packed DOUBLE NULLIF reference

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Both releases use product `c995063819e64ace7774f4277f3c08390e9a893b`. The packed reference is faster than native beyond floor in 51 rows and within floor in 39. This Mac session found no positive reference-minus-native cost above floor. Spark is slower than the equivalent packed reference in 81 rows and within floor in nine. The largest Spark-to-reference difference is 498,457.5 ns over a 134,041.75 ns floor. In that row, computed-right with 1,024-row batches and ANSI on, Spark took 833,292 ns, native took 567,479 ns and the packed reference took 323,437.5 ns.

## Apple Silicon, native macOS

All times are ns per 262,144-row statement. This table groups the packed-reference session only. The per-row file gives the three times, both comparisons, their floors and the separately paired median residual. It retains the first session in separate columns with its own floors.

| Shape | Rows | Spark slower than native | Positive semantic cost | No positive cost resolved | Reference slower than Spark | Spark slower than reference |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| column_zero | 18 | 4 | 0 | 18 | 0 | 9 |
| column_nonzero | 11 | 6 | 0 | 11 | 0 | 11 |
| columns | 18 | 18 | 0 | 18 | 0 | 18 |
| scalar_column | 8 | 0 | 0 | 8 | 0 | 8 |
| computed_left | 18 | 18 | 0 | 18 | 0 | 18 |
| computed_right | 17 | 17 | 0 | 17 | 0 | 17 |

The 63 ordinary differences beyond floor sum to 9,033,874.5 ns across the listed statements. For those rows, the established positive reference costs sum to 0 ns and the above-floor Spark-to-reference costs sum to 13,942,254 ns. Several reference times are below native, so the Spark-to-reference sum can exceed the ordinary gap. Each sum uses separately paired medians. The ordinary binary matches #1879 by SHA-256. This replay's broader floors leave 27 rows unresolved against native, compared with five in the attribution session.

The reference kept the existing physical operands, Arrow projection and output field. It compares eight DOUBLE values per block, folds the comparison into one validity byte, applies the input NULL masks as bitmaps and preserves the surviving left bits. The same equality rule applies to tails, signed zero and pairs of NaNs.

The full reference passed 138 executed comparisons, covering native and both Spark modes on 46 generated statements. It also passed 70 comparisons on the committed DOUBLE edge corpus. The replay checked all 138 ordinary IPC hashes from the first session. All 4,140 processes completed and retained 528,120 observations across the nine blocks. Both host checks passed and no power event was recorded.

The first attempt stopped in block 6 when the Mac slept, closed its lid and switched to battery. The 302,787 interrupted observations are preserved separately. Attempt 02 started from block 1 using the same releases and proof. [Recovery record](../third_round_168/nullif_trials/replay-neon-recovery-01.md), [interrupted receipt](third-round-620-packed-reference-attempt-01-receipt.json) and [interrupted samples](third-round-620-packed-reference-attempt-01-samples.jsonl.gz).

[Replay protocol](../third_round_168/nullif_trials/replay-neon.md), [paired verdicts](third-round-620-packed-reference-verdicts.csv), [elapsed table](third-round-620-packed-reference-elapsed.csv), [typed proof](third-round-620-packed-reference-proof.json.gz), [session receipt](third-round-620-packed-reference-receipt.json), [raw samples](third-round-620-packed-reference-samples.jsonl.gz) and [first session](third-round-620-accounting.md).

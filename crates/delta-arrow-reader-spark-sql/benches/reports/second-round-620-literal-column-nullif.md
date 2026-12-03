# Nonzero DOUBLE literal and column trial (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Held.** For the scalar-left statement with the all-null fixture and 1,024-row batches, the paired changes were -15,208 / -1,874 ns in ANSI off / on, against floors of 78,291.5 / 43,291.5 ns. For the no-null fixture they were -2,292 / -15,041 ns, against 75,437.5 / 52,396 ns. All four target changes were within their floors. Keep `perf/620-literal-column-nullif` at `fb7416b7f8187ed21757b97ef16b8640c6c3357e`. The staging product for these six rows stays at `9d101a55`.

## Apple Silicon, native macOS

Both release binaries ran in the same nine blocks. Times below are ns per statement. Each paired change is the median of nine within-block differences. The A/A arms determine the floor. The native gap uses the corresponding release's native arm, paired within blocks.

| Target statement | ANSI | Staging | Candidate | Paired change | Floor | Decision | Candidate minus native | Native floor |
| --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| nullif-scalar_column-all-1024 | off | 565,042 | 554,417 | -15,208 | 78,291.5 | within floor | 46,625 | 56,542 |
| nullif-scalar_column-all-1024 | on | 580,375 | 568,709 | -1,874 | 43,291.5 | within floor | 51,791 | 56,542 |
| nullif-scalar_column-none-1024 | off | 542,291 | 555,208 | -2,292 | 75,437.5 | within floor | 56,458 | 80,145.5 |
| nullif-scalar_column-none-1024 | on | 527,916 | 518,917 | -15,041 | 52,396 | within floor | 40,625 | 80,145.5 |

The source review checked both operands and their evaluation order. The admitted left operand is a nonzero, non-NaN DOUBLE literal and the right operand is a DOUBLE column. The original Spark kernel already delegates these values to native NULLIF. All other shapes keep the existing simplification and execution paths. The differential exercises both ANSI settings and checks the executed values and types of shared inputs, slices and empty batches.

### Four control comparisons

**Apple Silicon, native macOS**, ns per 262,144-row statement. The four physical plans matched between releases.

| Control | Configuration | Staging | Candidate | Paired change | Floor | Rule 5 |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| Column versus one, half NULL, batch 1024 | Native | 325,125 | 345,333 | +22,625 | 16,625 | Build-layout shift |
| Computed left, half NULL, batch 1024 | Native | 734,083 | 767,000 | +68,958 | 65,749.5 | Build-layout shift |
| Computed right, all NULL, batch 1024 | Native | 749,125 | 802,834 | +66,916 | 60,833 | Build-layout shift |
| Column versus zero, half NULL, batch 1024 | Spark ANSI on | 527,292 | 567,000 | +38,916 | 33,833 | Slower |

Across the three native plans, 33 linked routines and 19,681 normalized instructions agree. These cover projection, scan, stream collection, native scalar dispatch and NULLIF, Arrow comparison and validity, and DOUBLE addition for the computed controls. Native state sizes, alignments and method slots agree. Of 13 ProjectionExec vtable records, 12 matched by relocated contents and the remaining record has a differently named slot at offset 72 whose two-instruction body is identical. The [routine and state comparison](second-round-620-literal-column-nullif-nullif_620-layout.json.gz), [addition and equality routines](second-round-620-literal-column-nullif-nullif_620-extra-layout.json.gz) and [remaining vtable slots](second-round-620-literal-column-nullif-vtable-detail.json.gz) record the comparisons.

The Spark control uses a column on the left and zero on the right, so it goes through the previous Spark NULLIF kernel. That kernel has 1,672 instructions in staging and 1,677 in the candidate. The [opcode comparison](second-round-620-literal-column-nullif-spark-opcodes.json.gz) finds an additional address calculation and three moves. The SparkNullIf size and alignment remain 96 and 8 bytes, but one vtable slot also lacks a matching body. The control's timing gate stands. All 215 other configurations were within their floors, including the four targets.

The [comparison table](second-round-620-literal-column-nullif-comparisons.csv) records every configuration, including both native gaps. The general BIGINT function uses ns per input row over a projection. The dedicated harness uses ns per 262,144-row statement.

The [protocol](../second_round_168/620-literal-column-nullif.md) binds staging `20eb360ce3b86491da467d6f07cb3f22d6644739` and candidate `fb7416b7f8187ed21757b97ef16b8640c6c3357e`. The [proof](second-round-620-literal-column-nullif-proof.json.gz) includes the new differential in both ANSI modes, the existing 72-shape preflight, the general function plans and 432 full comparisons to the closing reference. All agreed on rows, executed schemas and types, and batch and partition counts. The [raw samples](second-round-620-literal-column-nullif-samples.jsonl.gz) contain 7,884 processes and 70,956 retained timings. The [session receipt](second-round-620-literal-column-nullif-session.json.gz) records mains power and an open lid throughout.

## Six group B outcomes

**Apple Silicon, native macOS**. Times are ns per 262,144-row statement. The first observations come from the ordinary release of [the attribution](https://github.com/mag1cfrog/delta-arrow-reader/pull/1717). The last observations use the product selected by this trial and its native arm in the same session. Each floor belongs to that session's native control.

| Statement | ANSI | First Spark | First native | First gap | First floor | Last Spark | Last native | Last gap | Last floor |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| nullif-computed_right-none-1024 | on | 906,458.5 | 631,312 | 285,875 | 55,646 | 923,625 | 653,166 | 256,500 | 83,354 |
| nullif-scalar_column-all-1024 | off | 537,291.5 | 471,958.5 | 93,396 | 74,937.5 | 565,042 | 507,250 | 78,459 | 56,542 |
| nullif-scalar_column-none-1024 | off | 507,124.5 | 431,708 | 77,167 | 59,333 | 542,291 | 477,792 | 59,459 | 80,145.5 |
| nullif-column_nonzero-none-8192 | on | 116,021 | 98,458.5 | 17,562.5 | 20,979 | 111,667 | 98,375 | 15,999 | 16,937.5 |
| nullif-column_nonzero-none-8192 | off | 109,687.5 | 98,458.5 | 11,937.5 | 20,979 | 122,792 | 98,375 | 22,417 | 16,937.5 |
| nullif-column_nonzero-half-8192 | off | 115,770.5 | 106,666 | 7,624.5 | 28,833 | 123,583 | 106,875 | 15,834 | 25,917 |

The computed-right case had [one buffer-reuse trial](https://github.com/mag1cfrog/delta-arrow-reader/pull/1718). The two scalar-left rows had the literal-and-column trial above. The three column-left rows were within their native floors in the attribution. None of the five statements used filter or scatter in that profile. The first-round DOUBLE trials and their held branches retain their original decisions. The 84 group A rows on #620 follow group B. The second round's closing run will decide the final counts.

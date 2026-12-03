# SEQUENCE and FLATTEN on the current staging product

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Both SEQUENCE and FLATTEN remain slower than their native references in both ANSI modes. All twelve comparisons of the two releases matched the full million-row references, including NULLs and list element types. The [proof](second-round-1410-group-b-proof.json.gz) includes the executed plans.

## Apple Silicon, native macOS

Ordinary release, ns per input row above projection. The difference is paired within each block. The floor comes from the two native A/A arms.

| Function | ANSI | Spark | Native | Paired gap | Floor |
| --- | --- | ---: | ---: | ---: | ---: |
| SEQUENCE | off | 21.094 | 10.458 | 10.693 | 0.446 |
| SEQUENCE | on | 20.983 | 10.458 | 10.530 | 0.446 |
| FLATTEN | off | 1.592 | 0.910 | 0.665 | 0.049 |
| FLATTEN | on | 1.655 | 0.910 | 0.720 | 0.049 |

## Where the time goes

Each query ran in 123 batches. The following medians come from the observed release, in ns per input row with ANSI off / on. Nested spans overlap. The [phase table](second-round-1410-group-b-phases.csv) gives each floor, call count and visited-row count.

- SEQUENCE scattered its compact list back to input row positions in 10.489 / 10.418. The index construction took 0.782 / 0.750. Converting the indices and taking the list through Arrow took 9.696 / 9.631, with floors of 0.190 / 0.234. The active rows are in original order. Their list values are already contiguous. Try restoring just the outer offsets and validity for a compact, non-null List(Int32) result with ordered active rows. Keep the original scatter for unsupported inputs. The native range builds its result at input positions and has no scatter call.

- The lazy endpoints took 4.790 / 5.095. Retaining positions on the nullable endpoint took 2.393 / 2.399. On the following, already-valid endpoint the same routine took 0.938 / 0.932, with floors of 0.026 / 0.028. It builds two vectors and visits the active rows, then discards the vectors because the row count did not change. Try omitting this work when the selected INT endpoint has no NULLs. Keep evaluating later endpoints only on the surviving rows. The first round already removed selection when the whole input survived. This case occurs after rows have been removed.

- Default INT sequence generation took 5.979 / 5.978. It checks lengths and emits each output value. The native Int64 range kernel took 8.207 ns per row under a surrounding cast. The generator needs its checked sizes, inclusive bounds and ordered values. These spans identify no further repeated generator work.

- FLATTEN used the same native offset map on both paths. The map took 0.803 in native and 0.791 / 0.780 in Spark. The Spark validity guard took 0.601 / 0.597, with floors of 0.033 / 0.029. When NULL parents hide NULL inner lists, the guard constructs a temporary Arrow null-buffer slice for each valid parent run and immediately reads its null count. Try checking the same bit ranges in the borrowed buffer. Preserve both list offset widths, the bitmap offset of a sliced child, and the fallback for a visible NULL inner list.

- The physical higher-order evaluator prepared FLATTEN argument fields in 0.110 / 0.109 and prepared the actual argument values and fallback lambda in 0.037 / 0.038. It resolves fields against the current batch schema. This profile does not establish that a stored field remains valid for all replacement children and schemas. The localized bitmap check has a separately resolved cost and keeps the fallback expression intact.

The [protocol](../second_round_168/1410-array-group-b.md) preceded the run. The Mac stayed on mains power with the lid open from 2026-12-03T04:12:55.486676+00:00 to 2026-12-03T04:17:26.844716+00:00. All 216 processes and 1,944 samples completed. [Raw samples](second-round-1410-group-b-samples.jsonl.gz), [power and release receipts](second-round-1410-group-b-session.json.gz), [elapsed costs](second-round-1410-group-b-elapsed.csv), [paired gaps](second-round-1410-group-b-gaps.csv).

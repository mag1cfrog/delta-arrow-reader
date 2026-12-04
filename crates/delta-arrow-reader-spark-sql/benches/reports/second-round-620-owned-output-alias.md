# Owned one-column NULLIF output trial (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Held.** 0 of 43 target statements improved beyond their floor in at least one ANSI mode. Across both modes, 0 target cells were faster, 86 were within their floor and 0 were slower. Targets without a gain in either ANSI mode were `nullif-column_nonzero-half-1024`, `nullif-column_nonzero-none-1024`, `nullif-column_nonzero-sparse-1024`, `nullif-column_zero-half-1024`, `nullif-column_zero-half-262144`, `nullif-column_zero-half-8192`, `nullif-column_zero-none-1024`, `nullif-column_zero-none-262144`, `nullif-column_zero-none-8192`, `nullif-column_zero-sparse-1024`, `nullif-column_zero-sparse-262144`, `nullif-column_zero-sparse-8192`, `nullif-columns-half-1024`, `nullif-columns-half-262144`, `nullif-columns-half-8192`, `nullif-columns-none-1024`, `nullif-columns-none-262144`, `nullif-columns-none-8192`, `nullif-columns-sparse-1024`, `nullif-columns-sparse-262144`, `nullif-columns-sparse-8192`, `nullif-computed_left-half-1024`, `nullif-computed_left-half-262144`, `nullif-computed_left-half-8192`, `nullif-computed_left-none-1024`, `nullif-computed_left-none-262144`, `nullif-computed_left-none-8192`, `nullif-computed_left-sparse-1024`, `nullif-computed_left-sparse-262144`, `nullif-computed_left-sparse-8192`, `nullif-computed_right-half-1024`, `nullif-computed_right-half-262144`, `nullif-computed_right-half-8192`, `nullif-computed_right-none-1024`, `nullif-computed_right-none-262144`, `nullif-computed_right-none-8192`, `nullif-computed_right-sparse-1024`, `nullif-computed_right-sparse-262144`, `nullif-computed_right-sparse-8192`, `nullif-scalar_column-all-1024`, `nullif-scalar_column-half-1024`, `nullif-scalar_column-none-1024`, `nullif-scalar_column-sparse-1024`. The largest target reduction was 834,041 to 821,083 ns per statement for `nullif-computed_left-sparse-1024` in spark-on, paired change -20,208 ns and floor 69,979 ns. Keep `perf/620-owned-output-alias` at `130622ec39b36c9e2afdab942712aa92a66fc6e4`.

## Apple Silicon, native macOS

Both release binaries ran in the same nine blocks. Times below are ns per statement. Each paired change is the median of nine within-block differences. The A/A arms determine the floor. The native gap uses the corresponding release's native arm, paired within blocks.

| Target statement | ANSI | Staging | Candidate | Paired change | Floor | Decision | Candidate minus native | Native floor |
| --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| nullif-column_nonzero-half-1024 | off | 377,209 | 370,333 | -5,583 | 35,187.5 | within floor | 85,208 | 25,416.5 |
| nullif-column_nonzero-half-1024 | on | 375,209 | 371,709 | -3,500 | 23,729 | within floor | 82,292 | 25,416.5 |
| nullif-column_nonzero-none-1024 | off | 351,708 | 347,542 | -1,250 | 30,854.5 | within floor | 75,792 | 25,187.5 |
| nullif-column_nonzero-none-1024 | on | 352,958 | 351,791 | -5,375 | 36,167 | within floor | 76,542 | 25,187.5 |
| nullif-column_nonzero-sparse-1024 | off | 373,000 | 367,708 | -7,083 | 38,771 | within floor | 83,584 | 32,916.5 |
| nullif-column_nonzero-sparse-1024 | on | 383,500 | 365,334 | -13,251 | 32,208 | within floor | 79,375 | 32,916.5 |
| nullif-column_zero-half-1024 | off | 464,666 | 465,708 | 1,542 | 86,750 | within floor | 176,625 | 32,208.5 |
| nullif-column_zero-half-1024 | on | 468,583 | 471,042 | 1,625 | 41,271 | within floor | 182,583 | 32,208.5 |
| nullif-column_zero-half-262144 | off | 92,292 | 93,042 | 166 | 16,875 | within floor | 47,667 | 6,666.5 |
| nullif-column_zero-half-262144 | on | 93,459 | 105,416 | 208 | 17,208 | within floor | 58,083 | 6,666.5 |
| nullif-column_zero-half-8192 | off | 156,333 | 160,542 | 3,208 | 15,062.5 | within floor | 81,000 | 4,979.5 |
| nullif-column_zero-half-8192 | on | 156,917 | 156,917 | 41 | 21,333.5 | within floor | 77,708 | 4,979.5 |
| nullif-column_zero-none-1024 | off | 448,500 | 445,875 | -11,376 | 42,854 | within floor | 170,916 | 30,479.5 |
| nullif-column_zero-none-1024 | on | 445,125 | 440,459 | -7,167 | 45,895.5 | within floor | 164,666 | 30,479.5 |
| nullif-column_zero-none-262144 | off | 98,958 | 92,125 | -3,582 | 16,479 | within floor | 45,667 | 5,188 |
| nullif-column_zero-none-262144 | on | 92,042 | 92,541 | -1,916 | 21,166.5 | within floor | 48,166 | 5,188 |
| nullif-column_zero-none-8192 | off | 154,667 | 153,084 | -957 | 19,624.5 | within floor | 76,042 | 8,000 |
| nullif-column_zero-none-8192 | on | 150,209 | 153,167 | 1,083 | 16,958 | within floor | 75,541 | 8,000 |
| nullif-column_zero-sparse-1024 | off | 470,125 | 464,792 | -7,250 | 45,145.5 | within floor | 175,293 | 25,708.5 |
| nullif-column_zero-sparse-1024 | on | 484,625 | 463,541 | -11,541 | 41,958 | within floor | 175,083 | 25,708.5 |
| nullif-column_zero-sparse-262144 | off | 93,750 | 92,667 | -2,042 | 14,958.5 | within floor | 43,542 | 9,270.5 |
| nullif-column_zero-sparse-262144 | on | 96,042 | 92,709 | -1,584 | 25,771 | within floor | 43,416 | 9,270.5 |
| nullif-column_zero-sparse-8192 | off | 153,917 | 154,917 | 1,042 | 14,417 | within floor | 73,584 | 6,791.5 |
| nullif-column_zero-sparse-8192 | on | 155,583 | 154,916 | -83 | 12,604 | within floor | 76,541 | 6,791.5 |
| nullif-columns-half-1024 | off | 533,500 | 528,875 | -3,750 | 38,396 | within floor | 221,667 | 38,479.5 |
| nullif-columns-half-1024 | on | 538,000 | 549,625 | -8,542 | 46,541.5 | within floor | 223,042 | 38,479.5 |
| nullif-columns-half-262144 | off | 172,875 | 168,417 | -8,542 | 25,854 | within floor | 88,750 | 8,437 |
| nullif-columns-half-262144 | on | 169,417 | 166,542 | 1,541 | 49,646 | within floor | 91,001 | 8,437 |
| nullif-columns-half-8192 | off | 232,500 | 231,916 | -209 | 18,583 | within floor | 118,666 | 18,083.5 |
| nullif-columns-half-8192 | on | 234,708 | 234,041 | -459 | 33,396 | within floor | 121,458 | 18,083.5 |
| nullif-columns-none-1024 | off | 493,917 | 489,958 | -1,624 | 28,458.5 | within floor | 202,875 | 15,500 |
| nullif-columns-none-1024 | on | 482,125 | 487,458 | 1,625 | 50,271 | within floor | 202,501 | 15,500 |
| nullif-columns-none-262144 | off | 164,250 | 161,458 | 3,374 | 45,874.5 | within floor | 87,250 | 5,291.5 |
| nullif-columns-none-262144 | on | 161,333 | 166,334 | -334 | 36,562 | within floor | 91,000 | 5,291.5 |
| nullif-columns-none-8192 | off | 230,583 | 228,917 | 3,750 | 19,729.5 | within floor | 124,084 | 13,979.5 |
| nullif-columns-none-8192 | on | 235,542 | 226,792 | -4,167 | 30,146 | within floor | 122,084 | 13,979.5 |
| nullif-columns-sparse-1024 | off | 535,334 | 531,292 | -8,833 | 34,521 | within floor | 217,583 | 19,667 |
| nullif-columns-sparse-1024 | on | 528,708 | 527,333 | -7,249 | 46,041.5 | within floor | 215,626 | 19,667 |
| nullif-columns-sparse-262144 | off | 180,750 | 167,375 | -7,959 | 37,521 | within floor | 90,333 | 13,375 |
| nullif-columns-sparse-262144 | on | 168,167 | 166,708 | -2,667 | 34,166.5 | within floor | 92,124 | 13,375 |
| nullif-columns-sparse-8192 | off | 233,791 | 236,042 | 3,418 | 26,416.5 | within floor | 119,500 | 20,166 |
| nullif-columns-sparse-8192 | on | 238,500 | 236,208 | 2,542 | 25,541.5 | within floor | 121,667 | 20,166 |
| nullif-computed_left-half-1024 | off | 836,500 | 824,416 | -14,209 | 51,479 | within floor | 218,666 | 61,208.5 |
| nullif-computed_left-half-1024 | on | 847,083 | 832,583 | -3,376 | 88,375 | within floor | 233,624 | 61,208.5 |
| nullif-computed_left-half-262144 | off | 221,625 | 226,958 | 625 | 42,417 | within floor | 110,541 | 21,354.5 |
| nullif-computed_left-half-262144 | on | 234,291 | 219,042 | -6,751 | 41,542 | within floor | 102,625 | 21,354.5 |
| nullif-computed_left-half-8192 | off | 321,417 | 331,833 | 1,083 | 38,458.5 | within floor | 128,000 | 19,187.5 |
| nullif-computed_left-half-8192 | on | 316,208 | 315,833 | -3,375 | 27,688 | within floor | 115,292 | 19,187.5 |
| nullif-computed_left-none-1024 | off | 805,875 | 786,125 | -16,916 | 58,458.5 | within floor | 216,459 | 32,916.5 |
| nullif-computed_left-none-1024 | on | 794,625 | 782,584 | -4,750 | 60,229 | within floor | 213,375 | 32,916.5 |
| nullif-computed_left-none-262144 | off | 223,209 | 216,625 | -8,834 | 46,895.5 | within floor | 97,958 | 22,687.5 |
| nullif-computed_left-none-262144 | on | 240,208 | 217,334 | -667 | 50,583.5 | within floor | 103,959 | 22,687.5 |
| nullif-computed_left-none-8192 | off | 308,125 | 309,834 | 5,250 | 43,770.5 | within floor | 112,749 | 32,771 |
| nullif-computed_left-none-8192 | on | 309,708 | 306,250 | 3,458 | 43,062.5 | within floor | 112,375 | 32,771 |
| nullif-computed_left-sparse-1024 | off | 836,041 | 835,667 | -3,334 | 55,771 | within floor | 238,584 | 71,541.5 |
| nullif-computed_left-sparse-1024 | on | 834,041 | 821,083 | -20,208 | 69,979 | within floor | 227,583 | 71,541.5 |
| nullif-computed_left-sparse-262144 | off | 223,750 | 223,333 | 2,333 | 48,708.5 | within floor | 101,250 | 28,062.5 |
| nullif-computed_left-sparse-262144 | on | 219,833 | 229,292 | -3,583 | 55,166.5 | within floor | 101,875 | 28,062.5 |
| nullif-computed_left-sparse-8192 | off | 317,500 | 321,375 | 2,666 | 39,791.5 | within floor | 128,083 | 45,521 |
| nullif-computed_left-sparse-8192 | on | 313,125 | 316,208 | 4,791 | 30,771 | within floor | 124,750 | 45,521 |
| nullif-computed_right-half-1024 | off | 816,292 | 812,833 | -4,959 | 46,687 | within floor | 230,291 | 43,521 |
| nullif-computed_right-half-1024 | on | 822,041 | 844,667 | 1,001 | 45,041.5 | within floor | 246,208 | 43,521 |
| nullif-computed_right-half-262144 | off | 218,667 | 218,416 | -584 | 34,333.5 | within floor | 100,791 | 16,062.5 |
| nullif-computed_right-half-262144 | on | 219,000 | 221,375 | -6,041 | 52,166.5 | within floor | 106,791 | 16,062.5 |
| nullif-computed_right-half-8192 | off | 304,417 | 304,083 | -666 | 37,437 | within floor | 99,917 | 23,500.5 |
| nullif-computed_right-half-8192 | on | 305,417 | 302,500 | -3,291 | 37,229.5 | within floor | 100,876 | 23,500.5 |
| nullif-computed_right-none-1024 | off | 776,708 | 779,334 | 41 | 77,396 | within floor | 227,125 | 56,583 |
| nullif-computed_right-none-1024 | on | 782,250 | 776,708 | -3,166 | 82,146 | within floor | 230,375 | 56,583 |
| nullif-computed_right-none-262144 | off | 206,542 | 215,125 | 3,833 | 46,333 | within floor | 91,250 | 17,312 |
| nullif-computed_right-none-262144 | on | 215,458 | 225,375 | 2,250 | 66,750 | within floor | 99,792 | 17,312 |
| nullif-computed_right-none-8192 | off | 295,916 | 296,500 | -542 | 30,291.5 | within floor | 101,376 | 19,083.5 |
| nullif-computed_right-none-8192 | on | 295,625 | 297,875 | 958 | 23,479 | within floor | 105,208 | 19,083.5 |
| nullif-computed_right-sparse-1024 | off | 822,125 | 813,417 | -17,292 | 71,063 | within floor | 236,083 | 58,937.5 |
| nullif-computed_right-sparse-1024 | on | 823,875 | 810,959 | -4,208 | 86,812.5 | within floor | 242,251 | 58,937.5 |
| nullif-computed_right-sparse-262144 | off | 228,000 | 230,375 | -4,042 | 66,708 | within floor | 107,709 | 36,458.5 |
| nullif-computed_right-sparse-262144 | on | 229,083 | 232,917 | -418 | 59,312.5 | within floor | 107,292 | 36,458.5 |
| nullif-computed_right-sparse-8192 | off | 306,000 | 302,709 | -2,667 | 34,041.5 | within floor | 100,792 | 24,375 |
| nullif-computed_right-sparse-8192 | on | 306,375 | 303,750 | -1,333 | 37,229.5 | within floor | 105,875 | 24,375 |
| nullif-scalar_column-all-1024 | off | 429,791 | 426,750 | -501 | 42,417 | within floor | 82,250 | 26,146 |
| nullif-scalar_column-all-1024 | on | 431,000 | 424,833 | -3,874 | 26,895.5 | within floor | 77,376 | 26,146 |
| nullif-scalar_column-half-1024 | off | 445,584 | 426,750 | -13,709 | 53,646 | within floor | 81,833 | 21,000 |
| nullif-scalar_column-half-1024 | on | 427,166 | 416,458 | -7,917 | 27,937 | within floor | 77,041 | 21,000 |
| nullif-scalar_column-none-1024 | off | 422,709 | 406,750 | -3,000 | 41,750.5 | within floor | 73,417 | 35,521 |
| nullif-scalar_column-none-1024 | on | 413,833 | 408,125 | -3,292 | 39,249.5 | within floor | 72,792 | 35,521 |
| nullif-scalar_column-sparse-1024 | off | 437,916 | 423,666 | -9,959 | 51,000 | within floor | 71,208 | 24,708.5 |
| nullif-scalar_column-sparse-1024 | on | 429,375 | 425,875 | -1,874 | 41,417 | within floor | 70,042 | 24,708.5 |

The reviewed path requires one public output name, one DOUBLE result field and an actual ProjectionExec root containing the built-in Sail SparkNullIf. The outer rename passes its owned column vector to the checked Arrow RecordBatch constructor. The new stream keeps the operator and expression timers. The existing prefix stream handles row-local errors. Supplying a different projector or replacing a child uses the ordinary projection. The differential checks both ANSI modes, compares both outer nodes and their metrics, and checks that the column-vector allocation survives the rename for full, sliced and empty input.

### Controls

All 219 configurations completed. 0 control configurations exceeded their timing floors. The paired decision retained 0 slower controls.

The [comparison table](second-round-620-owned-output-alias-comparisons.csv) records every configuration, including both native gaps. The general BIGINT function uses ns per input row over a projection. The dedicated harness uses ns per 262,144-row statement.

The [protocol](../second_round_168/620-owned-output-alias.md) binds staging `ee1a63bacb4b10ee53c5fdd546e475423b6d6897` and candidate `130622ec39b36c9e2afdab942712aa92a66fc6e4`. The [proof](second-round-620-owned-output-alias-proof.json.gz) includes the new differential in both ANSI modes, the existing 72-shape preflight, the general function plans and 432 full comparisons to the closing reference. All agreed on rows, executed schemas and types, and batch and partition counts. The [raw samples](second-round-620-owned-output-alias-samples.jsonl.gz) contain 7,884 processes and 70,956 retained timings. The [session receipt](second-round-620-owned-output-alias-session.json.gz) records mains power and an open lid throughout.

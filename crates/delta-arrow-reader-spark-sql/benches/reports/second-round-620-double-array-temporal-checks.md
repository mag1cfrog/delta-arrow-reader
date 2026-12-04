# Temporal lookups for two DOUBLE arrays trial (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Held.** 0 of 27 target statements improved beyond their floor in at least one ANSI mode. Across both modes, 0 target cells were faster, 54 were within their floor and 0 were slower. The largest target reduction was 921,625 to 859,667 ns per statement for `nullif-computed_right-none-1024` in spark-off, paired change -54,209 ns and floor 69,875 ns. Keep `perf/620-double-array-temporal-checks` at `efb399671357b9a85c43a63982d11f62239f754d`.

## Apple Silicon, native macOS

Both release binaries ran in the same nine blocks. Times below are ns per statement. Each paired change is the median of nine within-block differences. The A/A arms determine the floor. The native gap uses the corresponding release's native arm, paired within blocks.

| Target statement | ANSI | Staging | Candidate | Paired change | Floor | Decision | Candidate minus native | Native floor |
| --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| nullif-columns-half-1024 | off | 621,792 | 650,875 | 27,917 | 56,854 | within floor | 265,751 | 37,354 |
| nullif-columns-half-1024 | on | 633,083 | 647,917 | -10,626 | 65,062.5 | within floor | 268,917 | 37,354 |
| nullif-columns-half-262144 | off | 214,625 | 217,000 | 4,958 | 63,500 | within floor | 130,625 | 17,708.5 |
| nullif-columns-half-262144 | on | 207,417 | 210,167 | 11,333 | 58,249.5 | within floor | 122,041 | 17,708.5 |
| nullif-columns-half-8192 | off | 293,459 | 290,708 | 4,916 | 42,666.5 | within floor | 141,666 | 27,146 |
| nullif-columns-half-8192 | on | 292,333 | 283,584 | 2,251 | 36,062.5 | within floor | 128,167 | 27,146 |
| nullif-columns-none-1024 | off | 559,459 | 562,167 | 8,125 | 67,479 | within floor | 250,874 | 25,062.5 |
| nullif-columns-none-1024 | on | 580,959 | 571,958 | -30,584 | 41,437.5 | within floor | 258,959 | 25,062.5 |
| nullif-columns-none-262144 | off | 205,833 | 225,833 | 15,334 | 48,291.5 | within floor | 127,041 | 17,750.5 |
| nullif-columns-none-262144 | on | 224,834 | 227,125 | -15,083 | 73,500 | within floor | 134,834 | 17,750.5 |
| nullif-columns-none-8192 | off | 270,000 | 269,750 | 6,083 | 35,334 | within floor | 123,667 | 19,958.5 |
| nullif-columns-none-8192 | on | 285,791 | 283,083 | -18,459 | 24,187.5 | within floor | 129,209 | 19,958.5 |
| nullif-columns-sparse-1024 | off | 633,916 | 620,791 | -13,125 | 81,104 | within floor | 239,291 | 49,666.5 |
| nullif-columns-sparse-1024 | on | 633,875 | 627,125 | -6,750 | 63,854 | within floor | 247,791 | 49,666.5 |
| nullif-columns-sparse-262144 | off | 208,375 | 205,958 | -4,541 | 47,437.5 | within floor | 107,250 | 27,979 |
| nullif-columns-sparse-262144 | on | 199,791 | 214,417 | 3,667 | 42,666.5 | within floor | 105,668 | 27,979 |
| nullif-columns-sparse-8192 | off | 279,084 | 272,666 | -959 | 51,020.5 | within floor | 128,583 | 37,874.5 |
| nullif-columns-sparse-8192 | on | 282,542 | 289,000 | 6,458 | 29,187.5 | within floor | 143,833 | 37,874.5 |
| nullif-computed_left-half-1024 | off | 1,007,125 | 1,033,000 | -6,625 | 62,458 | within floor | 288,416 | 90,437 |
| nullif-computed_left-half-1024 | on | 1,045,542 | 1,004,459 | -38,250 | 97,250 | within floor | 260,209 | 90,437 |
| nullif-computed_left-half-262144 | off | 296,000 | 279,000 | 5,874 | 80,354 | within floor | 124,042 | 32,041.5 |
| nullif-computed_left-half-262144 | on | 279,375 | 274,833 | -15,333 | 63,666 | within floor | 127,084 | 32,041.5 |
| nullif-computed_left-half-8192 | off | 383,417 | 391,542 | 8,125 | 65,791.5 | within floor | 149,708 | 54,271 |
| nullif-computed_left-half-8192 | on | 366,500 | 361,292 | -14,124 | 50,437.5 | within floor | 112,875 | 54,271 |
| nullif-computed_left-none-1024 | off | 961,166 | 945,000 | 11,875 | 122,250 | within floor | 255,125 | 74,729 |
| nullif-computed_left-none-1024 | on | 970,792 | 968,083 | -28,916 | 101,125 | within floor | 293,458 | 74,729 |
| nullif-computed_left-none-262144 | off | 266,625 | 297,666 | 16,166 | 74,021 | within floor | 156,166 | 40,979 |
| nullif-computed_left-none-262144 | on | 263,875 | 286,084 | 11,375 | 65,875.5 | within floor | 145,584 | 40,979 |
| nullif-computed_left-none-8192 | off | 358,750 | 351,667 | 1,667 | 31,354 | within floor | 123,583 | 52,208.5 |
| nullif-computed_left-none-8192 | on | 370,750 | 398,500 | 27,750 | 39,896 | within floor | 142,417 | 52,208.5 |
| nullif-computed_left-sparse-1024 | off | 1,015,084 | 971,375 | -18,916 | 97,999.5 | within floor | 260,250 | 107,271 |
| nullif-computed_left-sparse-1024 | on | 986,292 | 996,000 | -2,251 | 135,458 | within floor | 318,917 | 107,271 |
| nullif-computed_left-sparse-262144 | off | 309,000 | 292,583 | -9,209 | 43,041.5 | within floor | 142,666 | 29,021 |
| nullif-computed_left-sparse-262144 | on | 306,584 | 291,959 | 4,334 | 31,791.5 | within floor | 140,292 | 29,021 |
| nullif-computed_left-sparse-8192 | off | 366,958 | 397,458 | 21,042 | 43,292 | within floor | 112,667 | 34,708 |
| nullif-computed_left-sparse-8192 | on | 404,667 | 367,875 | -27,334 | 59,479 | within floor | 103,542 | 34,708 |
| nullif-computed_right-half-1024 | off | 982,667 | 991,292 | -51,875 | 77,313 | within floor | 248,458 | 119,666.5 |
| nullif-computed_right-half-1024 | on | 987,584 | 949,292 | 4,541 | 75,375 | within floor | 252,416 | 119,666.5 |
| nullif-computed_right-half-262144 | off | 318,167 | 304,417 | -13,333 | 98,208 | within floor | 140,041 | 29,667 |
| nullif-computed_right-half-262144 | on | 305,459 | 307,584 | 5,125 | 82,499.5 | within floor | 142,834 | 29,667 |
| nullif-computed_right-half-8192 | off | 376,125 | 384,750 | 1,501 | 37,645.5 | within floor | 131,625 | 34,375.5 |
| nullif-computed_right-half-8192 | on | 357,000 | 364,875 | 7,875 | 48,291.5 | within floor | 124,667 | 34,375.5 |
| nullif-computed_right-none-1024 | off | 921,625 | 859,667 | -54,209 | 69,875 | within floor | 256,541 | 56,333.5 |
| nullif-computed_right-none-1024 | on | 956,500 | 911,583 | -32,832 | 93,854 | within floor | 269,167 | 56,333.5 |
| nullif-computed_right-none-262144 | off | 280,625 | 281,000 | 1,584 | 47,916.5 | within floor | 110,416 | 33,291.5 |
| nullif-computed_right-none-262144 | on | 291,209 | 324,875 | 33,666 | 84,979.5 | within floor | 149,083 | 33,291.5 |
| nullif-computed_right-none-8192 | off | 352,875 | 350,667 | 3,667 | 37,229.5 | within floor | 117,542 | 23,875 |
| nullif-computed_right-none-8192 | on | 364,209 | 344,292 | -15,374 | 28,250 | within floor | 95,374 | 23,875 |
| nullif-computed_right-sparse-1024 | off | 996,209 | 976,375 | -9,001 | 106,583.5 | within floor | 273,834 | 114,854 |
| nullif-computed_right-sparse-1024 | on | 993,375 | 939,750 | -52,042 | 154,604.5 | within floor | 249,624 | 114,854 |
| nullif-computed_right-sparse-262144 | off | 327,792 | 300,667 | -27,542 | 122,041.5 | within floor | 125,875 | 21,750.5 |
| nullif-computed_right-sparse-262144 | on | 307,250 | 291,458 | -10,792 | 79,104.5 | within floor | 138,583 | 21,750.5 |
| nullif-computed_right-sparse-8192 | off | 365,583 | 366,750 | 1,459 | 48,146 | within floor | 118,374 | 36,499.5 |
| nullif-computed_right-sparse-8192 | on | 343,917 | 371,375 | 10,625 | 33,312.5 | within floor | 106,958 | 36,499.5 |

The source review confirmed that the old nanosecond-cast lookup returns immediately for equal types and the temporal-type lookup only admits dates, timestamps and NULL. Both return before consulting the time zone for a pair of DOUBLE arrays. The candidate still calls the common comparison-type logic and normalizes both floating operands. The differential runs the existing scalar-right path as a reference for each row and compares types, NULLs and surviving bits in each operand order, both ANSI modes, UTC and Phoenix. It covers slices and empty input.

### Controls

All 219 configurations completed. 0 control configurations exceeded their timing floors. The paired decision retained 0 slower controls.

The [comparison table](second-round-620-double-array-temporal-checks-comparisons.csv) records every configuration, including both native gaps. The general BIGINT function uses ns per input row over a projection. The dedicated harness uses ns per 262,144-row statement.

The [protocol](../second_round_168/620-double-array-temporal-checks.md) binds staging `ee1a63bacb4b10ee53c5fdd546e475423b6d6897` and candidate `efb399671357b9a85c43a63982d11f62239f754d`. The [proof](second-round-620-double-array-temporal-checks-proof.json.gz) includes the new differential in both ANSI modes, the existing 72-shape preflight, the general function plans and 432 full comparisons to the closing reference. All agreed on rows, executed schemas and types, and batch and partition counts. The [raw samples](second-round-620-double-array-temporal-checks-samples.jsonl.gz) contain 7,884 processes and 70,956 retained timings. The [session receipt](second-round-620-double-array-temporal-checks-session.json.gz) records mains power and an open lid throughout.

An earlier session ended during block 3 after the host conditions changed. Its [15,858 samples](second-round-620-double-array-temporal-checks-interrupted-01.md) stay in a separate archive. The [committed restart](../second_round_168/620-double-array-temporal-checks-recovery-01.md) used the same executables and began at block 1. All decisions above use only the complete session.

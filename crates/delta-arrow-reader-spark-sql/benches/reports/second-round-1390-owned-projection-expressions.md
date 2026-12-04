# Full ordered expression selection in projection pruning

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Hold the candidate on `perf/1390-owned-projection-expressions`. The comparison misses the merge rule.

0 of 14 target statement and phase pairs improved beyond their A/A floor in at least one ANSI mode. 0 target cells slowed beyond the floor. The stress/case_200 spark-on total_ns control remains slower by 411,999 ns against a 372,708 ns floor.

The projection optimizer owns its input expression vector, but copies each selected expression even when the selection is the entire original sequence.

The source review checked identity against the complete ordered index range, including both empty and partial selections. All other indices retain the indexed copy. The focused test executes full, sparse, reversed and repeated outputs against typed input batches.

## Apple Silicon, native macOS

Times are ns per statement. The paired change is the median of the nine within-block differences. Cells in the final two columns compare the candidate with native-configured.

| Statement | ANSI | Phase | Before | After | Change | Floor | Candidate gap to native | Native floor |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| stress/wide_400 | off | physical_ns | 9,859,375 | 9,804,292 | -77,666 | 154,562 | 6,330,584 | 91,416 |
| stress/wide_400 | off | total_ns | 11,957,792 | 11,912,875 | -80,043 | 167,895 | 6,252,917 | 181,729 |
| stress/wide_400 | on | physical_ns | 9,863,792 | 9,792,542 | -59,583 | 383,792 | 6,367,917 | 91,416 |
| stress/wide_400 | on | total_ns | 11,956,291 | 11,904,875 | -73,499 | 558,875 | 6,300,584 | 181,729 |
| paired/correlated_scalar | off | physical_ns | 1,206,875 | 1,186,542 | -25,958 | 273,958 | 465,917 | 199,500 |
| paired/correlated_scalar | off | total_ns | 1,379,042 | 1,378,626 | -27,958 | 317,292 | 535,000 | 233,917 |
| paired/correlated_scalar | on | physical_ns | 1,208,666 | 1,179,042 | -38,084 | 205,979 | 470,166 | 199,500 |
| paired/correlated_scalar | on | total_ns | 1,379,499 | 1,367,501 | -25,334 | 228,125 | 538,040 | 233,917 |
| paired/cte_chain | off | physical_ns | 924,208 | 927,375 | 3,042 | 217,562 | 478,000 | 136,834 |
| paired/cte_chain | off | total_ns | 1,150,750 | 1,181,541 | 35,708 | 266,396 | 563,500 | 192,146 |
| paired/cte_chain | on | physical_ns | 921,834 | 928,833 | 87,249 | 211,188 | 551,208 | 136,834 |
| paired/cte_chain | on | total_ns | 1,146,251 | 1,195,208 | 57,082 | 259,334 | 590,001 | 192,146 |
| stress/cte_eight | off | physical_ns | 1,274,792 | 1,254,667 | -2,167 | 295,375 | 884,876 | 85,708 |
| stress/cte_eight | on | physical_ns | 1,272,125 | 1,262,292 | -8,209 | 269,812 | 885,334 | 85,708 |
| paired/having | off | physical_ns | 635,375 | 631,167 | -3,375 | 165,896 | 289,459 | 129,416 |
| paired/having | off | total_ns | 811,791 | 806,042 | 14,167 | 212,230 | 348,834 | 171,709 |
| paired/having | on | physical_ns | 638,792 | 631,500 | -3,750 | 173,438 | 289,542 | 129,416 |
| paired/having | on | total_ns | 814,084 | 833,001 | 14,458 | 227,562 | 376,460 | 171,709 |
| paired/union_all | off | physical_ns | 413,583 | 406,167 | -10,625 | 163,875 | 255,958 | 47,083 |
| paired/union_all | off | total_ns | 574,624 | 566,834 | -4,666 | 227,041 | 356,959 | 68,270 |
| paired/union_all | on | physical_ns | 254,042 | 415,416 | 4,250 | 110,980 | 306,500 | 47,083 |
| paired/union_all | on | total_ns | 353,751 | 586,042 | 7,125 | 154,167 | 414,332 | 68,270 |
| stress/join_six | off | total_ns | 2,229,834 | 2,385,916 | 79,916 | 494,416 | 903,250 | 374,188 |
| stress/join_six | on | total_ns | 2,324,667 | 2,327,208 | -41,044 | 444,562 | 836,040 | 374,188 |
| paired/delta_projection | off | physical_ns | 416,375 | 352,958 | -21,291 | 115,084 | 234,959 | 61,791 |
| paired/delta_projection | off | total_ns | 517,542 | 441,291 | -20,333 | 143,958 | 270,917 | 91,541 |
| paired/delta_projection | on | physical_ns | 265,166 | 414,625 | 2,750 | 113,938 | 301,666 | 61,791 |
| paired/delta_projection | on | total_ns | 329,916 | 522,833 | 15,583 | 143,104 | 364,417 | 91,541 |

## Controls

Of 360 statement-phase comparisons and three derived ordinary logical medians, 4 control comparisons crossed their A/A slowdown floor.

stress/in_1000/spark-off/logical_ns changed by +79,916 ns against 64,250. The logical timer ends before projection pruning. The parser and resolution comparison matched 22 linked bodies (64,385 instructions), including their stack and field accesses. The boxed query state matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-owned-projection-expressions-spark-planning-layout.json.gz).

stress/case_200/spark-off/logical_ns changed by +676,709 ns against 207,063. The logical timer ends before projection pruning. The parser and resolution comparison matched 21 linked bodies (66,047 instructions), including their stack and field accesses. The boxed query state matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-owned-projection-expressions-spark-planning-layout.json.gz).

stress/case_200/spark-on/logical_ns changed by +630,917 ns against 110,042. The logical timer ends before projection pruning. The parser and resolution comparison matched 21 linked bodies (66,047 instructions), including their stack and field accesses. The boxed query state matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-owned-projection-expressions-spark-planning-layout.json.gz).

stress/case_200/spark-on/total_ns changed by +411,999 ns against 372,708. The total includes physical planning of two projections. The projection-pruning routine it runs changed from 767 to 805 normalized instructions, with different stack accesses. This slowdown stands. [Executable comparison](second-round-1390-owned-projection-expressions-spark-planning-layout.json.gz).

The 4,320 processes retained 38,880 plans. All 678 traces and all 240 typed result checks passed. The Mac stayed on mains and its lid remained open. Baseline `3b871a14012f7ad01e9356191f86806f1e0190ff`. Candidate `c2fb4699fb1162df36a8d2104875bc6dc63ed9df`.

[Protocol](../second_round_168/1390-owned-projection-expressions.md), [all 360 phases](second-round-1390-owned-projection-expressions-comparisons.csv), [derived medians](second-round-1390-owned-projection-expressions-ordinary-logical.csv), [raw samples](second-round-1390-owned-projection-expressions-samples.jsonl.gz), [proof](second-round-1390-owned-projection-expressions-proof.json.gz) and [session](second-round-1390-owned-projection-expressions-session.json.gz).

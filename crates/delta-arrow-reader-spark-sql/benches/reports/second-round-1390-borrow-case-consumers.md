# Borrowed expressions in the LOWER and UPPER consumer count

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Hold the candidate on `perf/1390-borrow-case-consumers`. The comparison misses the merge rule.

0 of 32 target statement and phase pairs improved beyond their A/A floor in at least one ANSI mode. 2 target cells slowed beyond the floor. The paired/ordered_limit native-configured total_ns control remains slower by 101,958 ns against a 100,750 ns floor. The paired/row_number spark-on physical_ns control remains slower by 183,917 ns against a 163,458 ns floor. The paired/row_number spark-on total_ns control remains slower by 229,000 ns against a 209,104 ns floor.

String case-conversion planning counts ordinary and outer column references across the plan for LOWER and UPPER. The count reads each expression, including in statements with no such call. The candidate borrows the expressions for that traversal.

The source review verified that DataFusion implements the old owned list by cloning each root from the same borrowed visitor. The differential covers qualified names, duplicate references and an outer reference inside a subquery.

## Apple Silicon, native macOS

Times are ns per statement. The paired change is the median of the nine within-block differences. Cells in the final two columns compare the candidate with native-configured. Within-floor differences are not resolvable on Apple Silicon at the listed A/A floor.

| Statement | ANSI | Phase | Before | After | Change | Floor | Candidate gap to native | Native floor |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| stress/wide_400 | off | physical_ns | 9,841,917 | 9,817,041 | -54,376 | 412,375 | 6,303,209 | 228,729 |
| stress/wide_400 | off | total_ns | 11,940,334 | 11,856,875 | -53,126 | 493,542 | 6,197,083 | 393,146 |
| stress/wide_400 | on | physical_ns | 9,862,000 | 9,791,958 | -70,042 | 233,916 | 6,305,833 | 228,729 |
| stress/wide_400 | on | total_ns | 11,962,333 | 11,914,375 | -52,000 | 291,583 | 6,144,293 | 393,146 |
| stress/case_200 | off | physical_ns | 5,259,041 | 5,158,959 | -58,708 | 123,521 | 419,209 | 268,416 |
| stress/case_200 | off | total_ns | 7,638,583 | 7,538,667 | -61,000 | 201,479 | 1,518,834 | 364,688 |
| stress/case_200 | on | physical_ns | 5,234,583 | 5,152,708 | -75,500 | 155,854 | 423,001 | 268,416 |
| stress/case_200 | on | total_ns | 7,636,958 | 7,526,500 | -83,916 | 222,396 | 1,505,667 | 364,688 |
| stress/cte_eight | off | physical_ns | 1,276,750 | 1,262,625 | -33,584 | 291,480 | 899,625 | 84,500 |
| stress/cte_eight | off | total_ns | 1,574,125 | 1,554,959 | -42,084 | 356,209 | 513,541 | 260,188 |
| stress/cte_eight | on | physical_ns | 1,270,750 | 1,252,000 | -11,375 | 236,374 | 868,000 | 84,500 |
| stress/cte_eight | on | total_ns | 1,566,125 | 1,558,584 | -10,541 | 295,728 | 475,501 | 260,188 |
| paired/grouped_aggregates | off | physical_ns | 508,542 | 426,208 | 458 | 150,250 | 178,458 | 118,646 |
| paired/grouped_aggregates | on | physical_ns | 633,666 | 700,417 | 17,458 | 149,646 | 305,333 | 118,646 |
| paired/cte_chain | off | physical_ns | 927,417 | 926,083 | -1,667 | 217,750 | 476,583 | 130,584 |
| paired/cte_chain | off | total_ns | 1,152,209 | 1,155,249 | 3,040 | 271,126 | 525,792 | 182,688 |
| paired/cte_chain | on | physical_ns | 1,001,625 | 922,209 | -91,750 | 217,042 | 468,334 | 130,584 |
| paired/cte_chain | on | total_ns | 1,257,500 | 1,149,584 | -109,541 | 275,979 | 512,167 | 182,688 |
| paired/correlated_scalar | off | physical_ns | 1,209,875 | 1,199,417 | -9,916 | 297,250 | 483,291 | 206,416 |
| paired/correlated_scalar | off | total_ns | 1,377,833 | 1,373,208 | -5,499 | 338,208 | 527,833 | 241,688 |
| paired/correlated_scalar | on | physical_ns | 1,171,792 | 1,160,791 | -18,292 | 286,000 | 432,791 | 206,416 |
| paired/correlated_scalar | on | total_ns | 1,333,833 | 1,326,958 | -18,917 | 323,876 | 477,541 | 241,688 |
| paired/three_way_join | off | physical_ns | 1,173,875 | 1,046,375 | -103,875 | 259,188 | 408,125 | 190,270 |
| paired/three_way_join | off | total_ns | 1,346,625 | 1,214,167 | -106,292 | 292,959 | 452,208 | 222,770 |
| paired/three_way_join | on | physical_ns | 1,161,834 | 1,047,958 | -18,251 | 247,833 | 418,250 | 190,270 |
| paired/three_way_join | on | total_ns | 1,332,459 | 1,215,916 | -16,418 | 283,917 | 456,292 | 222,770 |
| paired/exists | off | physical_ns | 709,083 | 628,334 | -12,792 | 155,479 | 338,792 | 94,688 |
| paired/exists | off | total_ns | 848,041 | 761,000 | -8,125 | 190,604 | 388,625 | 123,000 |
| paired/exists | on | physical_ns | 624,042 | 623,834 | -1,625 | 156,292 | 300,709 | 94,688 |
| paired/exists | on | total_ns | 751,208 | 719,293 | 42 | 187,521 | 299,918 | 123,000 |
| paired/delta_filter | off | physical_ns | 567,750 | 564,917 | -3,250 | 157,125 | 232,001 | 96,875 |
| paired/delta_filter | off | total_ns | 691,041 | 693,750 | -3,750 | 187,250 | 280,667 | 118,083 |
| paired/delta_filter | on | physical_ns | 568,792 | 570,208 | 6,333 | 133,104 | 260,916 | 96,875 |
| paired/delta_filter | on | total_ns | 694,125 | 698,459 | 4,667 | 163,126 | 318,707 | 118,083 |
| paired/inner_join | off | physical_ns | 732,167 | 680,125 | -6,542 | 169,958 | 299,333 | 136,917 |
| paired/inner_join | off | total_ns | 863,250 | 814,667 | -4,626 | 194,500 | 336,291 | 165,751 |
| paired/inner_join | on | physical_ns | 730,583 | 691,166 | -25,708 | 159,188 | 324,082 | 136,917 |
| paired/inner_join | on | total_ns | 859,624 | 826,874 | -22,291 | 188,959 | 374,748 | 165,751 |
| paired/left_join | off | physical_ns | 656,250 | 623,000 | -32,125 | 175,896 | 212,875 | 138,125 |
| paired/left_join | off | total_ns | 784,584 | 738,875 | -45,709 | 213,354 | 230,000 | 171,584 |
| paired/left_join | on | physical_ns | 653,459 | 432,917 | -14,042 | 169,271 | 201,875 | 138,125 |
| paired/left_join | on | total_ns | 787,043 | 509,500 | -11,584 | 179,958 | 231,376 | 171,584 |
| paired/union_all | off | physical_ns | 370,959 | 412,708 | 45,583 | 126,584 | 252,792 | 84,542 |
| paired/union_all | off | total_ns | 516,209 | 578,417 | 69,083 | 176,604 | 343,959 | 122,792 |
| paired/union_all | on | physical_ns | 409,000 | 413,334 | -833 | 124,708 | 249,584 | 84,542 |
| paired/union_all | on | total_ns | 571,834 | 580,124 | 3,626 | 175,062 | 333,541 | 122,792 |
| paired/having | off | physical_ns | 441,041 | 648,375 | 176,791 | 158,250 | 345,792 | 98,604 |
| paired/having | off | total_ns | 564,583 | 830,417 | 242,457 | 199,979 | 405,543 | 130,604 |
| paired/having | on | physical_ns | 706,833 | 669,042 | 4,417 | 147,812 | 328,042 | 98,604 |
| paired/having | on | total_ns | 899,708 | 865,542 | 13,251 | 190,354 | 396,376 | 130,604 |
| paired/array_projection | off | physical_ns | 241,792 | 239,792 | -2,000 | 103,167 | 173,125 | 25,666 |
| paired/array_projection | off | total_ns | 332,459 | 330,708 | -1,417 | 138,499 | 199,791 | 48,771 |
| paired/array_projection | on | physical_ns | 243,375 | 141,708 | -66,667 | 71,396 | 106,749 | 25,666 |
| paired/array_projection | on | total_ns | 338,917 | 195,833 | -89,833 | 99,458 | 126,417 | 48,771 |
| paired/delta_projection | off | physical_ns | 417,875 | 417,166 | 1,209 | 115,312 | 260,458 | 56,604 |
| paired/delta_projection | off | total_ns | 516,417 | 522,333 | 6,752 | 142,896 | 293,958 | 79,874 |
| paired/delta_projection | on | physical_ns | 414,750 | 302,958 | 3,750 | 152,917 | 172,041 | 56,604 |
| paired/delta_projection | on | total_ns | 514,250 | 358,750 | 2,250 | 190,126 | 196,791 | 79,874 |
| paired/ordered_limit | off | physical_ns | 368,542 | 368,333 | 417 | 109,646 | 182,084 | 74,959 |
| paired/ordered_limit | off | total_ns | 477,250 | 481,083 | 4,250 | 142,584 | 231,001 | 100,750 |
| paired/ordered_limit | on | physical_ns | 369,167 | 324,583 | -45,333 | 82,896 | 129,583 | 74,959 |
| paired/ordered_limit | on | total_ns | 476,918 | 421,125 | -60,624 | 109,730 | 146,375 | 100,750 |
| paired/distinct | off | physical_ns | 143,125 | 220,125 | -458 | 74,646 | 77,833 | 37,625 |
| paired/distinct | on | physical_ns | 245,250 | 245,000 | 1,084 | 95,541 | 105,750 | 37,625 |

## Controls

Of 360 statement-phase comparisons and three derived ordinary logical medians, 5 control comparisons crossed their A/A slowdown floor.

paired/ordered_limit/native-configured/logical_ns changed by +27,708 ns against 26,543. The native logical timer covers SQL parsing and lowering. Its 6 linked bodies matched at 4,994 normalized instructions, including stack and field accesses. This is a build-layout shift. [Executable comparison](second-round-1390-borrow-case-consumers-window-limit-layout.json.gz).

paired/ordered_limit/native-configured/total_ns changed by +101,958 ns against 100,750. The configured native physical planner calls the analyzer and skips the Spark-only count. The linked analyzer differs at 1,778 versus 1,755 instructions, including stack accesses. Under the routine comparison rule, the total slowdown stands. The measurement does not isolate which instructions account for it. [Executable comparison](second-round-1390-borrow-case-consumers-window-limit-layout.json.gz).

paired/row_number/spark-on/logical_ns changed by +56,041 ns against 44,562. The window query's 16 logical bodies matched at 68,672 instructions under the registered page-relocation rule, including its window resolver and rewriter. The boxed resolution state matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-borrow-case-consumers-window-limit-layout.json.gz).

paired/row_number/spark-on/physical_ns changed by +183,917 ns against 163,458. This window plan enters the changed consumer count during physical planning. The analyzer has 1,778 instructions before and 1,755 after. Its state accesses differ. The slowdown stands. [Executable comparison](second-round-1390-borrow-case-consumers-window-limit-layout.json.gz).

paired/row_number/spark-on/total_ns changed by +229,000 ns against 209,104. This window plan enters the changed consumer count during physical planning. The analyzer has 1,778 instructions before and 1,755 after. Its state accesses differ. The slowdown stands. [Executable comparison](second-round-1390-borrow-case-consumers-window-limit-layout.json.gz).

The 4,320 processes retained 38,880 plans. All 678 traces and all 240 typed result checks passed. The Mac stayed on mains and its lid remained open. Baseline `3b871a14012f7ad01e9356191f86806f1e0190ff`. Candidate `b03541d1aa149f3804940c754109832f9f09570c`.

[Protocol](../second_round_168/1390-borrow-case-consumers.md), [all 360 phases](second-round-1390-borrow-case-consumers-comparisons.csv), [derived medians](second-round-1390-borrow-case-consumers-ordinary-logical.csv), [raw samples](second-round-1390-borrow-case-consumers-samples.jsonl.gz), [proof](second-round-1390-borrow-case-consumers-proof.json.gz) and [session](second-round-1390-borrow-case-consumers-session.json.gz).

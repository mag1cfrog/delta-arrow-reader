# Standalone planning comparison for owned-projection-expressions

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The archived product is c2fb4699fb1162df36a8d2104875bc6dc63ed9df. The isolated reapplied product is 48e67d4db408d82ff46e3dc66c644cc844b3619c. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The candidate's focused differential also passed. All 28 target comparisons remain within their A/A floors. The shared fork also crosses three native physical or total floors with changed code. The candidate stays isolated.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| paired/having | spark-off | physical_ns | 405,292.00 | 412,792.00 | 5,333.00 | 15,083.25 | within floor |
| paired/having | spark-off | total_ns | 515,229.00 | 521,062.50 | 1,749.50 | 18,916.50 | within floor |
| paired/having | spark-on | physical_ns | 405,750.00 | 406,229.50 | 229.00 | 32,677.00 | within floor |
| paired/having | spark-on | total_ns | 513,020.50 | 513,354.00 | 562.50 | 41,510.50 | within floor |
| paired/cte_chain | spark-off | physical_ns | 566,375.00 | 556,354.00 | -999.50 | 10,604.25 | within floor |
| paired/cte_chain | spark-off | total_ns | 703,791.00 | 691,437.00 | -208.50 | 12,542.00 | within floor |
| paired/cte_chain | spark-on | physical_ns | 562,645.50 | 554,312.50 | -5,291.50 | 20,041.50 | within floor |
| paired/cte_chain | spark-on | total_ns | 697,541.00 | 687,167.00 | -9,353.00 | 28,083.00 | within floor |
| paired/correlated_scalar | spark-off | physical_ns | 705,437.50 | 702,208.50 | -3,188.00 | 15,125.00 | within floor |
| paired/correlated_scalar | spark-off | total_ns | 799,374.50 | 797,750.00 | -2,229.00 | 18,052.50 | within floor |
| paired/correlated_scalar | spark-on | physical_ns | 704,687.50 | 702,687.50 | -1,645.50 | 22,229.50 | within floor |
| paired/correlated_scalar | spark-on | total_ns | 799,999.50 | 798,000.00 | -1,854.00 | 25,041.50 | within floor |
| paired/union_all | spark-off | physical_ns | 272,874.50 | 270,396.00 | -854.00 | 21,687.75 | within floor |
| paired/union_all | spark-off | total_ns | 376,208.50 | 374,916.50 | -1,208.50 | 29,176.25 | within floor |
| paired/union_all | spark-on | physical_ns | 272,437.50 | 271,937.00 | 500.00 | 12,041.50 | within floor |
| paired/union_all | spark-on | total_ns | 377,083.00 | 375,708.00 | -291.00 | 15,427.00 | within floor |
| paired/delta_projection | spark-off | physical_ns | 287,312.50 | 288,979.00 | 604.50 | 16,145.75 | within floor |
| paired/delta_projection | spark-off | total_ns | 353,333.00 | 354,104.00 | 1,728.50 | 20,406.25 | within floor |
| paired/delta_projection | spark-on | physical_ns | 287,188.00 | 289,041.50 | 1,687.50 | 16,042.00 | within floor |
| paired/delta_projection | spark-on | total_ns | 352,083.50 | 354,791.50 | 2,022.00 | 18,906.75 | within floor |
| stress/wide_400 | spark-off | physical_ns | 9,710,333.00 | 9,696,333.50 | -6,041.00 | 98,125.00 | within floor |
| stress/wide_400 | spark-off | total_ns | 11,799,812.50 | 11,781,291.00 | -3,396.00 | 109,145.50 | within floor |
| stress/wide_400 | spark-on | physical_ns | 9,750,104.00 | 9,711,666.50 | -41,583.00 | 103,010.25 | within floor |
| stress/wide_400 | spark-on | total_ns | 11,833,958.00 | 11,808,583.00 | -32,833.00 | 117,260.50 | within floor |
| stress/case_200 | spark-on | logical_ns | 2,235,333.00 | 2,252,875.00 | 15,728.50 | 12,854.00 | build-layout shift |
| stress/case_200 | native-plain | logical_ns | 1,094,417.00 | 1,100,562.50 | 7,166.50 | 6,750.00 | build-layout shift |
| stress/in_1000 | native-configured | physical_ns | 2,848,791.50 | 2,883,854.00 | 37,875.00 | 13,937.75 | slower |
| stress/in_1000 | native-configured | total_ns | 3,507,416.50 | 3,537,688.00 | 29,812.50 | 11,750.00 | slower |
| stress/in_1000 | native-plain | physical_ns | 2,506,271.00 | 2,520,562.50 | 15,708.50 | 13,989.75 | slower |
| stress/join_six | spark-off | total_ns | 1,335,604.50 | 1,336,937.50 | 1,834.00 | 7,135.25 | within floor |
| stress/join_six | spark-on | total_ns | 1,337,937.00 | 1,334,312.50 | -2,521.50 | 29,854.25 | within floor |
| stress/cte_eight | spark-off | physical_ns | 783,041.50 | 781,667.00 | 1,104.00 | 17,218.75 | within floor |
| stress/cte_eight | spark-on | physical_ns | 781,063.00 | 778,687.50 | -1,437.50 | 4,583.25 | within floor |

stress/case_200 / spark-on / logical_ns, stress/case_200 / native-plain / logical_ns. The CASE logical path ends before DataFusion projection pruning. The compared parser, resolver and lowering bodies and their state accesses match. [Executable comparison](third-round-1390-owned-projection-expressions-control-layout.json.gz).

stress/in_1000 / native-configured / physical_ns, stress/in_1000 / native-configured / total_ns, stress/in_1000 / native-plain / physical_ns. Native physical planning enters the shared DataFusion projection optimizer. Its projection selection routine grows from 767 to 805 instructions and stack accesses differ. The slowdown stands. [Executable comparison](third-round-1390-owned-projection-expressions-control-layout.json.gz).

The paired target rule does not pass. Retain perf/1390-third-round-owned-projection-expressions at 48e67d4db408d82ff46e3dc66c644cc844b3619c for the stack comparisons. The performance difference remains open.

[Protocol](../third_round_168/trials/owned-projection-expressions.md), [binding](../third_round_168/trials/owned-projection-expressions.json), [cells](third-round-1390-owned-projection-expressions-cells.csv), [correctness proof](third-round-1390-owned-projection-expressions-proof.json), [differential](third-round-1390-owned-projection-expressions-differential.json), [power receipt](third-round-1390-owned-projection-expressions-receipt.json).

Compressed samples by block: [1](third-round-1390-owned-projection-expressions-block-01.jsonl.gz), [2](third-round-1390-owned-projection-expressions-block-02.jsonl.gz), [3](third-round-1390-owned-projection-expressions-block-03.jsonl.gz), [4](third-round-1390-owned-projection-expressions-block-04.jsonl.gz), [5](third-round-1390-owned-projection-expressions-block-05.jsonl.gz), [6](third-round-1390-owned-projection-expressions-block-06.jsonl.gz), [7](third-round-1390-owned-projection-expressions-block-07.jsonl.gz), [8](third-round-1390-owned-projection-expressions-block-08.jsonl.gz), [9](third-round-1390-owned-projection-expressions-block-09.jsonl.gz).

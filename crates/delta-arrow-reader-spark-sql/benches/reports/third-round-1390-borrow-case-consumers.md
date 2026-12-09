# Standalone planning comparison for borrow-case-consumers

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The archived product is b03541d1aa149f3804940c754109832f9f09570c. The isolated reapplied product is 2622ab52665f2732b416a51c5b488a6e139b509f. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The candidate's focused differential also passed. All 64 target cells stayed within their A/A floors. On the wide 400-column statement, ANSI-off physical planning changed by -74,062.5 ns against a 163,625.25 ns floor. On CASE 200, ANSI-on physical planning changed by +58,624.5 ns against a 67,989.75 ns floor. The paired merge rule found no target gain.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| paired/ordered_limit | spark-off | physical_ns | 243,146.00 | 243,604.00 | 1,188.00 | 30,635.50 | within floor |
| paired/ordered_limit | spark-off | total_ns | 313,521.50 | 314,708.50 | 3,207.50 | 39,281.50 | within floor |
| paired/ordered_limit | spark-on | physical_ns | 239,875.00 | 242,708.50 | 2,250.00 | 20,843.50 | within floor |
| paired/ordered_limit | spark-on | total_ns | 310,021.00 | 313,937.50 | 3,916.50 | 27,510.50 | within floor |
| paired/distinct | spark-off | physical_ns | 179,271.00 | 179,375.00 | 854.50 | 10,937.50 | within floor |
| paired/distinct | spark-on | physical_ns | 178,895.50 | 179,958.50 | 1,354.50 | 20,177.00 | within floor |
| paired/grouped_aggregates | spark-off | physical_ns | 398,625.00 | 395,271.00 | -9,396.00 | 26,260.75 | within floor |
| paired/grouped_aggregates | spark-on | physical_ns | 396,500.00 | 396,500.00 | -1,917.00 | 11,823.00 | within floor |
| paired/having | spark-off | physical_ns | 411,854.00 | 409,146.00 | -3,104.00 | 18,937.25 | within floor |
| paired/having | spark-off | total_ns | 524,125.00 | 517,646.00 | -9,083.50 | 24,458.75 | within floor |
| paired/having | spark-on | physical_ns | 407,020.50 | 410,417.00 | 604.50 | 16,135.50 | within floor |
| paired/having | spark-on | total_ns | 517,500.50 | 518,354.50 | 2,396.50 | 20,718.75 | within floor |
| paired/inner_join | spark-off | physical_ns | 442,104.00 | 440,416.50 | -3,292.00 | 28,385.50 | within floor |
| paired/inner_join | spark-off | total_ns | 519,896.00 | 518,000.00 | -2,729.50 | 34,948.00 | within floor |
| paired/inner_join | spark-on | physical_ns | 442,354.00 | 438,791.00 | -2,563.50 | 16,114.50 | within floor |
| paired/inner_join | spark-on | total_ns | 519,479.00 | 518,083.00 | -1,063.50 | 18,510.25 | within floor |
| paired/three_way_join | spark-off | physical_ns | 645,437.50 | 645,416.50 | -3,166.00 | 30,385.50 | within floor |
| paired/three_way_join | spark-off | total_ns | 737,167.00 | 737,250.00 | -2,208.00 | 35,187.25 | within floor |
| paired/three_way_join | spark-on | physical_ns | 644,979.50 | 644,041.50 | -646.50 | 14,198.00 | within floor |
| paired/three_way_join | spark-on | total_ns | 737,687.00 | 735,291.50 | -3,145.50 | 17,364.50 | within floor |
| paired/left_join | spark-off | physical_ns | 420,646.00 | 420,916.50 | -250.50 | 17,760.50 | within floor |
| paired/left_join | spark-off | total_ns | 499,229.50 | 498,666.50 | 250.50 | 21,521.00 | within floor |
| paired/left_join | spark-on | physical_ns | 418,999.50 | 419,104.50 | 105.00 | 34,739.50 | within floor |
| paired/left_join | spark-on | total_ns | 496,417.00 | 496,646.00 | 83.50 | 42,198.25 | within floor |
| paired/exists | spark-off | physical_ns | 423,646.00 | 422,896.00 | -20.50 | 14,760.50 | within floor |
| paired/exists | spark-off | total_ns | 505,687.50 | 505,437.50 | 396.50 | 17,354.00 | within floor |
| paired/exists | spark-on | physical_ns | 424,187.50 | 422,271.00 | -4,604.50 | 16,750.00 | within floor |
| paired/exists | spark-on | total_ns | 506,813.00 | 504,479.00 | -4,480.50 | 26,021.25 | within floor |
| paired/cte_chain | spark-off | physical_ns | 567,291.50 | 559,541.50 | -8,437.50 | 17,802.00 | within floor |
| paired/cte_chain | spark-off | total_ns | 704,895.50 | 693,458.00 | -11,522.00 | 23,708.25 | within floor |
| paired/cte_chain | spark-on | physical_ns | 555,875.50 | 560,000.00 | 2,500.00 | 20,520.25 | within floor |
| paired/cte_chain | spark-on | total_ns | 690,187.50 | 693,562.00 | 2,312.50 | 26,145.75 | within floor |
| paired/correlated_scalar | spark-off | physical_ns | 707,916.50 | 709,333.50 | 1,875.50 | 23,239.25 | within floor |
| paired/correlated_scalar | spark-off | total_ns | 804,208.50 | 804,000.00 | 1,375.00 | 29,864.75 | within floor |
| paired/correlated_scalar | spark-on | physical_ns | 708,166.50 | 705,270.50 | -1,166.00 | 17,479.25 | within floor |
| paired/correlated_scalar | spark-on | total_ns | 802,916.00 | 800,396.00 | -2,145.50 | 20,541.50 | within floor |
| paired/union_all | spark-off | physical_ns | 273,604.50 | 272,812.00 | -1,291.00 | 16,718.75 | within floor |
| paired/union_all | spark-off | total_ns | 377,063.00 | 376,062.00 | -353.50 | 24,854.25 | within floor |
| paired/union_all | spark-on | physical_ns | 273,562.00 | 271,875.00 | -1,771.00 | 23,187.50 | within floor |
| paired/union_all | spark-on | total_ns | 377,188.00 | 376,208.00 | -1,792.00 | 31,916.75 | within floor |
| paired/array_projection | spark-off | physical_ns | 180,042.00 | 180,895.50 | 145.50 | 10,645.75 | within floor |
| paired/array_projection | spark-off | total_ns | 244,292.50 | 246,187.00 | 1,999.00 | 14,573.00 | within floor |
| paired/array_projection | spark-on | physical_ns | 180,416.50 | 180,729.50 | -542.50 | 26,062.50 | within floor |
| paired/array_projection | spark-on | total_ns | 245,187.00 | 245,813.00 | -603.50 | 35,396.00 | within floor |
| paired/delta_projection | spark-off | physical_ns | 289,124.50 | 286,979.00 | -1,333.00 | 19,468.50 | within floor |
| paired/delta_projection | spark-off | total_ns | 354,584.00 | 353,980.00 | 603.50 | 23,697.75 | within floor |
| paired/delta_projection | spark-on | physical_ns | 288,375.00 | 288,333.00 | -708.00 | 30,281.50 | within floor |
| paired/delta_projection | spark-on | total_ns | 352,896.50 | 354,146.00 | -1,021.00 | 37,479.50 | within floor |
| paired/delta_filter | spark-off | physical_ns | 365,479.00 | 369,458.00 | 666.50 | 15,802.00 | within floor |
| paired/delta_filter | spark-off | total_ns | 441,604.00 | 448,041.50 | 2,583.00 | 20,072.75 | within floor |
| paired/delta_filter | spark-on | physical_ns | 367,291.50 | 364,709.00 | -1,125.00 | 16,823.00 | within floor |
| paired/delta_filter | spark-on | total_ns | 445,229.00 | 442,167.00 | -2,291.00 | 20,396.25 | within floor |
| stress/wide_400 | spark-off | physical_ns | 9,770,166.50 | 9,726,271.00 | -74,062.50 | 163,625.25 | within floor |
| stress/wide_400 | spark-off | total_ns | 11,855,291.50 | 11,811,729.50 | -75,811.50 | 195,677.25 | within floor |
| stress/wide_400 | spark-on | physical_ns | 9,763,500.50 | 9,757,812.50 | -5,688.00 | 362,968.75 | within floor |
| stress/wide_400 | spark-on | total_ns | 11,852,209.00 | 11,855,750.50 | 3,353.50 | 431,802.25 | within floor |
| stress/case_200 | spark-off | physical_ns | 4,995,771.00 | 5,062,271.00 | 74,666.50 | 197,260.50 | within floor |
| stress/case_200 | spark-off | total_ns | 7,233,750.50 | 7,329,979.00 | 96,083.50 | 287,854.00 | within floor |
| stress/case_200 | native-configured | logical_ns | 1,099,374.50 | 1,110,021.00 | 11,396.00 | 10,593.50 | build-layout shift |
| stress/case_200 | spark-on | physical_ns | 4,996,104.00 | 5,058,874.50 | 58,624.50 | 67,989.75 | within floor |
| stress/case_200 | spark-on | total_ns | 7,234,250.00 | 7,322,916.50 | 65,521.00 | 72,739.50 | within floor |
| stress/cte_eight | spark-off | physical_ns | 781,750.00 | 779,791.50 | -1,688.00 | 6,479.25 | within floor |
| stress/cte_eight | spark-off | total_ns | 960,916.50 | 957,271.00 | -3,438.00 | 8,031.00 | within floor |
| stress/cte_eight | spark-on | physical_ns | 783,333.00 | 785,250.00 | 1,917.00 | 18,354.25 | within floor |
| stress/cte_eight | spark-on | total_ns | 959,875.00 | 961,625.00 | 874.50 | 25,093.50 | within floor |

stress/case_200 / native-configured / logical_ns. Native SQL parsing and lowering used 15 linked bodies with 14,917 identical normalized instructions, including the stack and state field accesses. The logical plan also matched. Treat the +11,396 ns over a 10,593.5 ns floor as a build-layout shift. [Executable comparison](third-round-1390-borrow-case-consumers-case-control-layout.json.gz).

The paired target rule does not pass. Retain perf/1390-third-round-borrow-case-consumers at 2622ab52665f2732b416a51c5b488a6e139b509f for the stack comparisons. The performance difference remains open.

[Protocol](../third_round_168/trials/borrow-case-consumers.md), [binding](../third_round_168/trials/borrow-case-consumers.json), [cells](third-round-1390-borrow-case-consumers-cells.csv), [correctness proof](third-round-1390-borrow-case-consumers-proof.json), [differential](third-round-1390-borrow-case-consumers-differential.json), [power receipt](third-round-1390-borrow-case-consumers-receipt.json).

Compressed samples by block: [1](third-round-1390-borrow-case-consumers-block-01.jsonl.gz), [2](third-round-1390-borrow-case-consumers-block-02.jsonl.gz), [3](third-round-1390-borrow-case-consumers-block-03.jsonl.gz), [4](third-round-1390-borrow-case-consumers-block-04.jsonl.gz), [5](third-round-1390-borrow-case-consumers-block-05.jsonl.gz), [6](third-round-1390-borrow-case-consumers-block-06.jsonl.gz), [7](third-round-1390-borrow-case-consumers-block-07.jsonl.gz), [8](third-round-1390-borrow-case-consumers-block-08.jsonl.gz), [9](third-round-1390-borrow-case-consumers-block-09.jsonl.gz).

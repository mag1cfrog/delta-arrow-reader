# Standalone planning comparison for lazy-visible-columns

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The archived product is 76abf812b1385009233310f1dc82adec5d7a4e9f. The isolated reapplied product is 2b389130e7ca225e4c7a037f161d80d141b068b0. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The candidate's focused differential also passed. All 16 target cells stayed within their A/A floors. The ordinary Spark logical median changed by a paired -1,542 ns against 3,708.25 ns with ANSI off and +396 ns against 6,312.5 ns with ANSI on.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| paired/having | spark-off | total_ns | 496,917.00 | 500,479.50 | 4,812.50 | 22,489.50 | within floor |
| paired/having | spark-on | total_ns | 495,125.00 | 501,458.50 | 14,021.50 | 18,593.50 | within floor |
| paired/correlated_scalar | spark-off | total_ns | 798,687.50 | 802,229.00 | 4,270.50 | 9,802.00 | within floor |
| paired/correlated_scalar | spark-on | total_ns | 801,541.50 | 802,062.50 | 1,313.00 | 48,291.75 | within floor |
| paired/intersect | spark-off | logical_ns | 157,979.50 | 161,479.00 | -1,896.00 | 14,572.50 | within floor |
| paired/intersect | spark-on | logical_ns | 161,292.00 | 156,646.00 | -2,125.00 | 9,500.25 | within floor |
| paired/except | spark-off | logical_ns | 149,875.00 | 147,250.00 | -7,437.50 | 19,812.50 | within floor |
| paired/except | spark-on | logical_ns | 147,208.00 | 149,187.50 | 1,458.00 | 9,614.25 | within floor |
| stress/case_200 | spark-off | logical_ns | 2,238,563.00 | 2,233,833.50 | -14,104.50 | 19,208.50 | within floor |
| stress/case_200 | spark-off | total_ns | 7,232,416.00 | 7,223,854.50 | -29,833.50 | 54,135.25 | within floor |
| stress/case_200 | spark-on | logical_ns | 2,242,708.50 | 2,235,062.50 | -8,500.00 | 13,094.00 | within floor |
| stress/case_200 | spark-on | total_ns | 7,239,062.50 | 7,253,041.50 | 10,605.00 | 38,562.00 | within floor |
| stress/join_six | spark-off | logical_ns | 185,271.00 | 181,166.00 | -2,729.50 | 4,771.00 | within floor |
| stress/join_six | spark-on | logical_ns | 184,833.50 | 179,791.50 | -5,708.00 | 6,958.50 | within floor |
| paired/logical_median | native-configured | logical_ns | 58,729.00 | 59,854.00 | 2,145.50 | 2,073.00 | build-layout shift |
| paired/logical_median | spark-off | logical_ns | 91,083.50 | 89,833.00 | -1,542.00 | 3,708.25 | within floor |
| paired/logical_median | spark-on | logical_ns | 90,604.00 | 91,000.00 | 396.00 | 6,312.50 | within floor |

paired/logical_median / native-configured / logical_ns. The 25 native logical plans matched. The linked comparison matched 3,189 routine pairs and 403,388 normalized instructions, including the actual native sort and aggregate specializations. Nine page-address pairs met the registered rule, and four separate loads read identical 16-byte values. The memory and Delta table provider state records matched. The +2,145.5 ns change against 2,073 ns is a build-layout shift. [Executable comparison](third-round-1390-lazy-visible-columns-control-layout.json.gz).

The paired target rule does not pass. Retain perf/1390-third-round-lazy-visible-columns at 2b389130e7ca225e4c7a037f161d80d141b068b0 for the stack comparisons. The performance difference remains open.

[Protocol](../third_round_168/trials/lazy-visible-columns.md), [binding](../third_round_168/trials/lazy-visible-columns.json), [cells](third-round-1390-lazy-visible-columns-cells.csv), [correctness proof](third-round-1390-lazy-visible-columns-proof.json), [differential](third-round-1390-lazy-visible-columns-differential.json), [power receipt](third-round-1390-lazy-visible-columns-receipt.json).

Compressed samples by block: [1](third-round-1390-lazy-visible-columns-block-01.jsonl.gz), [2](third-round-1390-lazy-visible-columns-block-02.jsonl.gz), [3](third-round-1390-lazy-visible-columns-block-03.jsonl.gz), [4](third-round-1390-lazy-visible-columns-block-04.jsonl.gz), [5](third-round-1390-lazy-visible-columns-block-05.jsonl.gz), [6](third-round-1390-lazy-visible-columns-block-06.jsonl.gz), [7](third-round-1390-lazy-visible-columns-block-07.jsonl.gz), [8](third-round-1390-lazy-visible-columns-block-08.jsonl.gz), [9](third-round-1390-lazy-visible-columns-block-09.jsonl.gz).

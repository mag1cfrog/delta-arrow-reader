# Bare identifier projection dispatch rework

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

Compared 3f52ee48f1e7e0c60708d4aeed2854de430edb4a with c89b9d6e14cfcbf11916b8637df42668bb4bd591. Both parser differential tests, 678 plan traces and 120 executed configurations passed. Nine complete blocks produced 632,448 observations with no power transitions. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Raw decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| paired/projection | spark-off | logical_ns | 63,354.50 | 48,312.50 | -15,042.00 | 12,145.75 | faster |
| paired/projection | spark-on | logical_ns | 61,937.50 | 48,292.00 | -11,125.00 | 11,510.75 | within floor |
| paired/global_aggregates | native-plain | logical_ns | 103,375.00 | 107,521.00 | 3,875.00 | 3,427.00 | slower |
| paired/cte_chain | native-plain | logical_ns | 106,812.00 | 110,396.00 | 3,584.00 | 2,895.50 | slower |
| paired/cte_chain | native-plain | physical_ns | 270,979.50 | 282,958.00 | 12,812.50 | 7,906.25 | slower |
| paired/cte_chain | native-plain | total_ns | 377,541.00 | 394,312.50 | 17,771.00 | 10,760.75 | slower |
| paired/correlated_scalar | spark-on | logical_ns | 96,437.00 | 97,000.50 | -332.50 | 6,229.00 | within floor |
| paired/delta_aggregate | native-plain | physical_ns | 259,812.50 | 269,104.50 | 13,041.50 | 10,218.75 | slower |
| paired/delta_aggregate | native-plain | total_ns | 333,104.50 | 347,855.00 | 16,124.50 | 13,302.25 | slower |
| stress/case_200 | spark-off | logical_ns | 2,227,208.50 | 2,249,041.50 | 20,978.50 | 7,854.00 | slower |
| stress/case_200 | spark-off | total_ns | 7,033,438.00 | 7,055,854.00 | 41,687.50 | 34,552.00 | slower |
| stress/case_200 | spark-on | logical_ns | 2,230,125.00 | 2,243,937.50 | 14,333.50 | 6,937.50 | slower |

The initial correlated scalar slowdown fell within the floor after moving the token check. The shared statement dispatch still compiles the precheck into the same routine because the scoped body is inlined. Its linked instruction count changed from 915 in the before build to 1,479 in this release. CASE 200 crosses its floor in this release. Move the new dispatch to the Spark SQL call site and return the shared parsing entry to the original source before another paired comparison. The six native comparisons are build-layout shifts. The 30 linked routines cover the native parser, CTE planner, logical optimizer, aggregate and scan planning. All 18,568 normalized instructions match. The scan, aggregate and projection state layouts also match. [Native executable comparison](third-round-1390-identifier-rework-native-layout.json.gz).

[Protocol](../third_round_168/trials/identifier-rework.md), [cells](third-round-1390-identifier-rework-cells.csv), [correctness proof](third-round-1390-identifier-rework-proof.json), [instruction comparison](third-round-1390-identifier-rework-scoped-layout.json.gz), [power receipt](third-round-1390-identifier-rework-receipt.json).

Compressed samples by block: [1](third-round-1390-identifier-rework-block-01.jsonl.gz), [2](third-round-1390-identifier-rework-block-02.jsonl.gz), [3](third-round-1390-identifier-rework-block-03.jsonl.gz), [4](third-round-1390-identifier-rework-block-04.jsonl.gz), [5](third-round-1390-identifier-rework-block-05.jsonl.gz), [6](third-round-1390-identifier-rework-block-06.jsonl.gz), [7](third-round-1390-identifier-rework-block-07.jsonl.gz), [8](third-round-1390-identifier-rework-block-08.jsonl.gz), [9](third-round-1390-identifier-rework-block-09.jsonl.gz).

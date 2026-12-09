# Literal IN-list metadata, standalone retest

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The archived patch 8c7a21a47105fc186e82498d861b3c91f0d32bec was reapplied as 53c3791c2c794857f99a92fde305b42c099f5f84 on the product used for the first planning trial. This isolates the metadata change before subquery-presence. The conditional walk applies to a root IN list with a column operand and literal members. The focused test compares the expression and transformation status in 14 cases, and the two builds passed 678 trace comparisons and all 120 executed result and scan configurations.

## Apple Silicon, native macOS

Nine blocks yielded 632,448 retained observations from 4,608 processes. The power receipt records both endpoints and no transitions. Costs are ns per statement.

| Statement | Mode | Phase | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| stress/in_1000 | spark-off | physical_ns | 3,359,250.00 | 3,334,438.00 | -23,604.00 | 95,083.00 | within floor |
| stress/in_1000 | spark-on | physical_ns | 3,359,771.50 | 3,337,583.50 | -20,895.50 | 33,489.75 | within floor |
| stress/case_200 | native-configured | logical_ns | 1,099,083.00 | 1,105,937.50 | 6,062.50 | 5,010.25 | build-layout shift |

The native CASE logical timer ends before Spark result metadata is aligned. Fifteen linked native dispatcher, parser and lowering routines matched across 14,917 normalized instructions. Their stack and state accesses also matched. The only control above its floor is a build-layout shift. [Executable comparison](third-round-1390-literal-list-metadata-case-control-layout.json.gz).

The target missed the required improvement in both ANSI modes. Keep the standalone candidate on perf/1390-third-round-literal-list-metadata at 53c3791c2c794857f99a92fde305b42c099f5f84. The paired result leaves the performance difference open.

[Protocol](../third_round_168/trials/literal-list-metadata.md), [binding](../third_round_168/trials/literal-list-metadata.json), [per-cell costs](third-round-1390-literal-list-metadata-cells.csv), [differential](third-round-1390-literal-list-metadata-differential.json), [trace and executed results](third-round-1390-literal-list-metadata-proof.json), [power receipt](third-round-1390-literal-list-metadata-receipt.json).

Compressed samples by block: [1](third-round-1390-literal-list-metadata-block-01.jsonl.gz), [2](third-round-1390-literal-list-metadata-block-02.jsonl.gz), [3](third-round-1390-literal-list-metadata-block-03.jsonl.gz), [4](third-round-1390-literal-list-metadata-block-04.jsonl.gz), [5](third-round-1390-literal-list-metadata-block-05.jsonl.gz), [6](third-round-1390-literal-list-metadata-block-06.jsonl.gz), [7](third-round-1390-literal-list-metadata-block-07.jsonl.gz), [8](third-round-1390-literal-list-metadata-block-08.jsonl.gz), [9](third-round-1390-literal-list-metadata-block-09.jsonl.gz).

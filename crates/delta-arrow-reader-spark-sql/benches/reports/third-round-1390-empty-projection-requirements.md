# Standalone planning comparison for empty-projection-requirements

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The archived product is 6cd2894da608e65a6fa1f8719c4efef7221d770d. The isolated reapplied product is a6de94857ccd990b770a04df8aa7c64c5ac405b9. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The candidate's focused differential also passed. Twelve target cells stayed within their A/A floors. Delta projection with ANSI off was slower by a paired 20,687.5 ns for physical planning against a 20,364.5 ns floor and 25,855 ns for total planning against a 25,167 ns floor. The target rule failed. Native executed results matched and no native timing was slower beyond its floor.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| paired/null_filter | spark-on | logical_ns | 73,521.00 | 78,166.50 | 7,583.00 | 7,052.00 | build-layout shift |
| paired/cte_chain | spark-off | physical_ns | 545,562.50 | 547,396.00 | 646.50 | 4,552.25 | within floor |
| paired/cte_chain | spark-off | total_ns | 676,520.50 | 677,041.50 | 521.00 | 5,198.25 | within floor |
| paired/cte_chain | spark-on | physical_ns | 546,625.00 | 550,708.00 | 3,187.00 | 28,094.00 | within floor |
| paired/cte_chain | spark-on | total_ns | 678,458.50 | 680,958.00 | 3,729.00 | 33,895.50 | within floor |
| paired/array_projection | spark-off | physical_ns | 198,354.50 | 197,062.00 | -1,937.00 | 31,395.75 | within floor |
| paired/array_projection | spark-off | total_ns | 270,708.50 | 268,021.00 | -3,457.50 | 43,166.50 | within floor |
| paired/array_projection | spark-on | physical_ns | 198,938.00 | 198,771.00 | 146.00 | 13,687.75 | within floor |
| paired/array_projection | spark-on | total_ns | 272,792.00 | 271,625.00 | -1,167.00 | 18,052.50 | within floor |
| paired/delta_projection | spark-off | physical_ns | 304,729.00 | 317,000.00 | 20,687.50 | 20,364.50 | slower |
| paired/delta_projection | spark-off | total_ns | 374,083.00 | 389,916.50 | 25,855.00 | 25,167.00 | slower |
| paired/delta_projection | spark-on | physical_ns | 310,750.00 | 305,291.50 | -4,958.50 | 29,145.75 | within floor |
| paired/delta_projection | spark-on | total_ns | 379,937.00 | 374,312.50 | -6,937.50 | 36,551.75 | within floor |
| stress/case_200 | spark-on | physical_ns | 5,007,083.50 | 5,032,792.00 | 27,687.50 | 26,396.00 | slower |
| stress/cte_eight | spark-off | physical_ns | 781,771.00 | 783,833.00 | 458.00 | 8,781.25 | within floor |
| stress/cte_eight | spark-on | physical_ns | 782,021.00 | 785,521.00 | 2,771.00 | 11,739.75 | within floor |

paired/null_filter / spark-on / logical_ns. The Spark logical timer ends before distribution enforcement. Its 53 linked parser and plan-resolution bodies matched at 89,814 normalized instructions. The boxed resolver also matched at 528 bytes with alignment 16. Treat the +7,583 ns change against 7,052 ns as a build-layout shift. [Executable comparison](third-round-1390-empty-projection-requirements-control-layout.json.gz).

stress/case_200 / spark-on / physical_ns. The Spark physical plan still visits distribution enforcement with one empty projection requirement, as measured in the attribution fixtures. The linked key-ordering body changed from 1,815 to 1,853 instructions, with changes to stack and field accesses. The +27,687.5 ns change against 26,396 ns remains a slowdown. [Executable comparison](third-round-1390-empty-projection-requirements-control-layout.json.gz).

The paired target rule does not pass. Retain perf/1390-third-round-empty-projection-requirements at a6de94857ccd990b770a04df8aa7c64c5ac405b9 for the stack comparisons. The performance difference remains open.

[Protocol](../third_round_168/trials/empty-projection-requirements.md), [binding](../third_round_168/trials/empty-projection-requirements.json), [cells](third-round-1390-empty-projection-requirements-cells.csv), [correctness proof](third-round-1390-empty-projection-requirements-proof.json), [differential](third-round-1390-empty-projection-requirements-differential.json), [power receipt](third-round-1390-empty-projection-requirements-receipt.json).

Compressed samples by block: [1](third-round-1390-empty-projection-requirements-block-01.jsonl.gz), [2](third-round-1390-empty-projection-requirements-block-02.jsonl.gz), [3](third-round-1390-empty-projection-requirements-block-03.jsonl.gz), [4](third-round-1390-empty-projection-requirements-block-04.jsonl.gz), [5](third-round-1390-empty-projection-requirements-block-05.jsonl.gz), [6](third-round-1390-empty-projection-requirements-block-06.jsonl.gz), [7](third-round-1390-empty-projection-requirements-block-07.jsonl.gz), [8](third-round-1390-empty-projection-requirements-block-08.jsonl.gz), [9](third-round-1390-empty-projection-requirements-block-09.jsonl.gz).

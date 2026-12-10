# Planning comparison for stack-cte-eight

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The isolated stack is 5b60c875bb8d3fcdfa99632aaf11d043a6211c3a. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The eight-CTE physical-planning target changed by a paired -2,520.5 ns with ANSI off against a 44,281.5 ns floor and -10,667 ns with ANSI on against 27,302.25 ns. Both changes are within their floors and are not resolvable on Apple Silicon. The native executed results matched. No native or Spark control was slower beyond its floor.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/cte_eight | spark-off | physical_ns | 788,834.00 | 777,396.00 | -2,520.50 | 44,281.50 | within floor |
| stress/cte_eight | spark-on | physical_ns | 796,021.00 | 787,812.50 | -10,667.00 | 27,302.25 | within floor |

The paired target rule does not pass. Retain perf/1390-third-round-stack-cte-eight at 5b60c875bb8d3fcdfa99632aaf11d043a6211c3a with its component changes. The performance difference remains open.

[Protocol](../third_round_168/trials/stack-cte-eight.md), [binding](../third_round_168/trials/stack-cte-eight.json), [cells](third-round-1390-stack-cte-eight-cells.csv), [correctness proof](third-round-1390-stack-cte-eight-proof.json), [differential](third-round-1390-stack-cte-eight-differential.json), [power receipt](third-round-1390-stack-cte-eight-receipt.json).

Compressed samples by block: [1](third-round-1390-stack-cte-eight-block-01.jsonl.gz), [2](third-round-1390-stack-cte-eight-block-02.jsonl.gz), [3](third-round-1390-stack-cte-eight-block-03.jsonl.gz), [4](third-round-1390-stack-cte-eight-block-04.jsonl.gz), [5](third-round-1390-stack-cte-eight-block-05.jsonl.gz), [6](third-round-1390-stack-cte-eight-block-06.jsonl.gz), [7](third-round-1390-stack-cte-eight-block-07.jsonl.gz), [8](third-round-1390-stack-cte-eight-block-08.jsonl.gz), [9](third-round-1390-stack-cte-eight-block-09.jsonl.gz).

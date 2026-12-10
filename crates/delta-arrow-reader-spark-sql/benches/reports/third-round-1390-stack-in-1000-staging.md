# Planning comparison for stack-in-1000-staging

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The isolated stack is 4c59df375648cc495523121c4f0e9d50812f6acd. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. This pair measures the literal IN-list metadata patch on top of the subquery-presence change already on staging. IN-1000 physical planning changed by a paired -46,667 ns against an 82,531.5 ns floor with ANSI off, and +9,541 ns against 127,948 ns with ANSI on. Both target changes are within their floors and are not resolvable on Apple Silicon. No control was slower beyond its A/A floor.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/in_1000 | spark-off | physical_ns | 3,240,541.50 | 3,250,999.50 | -46,667.00 | 82,531.50 | within floor |
| stress/in_1000 | spark-on | physical_ns | 3,278,083.50 | 3,321,042.00 | 9,541.00 | 127,948.00 | within floor |

The paired target rule does not pass. Retain perf/1390-third-round-stack-in-1000-staging at 4c59df375648cc495523121c4f0e9d50812f6acd with its component changes. The performance difference remains open.

[Protocol](../third_round_168/trials/stack-in-1000-staging.md), [binding](../third_round_168/trials/stack-in-1000-staging.json), [cells](third-round-1390-stack-in-1000-staging-cells.csv), [correctness proof](third-round-1390-stack-in-1000-staging-proof.json), [differential](third-round-1390-stack-in-1000-staging-differential.json), [power receipt](third-round-1390-stack-in-1000-staging-receipt.json).

Compressed samples by block: [1](third-round-1390-stack-in-1000-staging-block-01.jsonl.gz), [2](third-round-1390-stack-in-1000-staging-block-02.jsonl.gz), [3](third-round-1390-stack-in-1000-staging-block-03.jsonl.gz), [4](third-round-1390-stack-in-1000-staging-block-04.jsonl.gz), [5](third-round-1390-stack-in-1000-staging-block-05.jsonl.gz), [6](third-round-1390-stack-in-1000-staging-block-06.jsonl.gz), [7](third-round-1390-stack-in-1000-staging-block-07.jsonl.gz), [8](third-round-1390-stack-in-1000-staging-block-08.jsonl.gz), [9](third-round-1390-stack-in-1000-staging-block-09.jsonl.gz).

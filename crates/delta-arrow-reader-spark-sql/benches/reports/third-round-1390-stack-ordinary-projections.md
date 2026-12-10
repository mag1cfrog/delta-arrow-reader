# Planning comparison for stack-ordinary-projections

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The isolated stack is de58d18d46bb95212272fe21dbdcc04b98a8d31e. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The ordinary 25-statement logical median changed by a paired -833 ns with ANSI off against a 4,708.25 ns floor and -2,125 ns with ANSI on against 3,614.5 ns. The target is not resolvable on Apple Silicon at these floors. The standalone projection fixture was faster as a control in both modes, with paired changes of -20,104.5 and -26,021.5 ns against 13,833.25 and 17,781 ns. No control was slower beyond its floor.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| paired/logical_median | spark-off | logical_ns | 91,041.50 | 86,875.50 | -833.00 | 4,708.25 | within floor |
| paired/logical_median | spark-on | logical_ns | 90,791.50 | 87,041.50 | -2,125.00 | 3,614.50 | within floor |

The paired target rule does not pass. Retain perf/1390-third-round-stack-ordinary-projections at de58d18d46bb95212272fe21dbdcc04b98a8d31e with its component changes. The performance difference remains open.

[Protocol](../third_round_168/trials/stack-ordinary-projections.md), [binding](../third_round_168/trials/stack-ordinary-projections.json), [cells](third-round-1390-stack-ordinary-projections-cells.csv), [correctness proof](third-round-1390-stack-ordinary-projections-proof.json), [differential](third-round-1390-stack-ordinary-projections-differential.json), [power receipt](third-round-1390-stack-ordinary-projections-receipt.json).

Compressed samples by block: [1](third-round-1390-stack-ordinary-projections-block-01.jsonl.gz), [2](third-round-1390-stack-ordinary-projections-block-02.jsonl.gz), [3](third-round-1390-stack-ordinary-projections-block-03.jsonl.gz), [4](third-round-1390-stack-ordinary-projections-block-04.jsonl.gz), [5](third-round-1390-stack-ordinary-projections-block-05.jsonl.gz), [6](third-round-1390-stack-ordinary-projections-block-06.jsonl.gz), [7](third-round-1390-stack-ordinary-projections-block-07.jsonl.gz), [8](third-round-1390-stack-ordinary-projections-block-08.jsonl.gz), [9](third-round-1390-stack-ordinary-projections-block-09.jsonl.gz).

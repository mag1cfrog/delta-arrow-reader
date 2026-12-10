# Planning comparison for stack-in-1000

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The isolated stack is dc23beddfece0a826ec42163b6bee5696b9156ea. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The IN-1000 physical target was faster in both ANSI modes. The paired shift was -211,708 ns against a 107,302 ns floor with ANSI off and -207,187.5 ns against 92,687.75 ns with ANSI on. Every control was within its floor or faster. The subquery-presence change is already on staging. The next comparison measures the literal-list patch against that product to establish its incremental effect.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/in_1000 | spark-off | physical_ns | 3,387,625.00 | 3,175,708.50 | -211,708.00 | 107,302.00 | faster |
| stress/in_1000 | spark-on | physical_ns | 3,385,792.00 | 3,161,437.00 | -207,187.50 | 92,687.75 | faster |

The stack comparison passes. Confirm it against the current staging product before a product merge.

[Protocol](../third_round_168/trials/stack-in-1000.md), [binding](../third_round_168/trials/stack-in-1000.json), [cells](third-round-1390-stack-in-1000-cells.csv), [correctness proof](third-round-1390-stack-in-1000-proof.json), [differential](third-round-1390-stack-in-1000-differential.json), [power receipt](third-round-1390-stack-in-1000-receipt.json).

Compressed samples by block: [1](third-round-1390-stack-in-1000-block-01.jsonl.gz), [2](third-round-1390-stack-in-1000-block-02.jsonl.gz), [3](third-round-1390-stack-in-1000-block-03.jsonl.gz), [4](third-round-1390-stack-in-1000-block-04.jsonl.gz), [5](third-round-1390-stack-in-1000-block-05.jsonl.gz), [6](third-round-1390-stack-in-1000-block-06.jsonl.gz), [7](third-round-1390-stack-in-1000-block-07.jsonl.gz), [8](third-round-1390-stack-in-1000-block-08.jsonl.gz), [9](third-round-1390-stack-in-1000-block-09.jsonl.gz).

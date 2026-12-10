# Planning comparison for stack-case-200

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The isolated stack is c61ce6a1adcea87eac6f37c662c963a2d8db6f0c. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The CASE 200 total-planning target improved with ANSI off by a paired 42,854 ns against a 26,479.5 ns A/A floor. With ANSI on, the paired change was -36,125 ns against a 103,354.5 ns floor. Every control was within its floor or faster. The combined change met the original-base rule and proceeds to a preregistered current-staging comparison.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/case_200 | spark-off | total_ns | 7,245,771.00 | 7,201,229.50 | -42,854.00 | 26,479.50 | faster |
| stress/case_200 | spark-on | total_ns | 7,242,312.50 | 7,196,270.50 | -36,125.00 | 103,354.50 | within floor |

The stack comparison passes. Confirm it against the current staging product before a product merge.

[Protocol](../third_round_168/trials/stack-case-200.md), [binding](../third_round_168/trials/stack-case-200.json), [cells](third-round-1390-stack-case-200-cells.csv), [correctness proof](third-round-1390-stack-case-200-proof.json), [differential](third-round-1390-stack-case-200-differential.json), [power receipt](third-round-1390-stack-case-200-receipt.json).

Compressed samples by block: [1](third-round-1390-stack-case-200-block-01.jsonl.gz), [2](third-round-1390-stack-case-200-block-02.jsonl.gz), [3](third-round-1390-stack-case-200-block-03.jsonl.gz), [4](third-round-1390-stack-case-200-block-04.jsonl.gz), [5](third-round-1390-stack-case-200-block-05.jsonl.gz), [6](third-round-1390-stack-case-200-block-06.jsonl.gz), [7](third-round-1390-stack-case-200-block-07.jsonl.gz), [8](third-round-1390-stack-case-200-block-08.jsonl.gz), [9](third-round-1390-stack-case-200-block-09.jsonl.gz).

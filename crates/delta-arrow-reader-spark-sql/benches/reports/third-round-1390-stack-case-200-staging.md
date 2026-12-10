# Planning comparison for stack-case-200-staging

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The isolated stack is d6b14b66a787fd37ec77953d964f5c3b8593dae3. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. In this comparison against the current staging product, CASE 200 total planning changed by a paired +10,438 ns with ANSI off against an 87,406 ns floor and +42,000 ns with ANSI on against 80,333.75 ns. Both target changes stayed within their floor and are not resolvable on Apple Silicon. No control was slower beyond its floor. The original-base comparison does not establish a gain on current staging.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/case_200 | spark-off | total_ns | 7,030,874.50 | 7,038,292.00 | 10,438.00 | 87,406.00 | within floor |
| stress/case_200 | spark-on | total_ns | 7,027,687.50 | 7,044,250.00 | 42,000.00 | 80,333.75 | within floor |

The paired target rule does not pass. Retain perf/1390-third-round-stack-case-200-staging at d6b14b66a787fd37ec77953d964f5c3b8593dae3 with its component changes. The performance difference remains open.

[Protocol](../third_round_168/trials/stack-case-200-staging.md), [binding](../third_round_168/trials/stack-case-200-staging.json), [cells](third-round-1390-stack-case-200-staging-cells.csv), [correctness proof](third-round-1390-stack-case-200-staging-proof.json), [differential](third-round-1390-stack-case-200-staging-differential.json), [power receipt](third-round-1390-stack-case-200-staging-receipt.json).

Compressed samples by block: [1](third-round-1390-stack-case-200-staging-block-01.jsonl.gz), [2](third-round-1390-stack-case-200-staging-block-02.jsonl.gz), [3](third-round-1390-stack-case-200-staging-block-03.jsonl.gz), [4](third-round-1390-stack-case-200-staging-block-04.jsonl.gz), [5](third-round-1390-stack-case-200-staging-block-05.jsonl.gz), [6](third-round-1390-stack-case-200-staging-block-06.jsonl.gz), [7](third-round-1390-stack-case-200-staging-block-07.jsonl.gz), [8](third-round-1390-stack-case-200-staging-block-08.jsonl.gz), [9](third-round-1390-stack-case-200-staging-block-09.jsonl.gz).

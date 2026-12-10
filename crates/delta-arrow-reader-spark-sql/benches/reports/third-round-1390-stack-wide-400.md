# Planning comparison for stack-wide-400

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The isolated stack is 99ae5987ca57578aa8bb4a49a74789a408ae5f0c. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. For physical planning of the 400-column statement, the paired change was -119,687.5 ns against a 182,687.5 ns floor with ANSI off, and -84,563 ns against 337,822.75 ns with ANSI on. Both target changes are within their floors and are not resolvable on Apple Silicon. Native executions matched, and none of the native or Spark controls was slower beyond its floor.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/wide_400 | spark-off | physical_ns | 9,779,042.00 | 9,681,541.50 | -119,687.50 | 182,687.50 | within floor |
| stress/wide_400 | spark-on | physical_ns | 9,795,812.00 | 9,704,375.00 | -84,563.00 | 337,822.75 | within floor |

The paired target rule does not pass. Retain perf/1390-third-round-stack-wide-400 at 99ae5987ca57578aa8bb4a49a74789a408ae5f0c with its component changes. The performance difference remains open.

[Protocol](../third_round_168/trials/stack-wide-400.md), [binding](../third_round_168/trials/stack-wide-400.json), [cells](third-round-1390-stack-wide-400-cells.csv), [correctness proof](third-round-1390-stack-wide-400-proof.json), [differential](third-round-1390-stack-wide-400-differential.json), [power receipt](third-round-1390-stack-wide-400-receipt.json).

Compressed samples by block: [1](third-round-1390-stack-wide-400-block-01.jsonl.gz), [2](third-round-1390-stack-wide-400-block-02.jsonl.gz), [3](third-round-1390-stack-wide-400-block-03.jsonl.gz), [4](third-round-1390-stack-wide-400-block-04.jsonl.gz), [5](third-round-1390-stack-wide-400-block-05.jsonl.gz), [6](third-round-1390-stack-wide-400-block-06.jsonl.gz), [7](third-round-1390-stack-wide-400-block-07.jsonl.gz), [8](third-round-1390-stack-wide-400-block-08.jsonl.gz), [9](third-round-1390-stack-wide-400-block-09.jsonl.gz).

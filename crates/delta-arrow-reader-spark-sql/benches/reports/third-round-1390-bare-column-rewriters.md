# Standalone planning comparison for bare-column-rewriters

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The archived product is 8842229707b714bce27cead6d9803a8b7a242742. The isolated reapplied product is 6203dc1633a05f72d21ce5c343ce56870d5012a0. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The candidate's focused differential also passed. All eight target cells stayed within their A/A floors. The ordinary logical median changed by a paired +396 ns against 4,958.25 ns in ANSI off and +1,145.5 ns against 5,979.25 ns in ANSI on. The union and six-way join targets were also within their floors.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| paired/correlated_scalar | native-plain | total_ns | 460,792.00 | 481,500.50 | 19,875.50 | 19,708.75 | build-layout shift |
| paired/union_all | spark-off | logical_ns | 98,021.00 | 103,041.00 | -646.00 | 12,552.00 | within floor |
| paired/union_all | spark-off | total_ns | 356,791.50 | 377,124.50 | -4,687.00 | 43,093.75 | within floor |
| paired/union_all | spark-on | logical_ns | 103,249.50 | 104,125.50 | 1,146.50 | 11,635.50 | within floor |
| paired/union_all | spark-on | total_ns | 373,853.50 | 381,083.00 | 3,374.50 | 42,968.50 | within floor |
| stress/join_six | spark-off | logical_ns | 191,104.50 | 191,541.50 | -2,687.00 | 20,312.50 | within floor |
| stress/join_six | spark-on | logical_ns | 190,625.50 | 191,125.00 | 4,458.00 | 21,229.50 | within floor |
| paired/logical_median | spark-off | logical_ns | 84,979.00 | 85,375.00 | 396.00 | 4,958.25 | within floor |
| paired/logical_median | spark-on | logical_ns | 84,666.50 | 86,437.50 | 1,145.50 | 5,979.25 | within floor |

paired/correlated_scalar / native-plain / total_ns. The linked native parse and lowering, scalar-subquery optimization and physical planning paths matched across 60 distinct routines and 32,592 normalized instructions. Eleven page-relative pairs met the registered relocation rule. The hash join, aggregate, projection and scan state records matched, and the native plans were identical. Treat the +19,875.5 ns change against 19,708.75 ns as a build-layout shift. [Executable comparison](third-round-1390-bare-column-rewriters-control-layout.json.gz).

The paired target rule does not pass. Retain perf/1390-third-round-bare-column-rewriters at 6203dc1633a05f72d21ce5c343ce56870d5012a0 for the stack comparisons. The performance difference remains open.

[Protocol](../third_round_168/trials/bare-column-rewriters.md), [binding](../third_round_168/trials/bare-column-rewriters.json), [cells](third-round-1390-bare-column-rewriters-cells.csv), [correctness proof](third-round-1390-bare-column-rewriters-proof.json), [differential](third-round-1390-bare-column-rewriters-differential.json), [power receipt](third-round-1390-bare-column-rewriters-receipt.json).

Compressed samples by block: [1](third-round-1390-bare-column-rewriters-block-01.jsonl.gz), [2](third-round-1390-bare-column-rewriters-block-02.jsonl.gz), [3](third-round-1390-bare-column-rewriters-block-03.jsonl.gz), [4](third-round-1390-bare-column-rewriters-block-04.jsonl.gz), [5](third-round-1390-bare-column-rewriters-block-05.jsonl.gz), [6](third-round-1390-bare-column-rewriters-block-06.jsonl.gz), [7](third-round-1390-bare-column-rewriters-block-07.jsonl.gz), [8](third-round-1390-bare-column-rewriters-block-08.jsonl.gz), [9](third-round-1390-bare-column-rewriters-block-09.jsonl.gz).

# Planning comparison for case-integer-type-coercion

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The candidate source is e572b28e50cc4210aac866dcea969e2b2daa22b8. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The physical target stays within its A/A floor in both ANSI modes. The two CASE total cells and all native and Spark controls are also within their floors. The candidate skips the CASE result and predicate type checks only after ordinary coercion of its children. The same-session median physical gaps to native-configured move from 727,312.5 to 774,479.5 ns with ANSI off and from 697,458 to 738,667 ns with ANSI on. They remain open above combined A/A floors of 404,833 and 427,666.25 ns.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/case_200 | spark-off | physical_ns | 5,125,417.00 | 5,189,021.00 | 63,604.00 | 239,770.75 | within floor |
| stress/case_200 | spark-on | physical_ns | 5,092,958.50 | 5,133,833.50 | -13,333.50 | 262,604.00 | within floor |

The paired target rule does not pass. Retain perf/1390-third-round-case-integer-type-coercion at e572b28e50cc4210aac866dcea969e2b2daa22b8. The performance difference remains open.

[Protocol](../third_round_168/trials/case-integer-type-coercion.md), [binding](../third_round_168/trials/case-integer-type-coercion.json), [cells](third-round-1390-case-integer-type-coercion-cells.csv), [correctness proof](third-round-1390-case-integer-type-coercion-proof.json), [differential](third-round-1390-case-integer-type-coercion-differential.json), [power receipt](third-round-1390-case-integer-type-coercion-receipt.json).

The compressed samples are in [block 1](third-round-1390-case-integer-type-coercion-block-01.jsonl.gz), [block 2](third-round-1390-case-integer-type-coercion-block-02.jsonl.gz), [block 3](third-round-1390-case-integer-type-coercion-block-03.jsonl.gz), [block 4](third-round-1390-case-integer-type-coercion-block-04.jsonl.gz), [block 5](third-round-1390-case-integer-type-coercion-block-05.jsonl.gz), [block 6](third-round-1390-case-integer-type-coercion-block-06.jsonl.gz), [block 7](third-round-1390-case-integer-type-coercion-block-07.jsonl.gz), [block 8](third-round-1390-case-integer-type-coercion-block-08.jsonl.gz), [block 9](third-round-1390-case-integer-type-coercion-block-09.jsonl.gz).

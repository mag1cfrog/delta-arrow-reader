# Planning comparison for wide-physical-projection-expressions

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The candidate source is 0fe31e6aeee3715183eeeb5f42a072cc69791b77. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The wide Spark projection passes the physical target in both ANSI modes. All 182 native cells are within their A/A floors. No Spark control is slower beyond its floor. The two wide total cells are faster by 533,187.5 and 602,000 ns against floors of 285,427 and 374,853.75 ns. The existing Spark physical extension planner emits the verified scan columns in order and passes the same projection to the default physical optimizer. The median same-session physical gap to native-configured falls from 2,729,646.5 to 2,229,938.5 ns with ANSI off and from 2,784,479.5 to 2,241,312.5 ns with ANSI on. Both gaps remain open above their combined A/A floors of 292,219.25 and 349,375.25 ns.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/wide_400 | spark-off | physical_ns | 5,864,812.50 | 5,356,563.00 | -541,437.00 | 200,239.75 | faster |
| stress/wide_400 | spark-on | physical_ns | 5,907,521.00 | 5,376,521.00 | -570,187.50 | 257,395.75 | faster |

The comparison passes on the current staging product. The reviewed candidate is eligible for its product pull request.

[Protocol](../third_round_168/trials/wide-physical-projection-expressions.md), [binding](../third_round_168/trials/wide-physical-projection-expressions.json), [cells](third-round-1390-wide-physical-projection-expressions-cells.csv), [correctness proof](third-round-1390-wide-physical-projection-expressions-proof.json), [differential](third-round-1390-wide-physical-projection-expressions-differential.json), [power receipt](third-round-1390-wide-physical-projection-expressions-receipt.json).

The compressed samples are in [block 1](third-round-1390-wide-physical-projection-expressions-block-01.jsonl.gz), [block 2](third-round-1390-wide-physical-projection-expressions-block-02.jsonl.gz), [block 3](third-round-1390-wide-physical-projection-expressions-block-03.jsonl.gz), [block 4](third-round-1390-wide-physical-projection-expressions-block-04.jsonl.gz), [block 5](third-round-1390-wide-physical-projection-expressions-block-05.jsonl.gz), [block 6](third-round-1390-wide-physical-projection-expressions-block-06.jsonl.gz), [block 7](third-round-1390-wide-physical-projection-expressions-block-07.jsonl.gz), [block 8](third-round-1390-wide-physical-projection-expressions-block-08.jsonl.gz), [block 9](third-round-1390-wide-physical-projection-expressions-block-09.jsonl.gz).

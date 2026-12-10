# Planning comparison for wide-projection-schema

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The candidate source is b9bd6ef26d0614c7b7645b139248a9a06333a011. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The 400-column physical-planning target improved by a paired 2,632,708 ns against a 350,323 ns A/A floor with ANSI off and by 2,697,062 ns against 349,604 ns with ANSI on. The corresponding total-planning controls improved by 2,627,876 and 2,689,854 ns against 438,812.75 and 434,406.75 ns. All 182 native cells stayed within their floors, native executed results matched, and no Spark control was slower. The tested fork source is eligible for a separate product pull request.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/wide_400 | spark-off | physical_ns | 9,568,062.00 | 6,935,354.00 | -2,632,708.00 | 350,323.00 | faster |
| stress/wide_400 | spark-on | physical_ns | 9,588,104.00 | 6,989,062.50 | -2,697,062.00 | 349,604.00 | faster |

The comparison passes on the current staging product. The reviewed candidate is eligible for its product pull request.

[Protocol](../third_round_168/trials/wide-projection-schema.md), [binding](../third_round_168/trials/wide-projection-schema.json), [cells](third-round-1390-wide-projection-schema-cells.csv), [correctness proof](third-round-1390-wide-projection-schema-proof.json), [differential](third-round-1390-wide-projection-schema-differential.json), [power receipt](third-round-1390-wide-projection-schema-receipt.json).

Compressed samples by block: [1](third-round-1390-wide-projection-schema-block-01.jsonl.gz), [2](third-round-1390-wide-projection-schema-block-02.jsonl.gz), [3](third-round-1390-wide-projection-schema-block-03.jsonl.gz), [4](third-round-1390-wide-projection-schema-block-04.jsonl.gz), [5](third-round-1390-wide-projection-schema-block-05.jsonl.gz), [6](third-round-1390-wide-projection-schema-block-06.jsonl.gz), [7](third-round-1390-wide-projection-schema-block-07.jsonl.gz), [8](third-round-1390-wide-projection-schema-block-08.jsonl.gz), [9](third-round-1390-wide-projection-schema-block-09.jsonl.gz).

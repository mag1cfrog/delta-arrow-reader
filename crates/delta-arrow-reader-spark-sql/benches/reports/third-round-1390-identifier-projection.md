# Bare identifier projection, standalone retest

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The archived two-commit parser patch ends at c3e83a8933db4ccc010bb5d01f537b2c7121f979. The standalone reapplied source is 9f404ba1a4182a64cd1ad404e2e9ad7b6b395099. The focused parser differential covers 15 SQL inputs with bare identifiers, numeric words and other forms. Both builds passed 678 plan comparisons and all 120 executed result and scan configurations. The restricted parser still uses the original statement and projection productions.

## Apple Silicon, native macOS

Nine blocks yielded 632,448 observations from 4,608 processes. Mains power, High Power mode and an open lid held at both ends. No power transition occurred. Costs are ns per statement.

| Statement | Mode | Phase | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| paired/projection | spark-off | logical_ns | 65,437.00 | 51,270.50 | -15,792.00 | 3,218.50 | faster |
| paired/projection | spark-on | logical_ns | 63,229.00 | 51,042.00 | -17,083.00 | 9,562.50 | faster |

Both target modes improved beyond their floors. None of the other reported metrics was slower beyond its floor. This session establishes the isolated parser effect. The product candidate proceeds to a confirmation paired against current staging, which already includes the subquery-presence change.

[Protocol](../third_round_168/trials/identifier-projection.md), [binding](../third_round_168/trials/identifier-projection.json), [cells](third-round-1390-identifier-projection-cells.csv), [parser differential](third-round-1390-identifier-projection-differential.json), [trace and executed results](third-round-1390-identifier-projection-proof.json), [power receipt](third-round-1390-identifier-projection-receipt.json).

Compressed samples by block: [1](third-round-1390-identifier-projection-block-01.jsonl.gz), [2](third-round-1390-identifier-projection-block-02.jsonl.gz), [3](third-round-1390-identifier-projection-block-03.jsonl.gz), [4](third-round-1390-identifier-projection-block-04.jsonl.gz), [5](third-round-1390-identifier-projection-block-05.jsonl.gz), [6](third-round-1390-identifier-projection-block-06.jsonl.gz), [7](third-round-1390-identifier-projection-block-07.jsonl.gz), [8](third-round-1390-identifier-projection-block-08.jsonl.gz), [9](third-round-1390-identifier-projection-block-09.jsonl.gz).

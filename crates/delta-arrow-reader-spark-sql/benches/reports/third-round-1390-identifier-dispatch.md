# Bare identifier projection dispatch at the Spark frontend

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

Compared the current product 3f52ee48f1e7e0c60708d4aeed2854de430edb4a with 2a44223d972c6e590149860f7dd9fad21966633a. Both parser differential tests, 678 trace comparisons and 120 execution checks passed. Nine blocks retained 632,448 observations and recorded no power transition. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Raw decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| paired/projection | spark-off | logical_ns | 63,104.50 | 47,958.00 | -14,500.50 | 6,698.00 | faster |
| paired/projection | spark-on | logical_ns | 63,604.00 | 48,062.50 | -15,125.50 | 11,801.75 | faster |
| paired/correlated_scalar | spark-off | logical_ns | 136,729.00 | 135,229.00 | -313.50 | 18,333.25 | within floor |
| paired/correlated_scalar | spark-on | logical_ns | 97,646.00 | 96,541.50 | -646.00 | 6,864.75 | within floor |
| stress/case_200 | spark-off | logical_ns | 2,230,125.00 | 2,241,167.00 | 11,729.00 | 30,739.50 | within floor |
| stress/case_200 | spark-on | logical_ns | 2,230,104.00 | 2,247,313.00 | 15,042.00 | 53,208.25 | within floor |
| stress/in_1000 | spark-on | logical_ns | 560,875.00 | 585,750.00 | 17,333.50 | 13,364.25 | slower |

The projection target passed in both modes. CASE and correlated scalar logical costs are within the floor. The ANSI-on IN-1000 logical comparison crossed its floor. This input rejects the projection-only shape and uses ordinary Sail parsing. The source for ordinary parsing is unchanged, but its linked parse_statements routine still differs (915 versus 1,187 instructions). The slowdown stands. The next source check will isolate compilation of the restricted parser before considering another timed comparison.

[Protocol](../third_round_168/trials/identifier-dispatch.md), [cells](third-round-1390-identifier-dispatch-cells.csv), [proof](third-round-1390-identifier-dispatch-proof.json), [instruction comparison](third-round-1390-identifier-dispatch-scoped-layout.json.gz), [power receipt](third-round-1390-identifier-dispatch-receipt.json).

Compressed samples by block: [1](third-round-1390-identifier-dispatch-block-01.jsonl.gz), [2](third-round-1390-identifier-dispatch-block-02.jsonl.gz), [3](third-round-1390-identifier-dispatch-block-03.jsonl.gz), [4](third-round-1390-identifier-dispatch-block-04.jsonl.gz), [5](third-round-1390-identifier-dispatch-block-05.jsonl.gz), [6](third-round-1390-identifier-dispatch-block-06.jsonl.gz), [7](third-round-1390-identifier-dispatch-block-07.jsonl.gz), [8](third-round-1390-identifier-dispatch-block-08.jsonl.gz), [9](third-round-1390-identifier-dispatch-block-09.jsonl.gz).

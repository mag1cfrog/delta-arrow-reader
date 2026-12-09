# Bare identifier projection on current staging, first comparison

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

The compared releases are the subquery-presence product 3f52ee48f1e7e0c60708d4aeed2854de430edb4a and parser candidate 69ee0d72e9b3f08482f5a07687fc294d2593ae45. Both releases passed the 678 plan traces and 120 executed result and scan configurations. The focused parser test passed. Nine blocks retained 632,448 observations with no power transition. Costs below are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| paired/projection | spark-off | logical_ns | 63,334.00 | 47,895.50 | -14,584.00 | 10,697.75 |
| paired/projection | spark-on | logical_ns | 63,875.00 | 48,374.50 | -15,729.50 | 9,906.25 |
| paired/correlated_scalar | spark-on | logical_ns | 96,104.00 | 97,271.00 | 1,479.50 | 1,468.75 |

Both targets passed. The correlated scalar plan rejects the bare identifier form after seeing the dot following its first projection token. The initial candidate runs the new token check within the ordinary scoped parser entry before falling back. The linked scoped routine changes from 915 to 1,086 instructions and has different stack accesses. The slowdown stands. Rework the dispatch so the ordinary scoped lexer and parser can keep their original instructions.

[Protocol](../third_round_168/trials/identifier-current.md), [binding](../third_round_168/trials/identifier-current.json), [cells](third-round-1390-identifier-current-cells.csv), [proof](third-round-1390-identifier-current-proof.json), [power](third-round-1390-identifier-current-receipt.json), [instruction and state comparison](third-round-1390-identifier-current-correlated-control-layout.json.gz).

Compressed samples by block: [1](third-round-1390-identifier-current-block-01.jsonl.gz), [2](third-round-1390-identifier-current-block-02.jsonl.gz), [3](third-round-1390-identifier-current-block-03.jsonl.gz), [4](third-round-1390-identifier-current-block-04.jsonl.gz), [5](third-round-1390-identifier-current-block-05.jsonl.gz), [6](third-round-1390-identifier-current-block-06.jsonl.gz), [7](third-round-1390-identifier-current-block-07.jsonl.gz), [8](third-round-1390-identifier-current-block-08.jsonl.gz), [9](third-round-1390-identifier-current-block-09.jsonl.gz).

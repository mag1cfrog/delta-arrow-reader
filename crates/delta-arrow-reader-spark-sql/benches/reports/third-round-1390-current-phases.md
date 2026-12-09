# Planning cost accounting on the third-round baseline

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The session retained 632,448 timing observations in 4,608 completed processes. Both releases use af818a8681e3d3561a3b502351160c00824c5529. The power receipt records both endpoints and no transition. The observed release passed 678 pinned plan comparisons and 120 executed result, type and scan checks.

## Apple Silicon, native macOS

All costs below are ns per statement. The paired gap compares Spark with native-configured at the same count. The phase observer records disjoint deltas in the median-gap block. The table credits a phase only when it is above its own floor and the corresponding source or input shape is identified. All residual and ambiguous work stays in the open column.

| Statement | ANSI mode | Metric | Canonical gap | Floor | Observed gap | Accounted | Open |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| stress/wide_400 | spark-off | physical | 6,764,479.25 | 215,865.00 | 6,970,666.75 | 6,012,688.50 | 751,790.75 |
| stress/wide_400 | spark-on | physical | 6,772,208.50 | 193,739.50 | 6,918,343.75 | 5,960,271.00 | 811,937.50 |
| stress/case_200 | spark-off | total | 1,953,479.25 | 57,593.75 | 1,885,395.75 | 1,556,353.00 | 397,126.25 |
| stress/case_200 | spark-on | total | 1,961,677.00 | 125,364.75 | 1,897,197.50 | 1,561,792.00 | 399,885.00 |
| stress/wide_400 | spark-off | total | 7,052,896.25 | 288,552.25 | 7,263,645.75 | 6,038,281.75 | 1,014,614.50 |
| stress/wide_400 | spark-on | total | 7,048,062.25 | 264,010.50 | 7,138,344.00 | 5,942,271.50 | 1,105,790.75 |
| stress/case_200 | spark-off | logical | 1,155,552.00 | 22,156.25 | 1,136,750.50 | 35,719.00 | 1,119,833.00 |
| stress/case_200 | spark-off | physical | 802,177.25 | 56,927.00 | 748,646.00 | 802,177.25 | 0.00 |
| stress/case_200 | spark-on | logical | 1,154,333.25 | 42,063.25 | 1,138,073.00 | 35,124.50 | 1,119,208.75 |
| stress/case_200 | spark-on | physical | 803,958.25 | 96,281.25 | 759,281.25 | 803,958.25 | 0.00 |

Of the 154 historical native-reference metrics, 152 are slower in this session, 2 are within the floor and 0 are faster. The attributed portion reaches 90% in 15 of the slower metrics. The full table retains each phase, unsupported portion, historical gap and current floor. The additional two struct_access metrics against the previous release use a separate comparison later in the round.

[Full accounting and matrix](third-round-1390-current-phases.json), [result and trace proof](third-round-1390-current-phases-proof.json), [power receipt](third-round-1390-current-phases-receipt.json), [stage inputs](third-round-1390-planning-inputs.md).

Raw compressed samples by block: [1](third-round-1390-current-phases-block-01.jsonl.gz), [2](third-round-1390-current-phases-block-02.jsonl.gz), [3](third-round-1390-current-phases-block-03.jsonl.gz), [4](third-round-1390-current-phases-block-04.jsonl.gz), [5](third-round-1390-current-phases-block-05.jsonl.gz), [6](third-round-1390-current-phases-block-06.jsonl.gz), [7](third-round-1390-current-phases-block-07.jsonl.gz), [8](third-round-1390-current-phases-block-08.jsonl.gz), [9](third-round-1390-current-phases-block-09.jsonl.gz).

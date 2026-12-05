# Window APPROX_COUNT_DISTINCT

Apple M2 Max, Mac14,6, 32 GiB, native macOS 26.7.3 (25G342).

The original Spark SQL partitions by grp, orders by id, and counts approximate distinct i values over the current row and its four predecessors. The native reference casts the same aggregate result to BIGINT. The comparison uses 70a77d2d and the product at staging 9209ca85 (last product change 5edfc7e1).

## Apple Silicon, native macOS - full input

Both ANSI modes returned the same million (Int64, Int64) rows as the frozen closing proof on both releases. The row-export digests on all four executions match the frozen digest. All comparisons below use the median paired difference in query minus projection ns/input row.

| Configuration | Baseline | Staging | Paired change | A/A floor | Decision |
|---|---:|---:|---:|---:|---|
| spark-off | 30625.048 | 30586.753 | -37.318 | 932.432 | within floor |
| spark-on | 30614.679 | 30592.424 | -20.048 | 480.189 | within floor |

[Full-input protocol](../second_round_168/1695-window-spark.md), [648 raw samples](second-round-1695-window-spark-samples.jsonl.gz), and [row proofs, arms and power receipts](second-round-1695-window-spark-evidence.json.gz).

## Why the earlier case reached its deadline

The [original closing archive](closing-168-macos-recovery-02-sweep.jsonl.gz) retained two native executions of 1,000,000 rows in block 1, shard 26. They took 30.527 and 30.706 seconds. Their plain projections took 48,500 and 99,417 ns. The 120-second timer in measure-set covers a warmup and all query/projection pairs for one case. The outer shard process completed; the case exceeded its own bound before its last sample. The old sweep then suppressed both Spark modes for this case.

All three [physical plans](functions-1391-plans.tar.gz) sort and run BoundedWindowAggExec. Spark adds a COALESCE after the result cast. The plans specify different default NULL ordering for id, which is non-null throughout the fixture. The [sliding window](../../vendor/dependencies/datafusion-physical-expr/src/window/sliding_aggregate.rs) gets a [numeric HyperLogLog accumulator](../../vendor/dependencies/datafusion-functions-aggregate/src/approx_distinct.rs). Once the frame head moves, the accumulator cannot retract the expired value. The executor creates a new accumulator and replays up to five rows. For every output, including growing frames at each group start, the [estimator](../../vendor/dependencies/datafusion-functions-aggregate/src/hyperloglog.rs) scans its 16,384 registers to build a histogram. A million outputs require 16,384,000,000 register visits for histogram evaluation alone. This work occurs in both SQL paths. The sliding-window, accumulator and estimator source files are byte-identical at both product revisions, as is the Spark window registration function. The visit count follows from the loop and output count; the archive measures the whole query.

## Apple Silicon, native macOS - 32,768 input rows

The reduced fixture contains the first four complete input batches. Rows are the consecutive numeric ids 0 through 32,767, so every retained id keeps all its earlier rows in its own partition. All six row exports agreed with the selected rows of the verified full reference. Native and both Spark configurations completed the original 120-second process bound at this size.

| Configuration | Baseline | Staging | Paired change | A/A floor | Decision |
|---|---:|---:|---:|---:|---|
| native | 30748.693 | 30743.360 | -2.266 | 287.583 | within floor |
| spark-off | 30776.958 | 30776.835 | -20.162 | 101.426 | within floor |
| spark-on | 30756.084 | 30753.270 | +2.683 | 349.580 | within floor |

| Current configuration | Paired difference to native (ns/row) | Native floor | Decision |
|---|---:|---:|---|
| spark-off | +35.544 | 287.583 | within floor |
| spark-on | +9.911 | 287.583 | within floor |

[Prefix protocol](../second_round_168/1695-window-prefix.md), [972 raw samples](second-round-1695-window-prefix-samples.jsonl.gz), and [complete row receipts, physical plans, arms and power records](second-round-1695-window-prefix-evidence.json.gz).

Both sessions used nine alternating blocks and the staging A/A floor. The power receipts cover each session from start to finish on mains with the lid open. No product file changed.

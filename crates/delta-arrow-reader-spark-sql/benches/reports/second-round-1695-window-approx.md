# Window APPROX_COUNT_DISTINCT

Apple M2 Max, Mac14,6, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS - 1,000,000 rows

Each build produced the same million (Int64, Int64) rows in both ANSI
modes as the committed closing reference. All nine blocks completed on
mains with the lid open. The table gives incremental ns per input row.

| Configuration | Baseline | Staging | Paired change | A/A floor | Decision |
|---|---:|---:|---:|---:|---|
| Spark ANSI off | 30,625.048 | 30,586.753 | -37.318 | 932.432 | Within floor |
| Spark ANSI on | 30,614.679 | 30,592.424 | -20.048 | 480.189 | Within floor |

[Full-input protocol](../second_round_168/1695-window-spark.md),
[648 raw samples](second-round-1695-window-spark-samples.jsonl.gz), and
[proofs, block medians and power record](second-round-1695-window-spark-evidence.json.gz).

The smaller-input protocol uses the first 32,768 original rows and covers
native and both Spark configurations.

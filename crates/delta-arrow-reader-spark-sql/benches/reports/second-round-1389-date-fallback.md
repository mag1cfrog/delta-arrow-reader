# Unpadded DATE cast on SF1

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Both releases produced the committed Int64, Int32 and Date32 columns for all 6,001,215 rows in native and both Spark ANSI modes. The full Arrow comparisons also checked schema, partitions, source file count and bytes. Each statement reads the same frozen SF1 snapshot.

## Apple Silicon, native macOS - ordinary statement time

| Configuration | Spark ns/statement | Native ns/statement | Paired gap ns | Native A/A floor ns | Decision |
| --- | --- | --- | --- | --- | --- |
| spark-off | 342,656,604.5 | 324,901,062 | 16,205,416 | 13,126,833 | slower |
| spark-on | 340,950,312.5 | 324,901,062 | 14,389,604 | 13,126,833 | slower |

The paired gap uses nine block differences. The Spark and native columns give the medians of their block midpoints.

## Apple Silicon, native macOS - executed routines

| Configuration | Routine | ns/visited row | A/A floor |
| --- | --- | --- | --- |
| native | NativeDateCast | 11.927 | 0.609 |
| spark-off | SparkDate | 15.406 | 0.378 |
| spark-off | ArgumentFields | 0.059 | 0.011 |
| spark-off | EmptyClock | 0.003 | 0 |
| spark-on | SparkDate | 15.394 | 0.371 |
| spark-on | ArgumentFields | 0.059 | 0.008 |
| spark-on | EmptyClock | 0.003 | 0 |

## Apple Silicon, native macOS - replay on actual Spark batches

| Configuration | Comparison | Current ns/row | Alternative ns/row | Paired change | A/A floor | Decision |
| --- | --- | --- | --- | --- | --- | --- |
| spark-off | row-parser | 15.127 | 13.092 | -2.11 | 0.337 | faster |
| spark-off | repeated-date | 15.127 | 4.793 | -10.405 | 0.337 | faster |
| spark-off | output-validity | 2.449 | 0.131 | -2.318 | 0.071 | faster |
| spark-off | date-epoch | 5.839 | 1.073 | -4.777 | 0.133 | faster |
| spark-on | row-parser | 15.128 | 13.022 | -2.098 | 0.351 | faster |
| spark-on | repeated-date | 15.128 | 4.79 | -10.379 | 0.351 | faster |
| spark-on | output-validity | 2.447 | 0.131 | -2.314 | 0.08 | faster |
| spark-on | date-epoch | 5.838 | 1.072 | -4.77 | 0.158 | faster |

The observed release replayed every sixteenth batch and checked all results against the original output. Exact repeat hits as a fraction of all replayed rows were spark-off 98.96%, spark-on 98.96%. The row-parser comparison covers the exact SF1 dates. Earlier rounds tested Arrow shape guards and direct extraction. The raw parent clocks include the replay, and the stage table provides the projection and scalar totals after subtracting diagnostic time.

## Disposition

The preregistered rule identifies 3 new causes. Test each in a separate statement-level comparison, in this order.

- Reuse an exact repeated date within its batch.
- Reuse the input validity when every non-null date converts.
- Convert a validated calendar date directly to its epoch day.

[Protocol](../second_round_168/1389-date-fallback.md), [full result checks](second-round-1389-date-fallback-proof.json.gz), [statement gaps](second-round-1389-date-fallback-gaps.csv), [stage costs](second-round-1389-date-fallback-stages.csv), [paired replays](second-round-1389-date-fallback-components.csv), [power and session record](second-round-1389-date-fallback-session.json.gz), [compressed raw samples](second-round-1389-date-fallback-samples.jsonl.gz).

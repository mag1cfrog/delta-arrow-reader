# Native INLINE streaming filter

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

All six full typed comparisons agreed with the 937,500-row reference. All costs use one million input rows as the denominator. The streaming clock includes evaluation of the predicate, projection, filtering and coalescer insertion. The Arrow filter clock is nested inside it.

## Apple Silicon, native macOS

| Mode | Routine | Cost, ns per input row | A/A floor | Calls |
| --- | --- | ---: | ---: | ---: |
| native | NativeFilter | 1.6178 | 0.0178 | 123 |
| native | NativeFilterRows | 1.5774 | 0.0172 | 123 |
| native | EmptyClock | 0.0021 | 0.0002 | 123 |
| spark-off | FilterSetup | 0.2117 | 0.0011 | 123 |
| spark-off | FilterColumns | 1.3660 | 0.0271 | 246 |
| spark-off | Offsets | 0.3899 | 0.0020 | 123 |
| spark-off | EmptyClock | 0.0066 | 0.0002 | 369 |
| spark-on | FilterSetup | 0.2115 | 0.0063 | 123 |
| spark-on | FilterColumns | 1.3664 | 0.0666 | 246 |
| spark-on | Offsets | 0.3898 | 0.0102 | 123 |
| spark-on | EmptyClock | 0.0066 | 0.0004 | 369 |

The native reference filters the projected id and value columns. Both Spark arms filter two BIGINT columns after checking the offsets. These operations return different source buffers but select the same frozen rows. The first attribution measures unit-step validation separately. The streaming comparison does not identify a further avoidable filtering pass.

The session completed all 108 processes and 972 samples on mains with the lid open. See the [schedule](../second_round_168/1411-group-a-filter.md), [phase medians](second-round-1411-group-a-filter-phases.csv), [elapsed times](second-round-1411-group-a-filter-elapsed.csv), [within-session gaps](second-round-1411-group-a-filter-gaps.csv), [result checks](second-round-1411-group-a-filter-proof.json.gz), [power record](second-round-1411-group-a-filter-session.json.gz), [raw samples](second-round-1411-group-a-filter-samples.jsonl.gz).

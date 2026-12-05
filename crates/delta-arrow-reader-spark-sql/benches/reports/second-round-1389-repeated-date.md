# SF1 DATE comparison for repeated date

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Both releases matched all 18 full exports in schema, executed types, partitions, source files, bytes and decoded results. Each query produced 6,001,215 rows. The session completed all nine blocks on mains with the lid open.

## Apple Silicon, native macOS - milliseconds per statement

| Statement | Configuration | Before | After | Paired change | Floor | Timing decision | After minus native | Native floor |
| --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| date_fallback | native | 322.189 | 323.417 | 1.003 | 5.469 | within floor | 0.000 | 5.469 |
| date_fallback | spark-off | 339.214 | 303.392 | -34.388 | 3.984 | faster | -20.026 | 5.469 |
| date_fallback | spark-on | 340.418 | 303.193 | -36.411 | 3.932 | faster | -20.646 | 5.469 |
| cast_date | native | 212.279 | 212.334 | -0.084 | 1.955 | within floor | 0.000 | 1.955 |
| cast_date | spark-off | 210.675 | 211.210 | 0.665 | 1.487 | within floor | -1.565 | 1.955 |
| cast_date | spark-on | 210.363 | 210.611 | 0.203 | 1.146 | within floor | -1.162 | 1.955 |
| cast_strings | native | 847.504 | 844.151 | -3.531 | 6.145 | within floor | 0.000 | 6.145 |
| cast_strings | spark-off | 844.311 | 844.129 | 0.144 | 14.882 | within floor | 0.156 | 6.145 |
| cast_strings | spark-on | 844.590 | 843.762 | -0.747 | 9.052 | within floor | -0.211 | 6.145 |

Before and after give the median of nine process medians. Changes and native gaps use within-block differences. A difference within its floor is not resolvable on Apple Silicon.

## Decision

The candidate meets the merge rule. Both ANSI modes reached the native floor or ran faster than native.

[Attribution](second-round-1389-date-fallback.md), [protocol](../second_round_168/1389-repeated-date.md), [full result checks](second-round-1389-repeated-date-proof.json.gz), [cell medians and floors](second-round-1389-repeated-date-cells.csv), [session record](second-round-1389-repeated-date-session.json.gz), [raw samples](second-round-1389-repeated-date-samples.jsonl.gz).

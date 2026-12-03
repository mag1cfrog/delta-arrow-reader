# A presence state for the hidden grouping count

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The Spark planner selects a private presence aggregate for mixed grouping sets without a visible aggregate or HAVING. A group needs one valid input to pass the existing filter.

The two release binaries matched 24 of 24 full row and executed-type references. Each check read one million input rows. The grouped differential compares flags with the sign of a count. It covers fully filtered synthesized rows, NULL values, partial emission, overlapping partitions and a zero partial after a positive one. Review checked that the shortcut requires every current group to have been marked. Adding a new group or emitting a missing group updates that condition.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| aggregate.aggregate.grouping.having_true | native | control | 14.967 | 14.959 | -0.007 | 0.134 | within floor |
| aggregate.aggregate.grouping.having_true | off | control | 17.349 | 17.343 | -0.006 | 0.025 | within floor |
| aggregate.aggregate.grouping.having_true | on | control | 17.355 | 17.356 | -0.003 | 0.538 | within floor |
| aggregate.aggregate.grouping | native | control | 14.967 | 14.959 | -0.012 | 0.031 | within floor |
| aggregate.aggregate.grouping | off | target | 17.349 | 15.037 | -2.312 | 0.421 | faster |
| aggregate.aggregate.grouping | on | target | 17.353 | 15.036 | -2.314 | 0.068 | faster |
| aggregate.aggregate.grouping_id.having_true | native | control | 14.966 | 14.968 | 0.005 | 0.024 | within floor |
| aggregate.aggregate.grouping_id.having_true | off | control | 17.349 | 17.359 | 0.017 | 0.027 | within floor |
| aggregate.aggregate.grouping_id.having_true | on | control | 17.345 | 17.342 | -0.005 | 0.143 | within floor |
| aggregate.aggregate.grouping_id | native | control | 14.957 | 14.963 | 0.003 | 0.258 | within floor |
| aggregate.aggregate.grouping_id | off | target | 17.350 | 15.039 | -2.311 | 0.026 | faster |
| aggregate.aggregate.grouping_id | on | target | 17.348 | 15.054 | -2.297 | 0.019 | faster |

## Decision

The candidate meets the merge rule.

Baseline `5ac37b0def2eaade3451084c78f397f7d86033d0`. Candidate `8defadaa2608637c791d9a04fbed4b8fbb72de56`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 3,888 samples from 432 processes.

See the [preregistered protocol](../second_round_168/1413-grouping-presence.md), [cell medians and native gaps](second-round-1413-grouping-presence-cells.csv), [typed results](second-round-1413-grouping-presence-proof.json.gz), [power record](second-round-1413-grouping-presence-session.json.gz), [raw samples](second-round-1413-grouping-presence-samples.jsonl.gz).

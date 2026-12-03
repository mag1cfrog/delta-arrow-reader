# Fully valid selected INT endpoints

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

When an earlier endpoint drops rows, the candidate retains the selected row indices if every selected INT in the next endpoint is valid.

The two release binaries matched 30 of 30 full row and executed-type references. Each check read one million input rows. The differential compares all resulting arrays and selected row positions with the existing evaluator. It includes sliced inputs, a later NULL, zero selected rows, a suppressed divide-by-zero on an inactive row and a reachable evaluation failure. Review checked that each remaining lambda is evaluated once on its original selection and that a later NULL still narrows all preceding arrays together.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| flatten | native | control | 0.893 | 0.895 | 0.007 | 0.014 | within floor |
| flatten | off | control | 1.550 | 1.546 | 0.002 | 0.012 | within floor |
| flatten | on | control | 1.557 | 1.546 | -0.004 | 0.012 | within floor |
| sequence.bigint | native | control | 8.604 | 8.604 | 0.013 | 0.097 | within floor |
| sequence.bigint | off | control | 26.417 | 26.495 | 0.057 | 0.302 | within floor |
| sequence.bigint | on | control | 26.648 | 26.704 | 0.025 | 0.263 | within floor |
| sequence.descending | native | control | 10.340 | 10.339 | 0.014 | 0.158 | within floor |
| sequence.descending | off | target | 20.011 | 19.261 | -0.730 | 0.242 | faster |
| sequence.descending | on | target | 20.242 | 19.562 | -0.669 | 0.463 | faster |
| sequence.nonnull | native | control | 11.625 | 11.694 | -0.019 | 0.280 | within floor |
| sequence.nonnull | off | control | 10.580 | 10.576 | 0.024 | 0.101 | within floor |
| sequence.nonnull | on | control | 10.760 | 10.775 | 0.007 | 0.116 | within floor |
| sequence | native | control | 9.894 | 9.862 | -0.032 | 0.179 | within floor |
| sequence | off | target | 20.023 | 19.035 | -1.021 | 0.142 | faster |
| sequence | on | target | 20.254 | 19.261 | -0.981 | 0.311 | faster |

## Decision

The candidate meets the merge rule.

Baseline `9ff36131049c94a2a09d5e441b93da1e86cb7c93`. Candidate `f6cc71c997b6ef69c4f60fd0fa37ba021175ceca`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 4,860 samples from 540 processes.

See the [preregistered protocol](../second_round_168/1410-valid-endpoint.md), [cell medians and native gaps](second-round-1410-valid-endpoint-cells.csv), [typed results](second-round-1410-valid-endpoint-proof.json.gz), [power record](second-round-1410-valid-endpoint-session.json.gz), [raw samples](second-round-1410-valid-endpoint-samples.jsonl.gz).

# Restoring compact INT sequence rows

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The candidate rebuilds the list offsets and parent validity, sharing the INT child values that are already in row order.

The two release binaries matched 30 of 30 full row and executed-type references. Each check read one million input rows. The direct differential compared the general take with the candidate on sliced lists, empty results, NULLs, reordered or duplicate indices and an out-of-range error. Review traced the general fallback for other element types and irregular selections, and checked that leading and trailing missing rows repeat the adjacent offset.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| flatten | native | control | 0.893 | 0.895 | 0.002 | 0.082 | within floor |
| flatten | off | control | 1.564 | 1.545 | -0.009 | 0.103 | within floor |
| flatten | on | control | 1.553 | 1.554 | -0.002 | 0.051 | within floor |
| sequence.bigint | native | control | 8.655 | 8.595 | -0.035 | 0.222 | within floor |
| sequence.bigint | off | control | 26.421 | 26.689 | 0.331 | 0.499 | within floor |
| sequence.bigint | on | control | 26.570 | 26.917 | 0.338 | 0.221 | slower |
| sequence.descending | native | control | 10.346 | 10.351 | -0.037 | 0.218 | within floor |
| sequence.descending | off | target | 19.996 | 14.357 | -5.655 | 0.525 | faster |
| sequence.descending | on | target | 20.197 | 14.618 | -5.552 | 0.722 | faster |
| sequence.nonnull | native | control | 11.629 | 11.677 | 0.059 | 0.567 | within floor |
| sequence.nonnull | off | control | 10.635 | 10.604 | -0.031 | 0.448 | within floor |
| sequence.nonnull | on | control | 10.840 | 10.774 | -0.042 | 0.310 | within floor |
| sequence | native | control | 9.911 | 9.854 | -0.037 | 0.390 | within floor |
| sequence | off | target | 20.079 | 14.357 | -5.726 | 0.422 | faster |
| sequence | on | target | 20.448 | 14.598 | -5.627 | 0.499 | faster |

## Decision

scalar.array.sequence.bigint/spark-on. The executed dispatcher changes from 1213 to 1040 instructions. The BIGINT branch now calls the new list guard before the general scatter. Its timing gate stands. The SparkSequenceLazy and HigherOrderFunctionExpr state records match, including their 136-byte and 96-byte sizes and 8-byte alignment. [Instruction and state comparison](second-round-1410-int-scatter-layout.json.gz).

Hold the candidate on `perf/1410-int-list-scatter`. The comparison misses the merge rule.

Baseline `9ff36131049c94a2a09d5e441b93da1e86cb7c93`. Candidate `bf8c8e76f7cee6b82a9ca80c779b8bdffe40384d`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 4,860 samples from 540 processes.

See the [preregistered protocol](../second_round_168/1410-int-scatter.md), [cell medians and native gaps](second-round-1410-int-scatter-cells.csv), [typed results](second-round-1410-int-scatter-proof.json.gz), [power record](second-round-1410-int-scatter-session.json.gz), [raw samples](second-round-1410-int-scatter-samples.jsonl.gz).

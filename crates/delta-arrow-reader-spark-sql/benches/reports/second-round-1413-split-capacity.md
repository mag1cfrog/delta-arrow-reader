# Literal SPLIT reserves space in the child builder

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

On scalar literal delimiters, the visible byte span estimates the data capacity and the valid row count estimates the number of offsets. A fixed upper bound limits both reservations.

The two release binaries matched 16 of 16 full row and executed-type references. Each check read one million input rows. The splitting loop and Arrow list construction stay in place. The scalar delimiter test compares complete arrays against the existing regex path on a slice, including NULLs, Unicode, empty pieces and positive, zero and negative limits. Column patterns and unsupported storage retain their existing tests.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| map.str_to_map | off | control | 205.451 | 206.127 | 0.563 | 3.422 | within floor |
| map.str_to_map | on | control | 205.382 | 205.430 | 1.351 | 2.466 | within floor |
| string.split.regex_equivalent | native | control | 24.102 | 24.114 | 0.067 | 0.646 | within floor |
| string.split.regex_equivalent | off | control | 106.976 | 107.725 | 0.706 | 2.617 | within floor |
| string.split.regex_equivalent | on | control | 106.948 | 107.552 | 0.644 | 0.341 | slower |
| string.split | native | control | 24.110 | 24.096 | 0.026 | 0.720 | within floor |
| string.split | off | target | 25.774 | 28.369 | 2.596 | 0.230 | slower |
| string.split | on | target | 25.844 | 28.024 | 2.261 | 0.362 | slower |

## Decision

scalar.string.split.regex_equivalent/spark-on. The common split kernel changes from 3,051 to 3,271 instructions. Before its first branch, its local stack reservation changes from 704 to 800 bytes. The regex control executes this instruction, so its timing gate stands. [Instruction and state comparison](second-round-1413-split-capacity-layout.json.gz).

Hold the candidate on `perf/1413-split-child-capacity`. The comparison misses the merge rule.

Baseline `8defadaa2608637c791d9a04fbed4b8fbb72de56`. Candidate `8769fb0b29e31ef5ccf546d9fde40e8882a45a13`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 2,592 samples from 288 processes.

See the [preregistered protocol](../second_round_168/1413-split-capacity.md), [cell medians and native gaps](second-round-1413-split-capacity-cells.csv), [typed results](second-round-1413-split-capacity-proof.json.gz), [power record](second-round-1413-split-capacity-session.json.gz), [raw samples](second-round-1413-split-capacity-samples.jsonl.gz).

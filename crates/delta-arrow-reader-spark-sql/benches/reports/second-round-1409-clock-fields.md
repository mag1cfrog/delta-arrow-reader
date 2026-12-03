# Direct decode of checked TIME fields

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The default string parser decodes ordinary eight-byte clocks directly to microseconds. Every input outside its ASCII shape and field bounds goes to the original Arrow and Chrono path.

The two release binaries matched 36 of 36 full row and executed-type references. Each check read one million input rows. Review checked every digit range, the hour bound, microsecond arithmetic, leap seconds and the first error. A direct differential compares the original and new parsers including errors. Existing tests cover every whole second, all three string representations, NULLs, alternate formats and both strict and tolerant failures.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| conversion.time.fraction | native | control | 7.816 | 7.820 | 0.008 | 0.141 | within floor |
| conversion.time.fraction | off | control | 92.578 | 90.223 | -2.198 | 1.563 | faster |
| conversion.time.fraction | on | control | 92.843 | 90.562 | -2.237 | 2.316 | within floor |
| conversion.time | native | control | 7.805 | 7.815 | 0.011 | 0.174 | within floor |
| conversion.time | off | target | 12.127 | 7.687 | -4.449 | 0.083 | faster |
| conversion.time | on | target | 12.135 | 7.650 | -4.504 | 0.031 | faster |
| datetime.to_time.fraction | native | control | 70.207 | 68.855 | -2.163 | 1.760 | faster |
| datetime.to_time.fraction | off | control | 92.776 | 90.202 | -2.198 | 1.851 | faster |
| datetime.to_time.fraction | on | control | 92.736 | 90.487 | -2.086 | 0.916 | faster |
| datetime.to_time | native | control | 70.419 | 68.891 | -2.152 | 1.251 | faster |
| datetime.to_time | off | target | 12.139 | 7.662 | -4.495 | 0.028 | faster |
| datetime.to_time | on | target | 12.129 | 7.683 | -4.478 | 0.155 | faster |
| datetime.try_to_time.fraction | native | control | 70.644 | 68.372 | -2.353 | 2.995 | within floor |
| datetime.try_to_time.fraction | off | control | 91.972 | 90.045 | -2.325 | 1.426 | faster |
| datetime.try_to_time.fraction | on | control | 92.786 | 90.387 | -2.000 | 1.646 | faster |
| datetime.try_to_time | native | control | 70.810 | 68.674 | -2.377 | 1.435 | faster |
| datetime.try_to_time | off | target | 12.138 | 7.658 | -4.490 | 0.060 | faster |
| datetime.try_to_time | on | target | 12.132 | 7.659 | -4.472 | 0.626 | faster |

## Decision

The candidate meets the merge rule.

Baseline `8defadaa2608637c791d9a04fbed4b8fbb72de56`. Candidate `1603578ef853fafb0ba5932532c25751febe1a4d`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 5,832 samples from 648 processes.

See the [preregistered protocol](../second_round_168/1409-clock-fields.md), [cell medians and native gaps](second-round-1409-clock-fields-cells.csv), [typed results](second-round-1409-clock-fields-proof.json.gz), [power record](second-round-1409-clock-fields-session.json.gz), [raw samples](second-round-1409-clock-fields-samples.jsonl.gz).

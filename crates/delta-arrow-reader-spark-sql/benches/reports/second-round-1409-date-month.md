# Batch-local month reuse for Utf8 DATE

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Unformatted Utf8 arrays can reuse the calendar conversion for dates in the first validated month. Other rows still call SparkDate::string_to_date32 in input order.

The two release binaries matched 42 of 42 full row and executed-type references. Each check read one million input rows. Review checked strict ASCII digits, exact prefix and length, leap-year month bounds and the Date32 day offset. The anchor parser cannot raise a row error or change the first error. Sliced batches with NULLs, heterogeneous months, invalid days, nonpadded text and year zero are compared with the original row parser in both error modes. Utf8View, LargeUtf8, formatted and scalar dispatch keep their existing code.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| conversion.date.mixed_month | native | control | 12.906 | 12.886 | 0.015 | 0.091 | within floor |
| conversion.date.mixed_month | off | control | 82.985 | 77.408 | -5.578 | 3.113 | faster |
| conversion.date.mixed_month | on | control | 82.891 | 77.430 | -5.454 | 0.319 | faster |
| conversion.date.unpadded | native | control | 12.921 | 12.877 | -0.042 | 0.166 | within floor |
| conversion.date.unpadded | off | control | 45.438 | 45.576 | 0.137 | 3.895 | within floor |
| conversion.date.unpadded | on | control | 45.349 | 45.618 | 0.230 | 4.085 | within floor |
| conversion.date | native | control | 12.850 | 12.862 | 0.027 | 0.182 | within floor |
| conversion.date | off | target | 16.459 | 5.209 | -11.219 | 0.253 | faster |
| conversion.date | on | target | 16.439 | 5.211 | -11.224 | 3.601 | faster |
| datetime.to_date.unpadded | native | control | 12.877 | 12.897 | 0.009 | 0.180 | within floor |
| datetime.to_date.unpadded | off | control | 45.438 | 45.631 | 0.203 | 0.153 | slower |
| datetime.to_date.unpadded | on | control | 45.361 | 45.682 | 0.250 | 4.294 | within floor |
| datetime.to_date | native | control | 12.871 | 12.915 | 0.020 | 0.078 | within floor |
| datetime.to_date | off | target | 16.436 | 5.180 | -11.240 | 3.879 | faster |
| datetime.to_date | on | target | 16.456 | 5.187 | -11.270 | 0.246 | faster |
| datetime.try_to_date.unpadded | native | control | 13.345 | 13.272 | -0.098 | 0.204 | within floor |
| datetime.try_to_date.unpadded | off | control | 45.380 | 45.629 | 0.229 | 4.106 | within floor |
| datetime.try_to_date.unpadded | on | control | 45.382 | 45.603 | 0.192 | 0.516 | within floor |
| datetime.try_to_date | native | control | 13.338 | 13.331 | -0.022 | 0.189 | within floor |
| datetime.try_to_date | off | target | 16.440 | 5.196 | -11.246 | 0.245 | faster |
| datetime.try_to_date | on | target | 16.422 | 5.185 | -11.237 | 0.211 | faster |

## Decision

scalar.datetime.to_date.unpadded/spark-off. The SparkDate evaluator changes from 1,444 to 1,573 instructions. Before its first branch, its local stack reservation changes from 1232 to 1392 bytes. The unpadded TO_DATE control executes this instruction, so its timing gate stands. [Instruction and state comparison](second-round-1409-date-month-layout.json.gz).

Hold the candidate on `perf/1409-utf8-date-month`. The comparison misses the merge rule.

Baseline `1603578ef853fafb0ba5932532c25751febe1a4d`. Candidate `a0904f767b493d9931500e0ab6e95929315e544e`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 6,804 samples from 756 processes.

See the [preregistered protocol](../second_round_168/1409-date-month.md), [cell medians and native gaps](second-round-1409-date-month-cells.csv), [typed results](second-round-1409-date-month-proof.json.gz), [power record](second-round-1409-date-month-session.json.gz), [raw samples](second-round-1409-date-month-samples.jsonl.gz).

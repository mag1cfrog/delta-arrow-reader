# Eager output proof reversal on the closing product

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The candidate restores convert_tz_inner from the product before #1771 while preserving all existing tests and the other production changes.

The two release binaries matched 90 of 90 full row and executed-type references. Each check read one million input rows. The restored function was checked byte for byte against f613df55. The singleton differential, both SQL timezone suites and the forty-five timing cells also cover the previously improved fixed-offset and Los Angeles paths.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| conversion.time | native | control | 7.836 | 7.953 | 0.027 | 0.390 | within floor |
| conversion.time | off | control | 7.691 | 7.758 | 0.077 | 0.242 | within floor |
| conversion.time | on | control | 7.686 | 7.782 | 0.084 | 0.303 | within floor |
| datetime.convert_timezone.los_angeles | off | control | 3.776 | 3.773 | -0.005 | 0.134 | within floor |
| datetime.convert_timezone.los_angeles | on | control | 3.785 | 3.769 | -0.005 | 0.092 | within floor |
| datetime.convert_timezone.offset | off | control | 3.283 | 3.288 | 0.012 | 0.186 | within floor |
| datetime.convert_timezone.offset | on | control | 3.301 | 3.282 | -0.014 | 0.280 | within floor |
| datetime.convert_timezone | native | control | 0.073 | 0.073 | 0.000 | 0.004 | within floor |
| datetime.convert_timezone | off | control | 0.155 | 0.157 | 0.002 | 0.006 | within floor |
| datetime.convert_timezone | on | control | 0.154 | 0.156 | 0.000 | 0.014 | within floor |
| datetime.from_unixtime | native | control | 198.014 | 197.150 | -0.707 | 6.641 | within floor |
| datetime.from_unixtime | off | control | 121.249 | 121.072 | 0.144 | 3.283 | within floor |
| datetime.from_unixtime | on | control | 121.031 | 121.652 | 0.517 | 3.408 | within floor |
| datetime.from_utc_timestamp.los_angeles | off | control | 1.126 | 1.442 | 0.319 | 0.033 | slower |
| datetime.from_utc_timestamp.los_angeles | on | control | 1.127 | 1.440 | 0.313 | 0.047 | slower |
| datetime.from_utc_timestamp.offset | off | control | 0.764 | 1.138 | 0.373 | 0.046 | slower |
| datetime.from_utc_timestamp.offset | on | control | 0.748 | 1.129 | 0.396 | 0.025 | slower |
| datetime.from_utc_timestamp | native | control | 0.048 | 0.047 | 0.000 | 0.004 | within floor |
| datetime.from_utc_timestamp | off | control | 0.580 | 0.570 | -0.005 | 0.019 | within floor |
| datetime.from_utc_timestamp | on | control | 0.577 | 0.571 | -0.005 | 0.027 | within floor |
| datetime.make_time | native | control | 2.892 | 2.890 | 0.002 | 0.071 | within floor |
| datetime.make_time | off | control | 2.486 | 2.494 | 0.011 | 0.061 | within floor |
| datetime.make_time | on | control | 2.499 | 2.499 | 0.000 | 0.135 | within floor |
| datetime.timezone_projection_proof | native | control | -0.000 | -0.000 | -0.000 | 0.000 | within floor |
| datetime.timezone_projection_proof | off | control | -0.000 | -0.000 | 0.001 | 0.001 | within floor |
| datetime.timezone_projection_proof | on | control | -0.000 | -0.000 | 0.000 | 0.001 | within floor |
| datetime.to_time | native | control | 69.142 | 68.820 | 0.123 | 1.357 | within floor |
| datetime.to_time | off | control | 7.667 | 7.741 | 0.071 | 0.307 | within floor |
| datetime.to_time | on | control | 7.670 | 7.756 | 0.081 | 0.092 | within floor |
| datetime.to_unix_timestamp | native | control | 22.723 | 22.646 | -0.077 | 0.619 | within floor |
| datetime.to_unix_timestamp | off | control | 12.875 | 12.933 | 0.020 | 0.283 | within floor |
| datetime.to_unix_timestamp | on | control | 12.849 | 12.723 | -0.105 | 0.175 | within floor |
| datetime.to_utc_timestamp.los_angeles | off | control | 1.123 | 1.432 | 0.311 | 0.248 | slower |
| datetime.to_utc_timestamp.los_angeles | on | control | 1.124 | 1.440 | 0.315 | 0.091 | slower |
| datetime.to_utc_timestamp.offset | off | control | 0.750 | 1.129 | 0.383 | 0.027 | slower |
| datetime.to_utc_timestamp.offset | on | control | 0.762 | 1.128 | 0.368 | 0.033 | slower |
| datetime.to_utc_timestamp | native | control | 0.048 | 0.047 | 0.000 | 0.002 | within floor |
| datetime.to_utc_timestamp | off | target | 0.578 | 0.571 | -0.009 | 0.005 | faster |
| datetime.to_utc_timestamp | on | target | 0.578 | 0.570 | -0.009 | 0.006 | faster |
| datetime.try_to_time | native | control | 68.921 | 68.854 | -0.251 | 2.682 | within floor |
| datetime.try_to_time | off | control | 7.686 | 7.752 | 0.048 | 0.122 | within floor |
| datetime.try_to_time | on | control | 7.673 | 7.767 | 0.110 | 0.057 | slower |
| datetime.unix_timestamp | native | control | 22.674 | 22.706 | 0.010 | 0.887 | within floor |
| datetime.unix_timestamp | off | control | 12.707 | 12.720 | 0.026 | 0.217 | within floor |
| datetime.unix_timestamp | on | control | 12.694 | 12.717 | -0.005 | 0.204 | within floor |

## Decision

8 controls. Both builds converted the same one million rows with the eager singleton UDF. Its compiled entry has 1949 and 1874 instructions respectively. The reversal changes the executed singleton call and final UTC range check. The fixed-offset and Los Angeles paths lose the output range proof that avoided rechecking the shifted array. Their slower timings stand. [Instruction and state comparison](second-round-1409-revert-eager-output-proof-layout.json.gz).

scalar.datetime.try_to_time/spark-on. TRY_TO_TIME read the same nullable Utf8 clocks and returned one million Time64(Microsecond) rows. The 80-byte SparkTime receiver, the 72-byte Utf8 iterator, their used method slots and the projected stream state agree. The 154-instruction row map, validity handling, collector and eight-byte clock decoder agree on the executed path. Address differences resolve to identical constants or occur on unreached formatting, cast or error paths. The +0.11038 ns/input row difference against a floor of 0.05727 is a build-layout shift. [Instruction and state comparison](second-round-1409-revert-eager-output-proof-layout.json.gz).

Hold the candidate on `perf/1409-revert-eager-output-proof`. The comparison misses the merge rule.
At least one slower control executes different code in the two builds.

A difference within its floor is not resolvable on Apple Silicon.

Baseline `8c9e33f1284aa73d72323f85c55f764e83d31c29`. Candidate `96d15c581d3e1abfb649ed5c6eb82c629038da0f`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 14,580 samples from 1,620 processes.

See the [preregistered protocol](../second_round_168/1409-revert-eager-output-proof.md), [cell medians and native gaps](second-round-1409-revert-eager-output-proof-cells.csv), [typed results](second-round-1409-revert-eager-output-proof-proof.json.gz), [power record](second-round-1409-revert-eager-output-proof-session.json.gz), [raw samples](second-round-1409-revert-eager-output-proof-samples.jsonl.gz).

Restoring the pre-1771 function improved the literal UTC target beyond its floor in both modes. It also slowed all eight fixed-offset and Los Angeles controls, which execute the changed eager conversion. The reversal confirms a cost of the #1771 range proof on UTC identity. Keep the current staging implementation and the original closing difference open.

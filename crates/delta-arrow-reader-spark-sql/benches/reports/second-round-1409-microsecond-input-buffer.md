# Read untagged microsecond timestamp buffers directly

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The time-zone kernel shares a microsecond NTZ input value buffer with an Int64 array. As in the former Arrow cast, it drops an all-valid bitmap and retains the original validity for slices containing NULLs. Other types use the previous cast and scaling logic.

The two release binaries matched 90 of 90 full row and executed-type references. Each check read one million input rows. The focused differential checks the full underlying values, including masked payloads, on full arrays, nonzero-offset slices, an all-valid slice and empty input. The result shares the input value buffer. The optional NULL bitmap offset and length agree with the original cast.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| conversion.time | native | control | 7.830 | 7.831 | 0.003 | 0.190 | within floor |
| conversion.time | off | control | 7.700 | 7.759 | 0.033 | 0.219 | within floor |
| conversion.time | on | control | 7.703 | 7.781 | 0.023 | 0.251 | within floor |
| datetime.convert_timezone.los_angeles | off | target | 3.773 | 3.767 | -0.006 | 0.115 | within floor |
| datetime.convert_timezone.los_angeles | on | target | 3.798 | 3.770 | -0.028 | 0.256 | within floor |
| datetime.convert_timezone.offset | off | target | 3.298 | 3.276 | -0.027 | 0.156 | within floor |
| datetime.convert_timezone.offset | on | target | 3.303 | 3.267 | -0.028 | 0.112 | within floor |
| datetime.convert_timezone | native | control | 0.074 | 0.072 | -0.003 | 0.003 | within floor |
| datetime.convert_timezone | off | control | 0.158 | 0.160 | -0.000 | 0.009 | within floor |
| datetime.convert_timezone | on | control | 0.159 | 0.158 | -0.002 | 0.009 | within floor |
| datetime.from_unixtime | native | control | 196.725 | 196.599 | -0.389 | 4.605 | within floor |
| datetime.from_unixtime | off | control | 123.895 | 121.172 | -2.792 | 3.108 | within floor |
| datetime.from_unixtime | on | control | 123.987 | 120.977 | -2.970 | 2.831 | faster |
| datetime.from_utc_timestamp.los_angeles | off | target | 1.124 | 1.097 | -0.028 | 0.035 | within floor |
| datetime.from_utc_timestamp.los_angeles | on | target | 1.169 | 1.095 | -0.046 | 0.037 | faster |
| datetime.from_utc_timestamp.offset | off | target | 0.765 | 0.736 | -0.026 | 0.030 | within floor |
| datetime.from_utc_timestamp.offset | on | target | 0.755 | 0.739 | -0.022 | 0.040 | within floor |
| datetime.from_utc_timestamp | native | control | 0.047 | 0.048 | 0.001 | 0.002 | within floor |
| datetime.from_utc_timestamp | off | target | 0.581 | 0.556 | -0.024 | 0.029 | within floor |
| datetime.from_utc_timestamp | on | target | 0.580 | 0.557 | -0.026 | 0.014 | faster |
| datetime.make_time | native | control | 2.924 | 2.886 | -0.011 | 0.230 | within floor |
| datetime.make_time | off | control | 2.532 | 2.505 | 0.002 | 0.189 | within floor |
| datetime.make_time | on | control | 2.490 | 2.501 | 0.007 | 0.158 | within floor |
| datetime.timezone_projection_proof | native | control | 0.000 | -0.000 | -0.000 | 0.001 | within floor |
| datetime.timezone_projection_proof | off | control | -0.000 | -0.000 | -0.000 | 0.003 | within floor |
| datetime.timezone_projection_proof | on | control | 0.000 | -0.001 | -0.001 | 0.002 | within floor |
| datetime.to_time | native | control | 69.012 | 68.876 | -0.086 | 3.375 | within floor |
| datetime.to_time | off | control | 7.693 | 7.739 | 0.026 | 0.572 | within floor |
| datetime.to_time | on | control | 7.808 | 7.779 | 0.051 | 0.352 | within floor |
| datetime.to_unix_timestamp | native | control | 22.695 | 22.747 | -0.055 | 1.068 | within floor |
| datetime.to_unix_timestamp | off | control | 12.763 | 12.777 | -0.064 | 0.448 | within floor |
| datetime.to_unix_timestamp | on | control | 13.170 | 12.874 | -0.279 | 1.155 | within floor |
| datetime.to_utc_timestamp.los_angeles | off | target | 1.141 | 1.104 | -0.019 | 0.110 | within floor |
| datetime.to_utc_timestamp.los_angeles | on | target | 1.127 | 1.127 | -0.027 | 0.890 | within floor |
| datetime.to_utc_timestamp.offset | off | target | 0.768 | 0.739 | -0.031 | 0.100 | within floor |
| datetime.to_utc_timestamp.offset | on | target | 0.761 | 0.737 | -0.024 | 0.060 | within floor |
| datetime.to_utc_timestamp | native | control | 0.048 | 0.048 | 0.001 | 0.003 | within floor |
| datetime.to_utc_timestamp | off | target | 0.578 | 0.567 | -0.023 | 0.021 | faster |
| datetime.to_utc_timestamp | on | target | 0.585 | 0.557 | -0.027 | 0.030 | within floor |
| datetime.try_to_time | native | control | 69.347 | 68.900 | -0.165 | 3.506 | within floor |
| datetime.try_to_time | off | control | 7.723 | 7.788 | -0.002 | 0.286 | within floor |
| datetime.try_to_time | on | control | 7.725 | 7.766 | -0.008 | 0.304 | within floor |
| datetime.unix_timestamp | native | control | 23.014 | 23.392 | 0.005 | 8.708 | within floor |
| datetime.unix_timestamp | off | control | 12.868 | 12.954 | 0.128 | 1.552 | within floor |
| datetime.unix_timestamp | on | control | 12.864 | 12.915 | 0.052 | 1.538 | within floor |

## Decision

Hold the candidate on `perf/1409-microsecond-input-buffer`. The comparison misses the merge rule.

Baseline `580b2edaa2c26e0807de7a60010f82c85ac3dc10`. Candidate `9cb6623b4e85f26783882c95f49fb535e39e904c`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 14,580 samples from 1,620 processes.

See the [preregistered protocol](../second_round_168/1409-microsecond-input-buffer.md), [cell medians and native gaps](second-round-1409-microsecond-input-buffer-cells.csv), [typed results](second-round-1409-microsecond-input-buffer-proof.json.gz), [power record](second-round-1409-microsecond-input-buffer-session.json.gz), [raw samples](second-round-1409-microsecond-input-buffer-samples.jsonl.gz).

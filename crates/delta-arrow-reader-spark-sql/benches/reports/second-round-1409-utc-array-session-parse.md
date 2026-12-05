# Skip the repeated UTC session parse for timestamp arrays

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The constructor validates the session name. When the argument is an array and that name is exactly UTC, the candidate returns the existing microsecond array with its time zone removed before parsing the name again. Scalars and all other session names still call the original parser.

The two release binaries matched 126 of 126 full row and executed-type references. Each check read one million input rows. The array branch uses the same Arrow retag operation as staging. The differential test checks a sliced array with a Los Angeles type tag, both i64 extremes, a NULL and an empty slice under both overflow settings. The paired preflight also checks executed types and full results for the direct NTZ cast and its controls. The physical plans in both releases call spark_timestamp_to_ntz in both ANSI modes for the direct cast and the three CONVERT_TIMEZONE statements. The other controls do not call it.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| conversion.time | native | control | 7.820 | 7.826 | 0.002 | 0.289 | within floor |
| conversion.time | off | control | 7.694 | 7.679 | -0.002 | 0.080 | within floor |
| conversion.time | on | control | 7.687 | 7.682 | -0.021 | 0.159 | within floor |
| datetime.convert_timezone.los_angeles | off | target | 3.780 | 3.773 | -0.008 | 0.104 | within floor |
| datetime.convert_timezone.los_angeles | on | target | 3.779 | 3.775 | -0.018 | 0.023 | within floor |
| datetime.convert_timezone.offset | off | target | 3.300 | 3.296 | -0.005 | 0.020 | within floor |
| datetime.convert_timezone.offset | on | target | 3.293 | 3.288 | -0.014 | 0.126 | within floor |
| datetime.convert_timezone | native | control | 0.074 | 0.075 | 0.001 | 0.002 | within floor |
| datetime.convert_timezone | off | target | 0.159 | 0.153 | -0.005 | 0.005 | within floor |
| datetime.convert_timezone | on | target | 0.159 | 0.154 | -0.006 | 0.005 | faster |
| datetime.from_unixtime | native | control | 196.560 | 196.752 | 0.207 | 1.957 | within floor |
| datetime.from_unixtime | off | control | 124.069 | 120.767 | -3.540 | 2.700 | faster |
| datetime.from_unixtime | on | control | 123.838 | 120.831 | -2.924 | 3.229 | within floor |
| datetime.from_utc_timestamp.los_angeles | off | control | 1.129 | 1.127 | -0.000 | 0.081 | within floor |
| datetime.from_utc_timestamp.los_angeles | on | control | 1.126 | 1.127 | -0.008 | 0.049 | within floor |
| datetime.from_utc_timestamp.offset | off | control | 0.761 | 0.764 | 0.013 | 0.026 | within floor |
| datetime.from_utc_timestamp.offset | on | control | 0.763 | 0.761 | 0.001 | 0.030 | within floor |
| datetime.from_utc_timestamp | native | control | 0.047 | 0.049 | 0.001 | 0.002 | within floor |
| datetime.from_utc_timestamp | off | control | 0.578 | 0.577 | -0.001 | 0.019 | within floor |
| datetime.from_utc_timestamp | on | control | 0.578 | 0.579 | 0.001 | 0.017 | within floor |
| datetime.make_time | native | control | 2.893 | 2.882 | -0.006 | 0.128 | within floor |
| datetime.make_time | off | control | 2.514 | 2.501 | 0.002 | 0.065 | within floor |
| datetime.make_time | on | control | 2.493 | 2.499 | 0.009 | 0.080 | within floor |
| datetime.make_timestamp | off | control | 23.883 | 23.627 | 0.005 | 1.024 | within floor |
| datetime.make_timestamp | on | control | 23.335 | 23.544 | 0.156 | 1.045 | within floor |
| datetime.make_timestamp_ltz | off | control | 23.545 | 23.435 | -0.080 | 1.046 | within floor |
| datetime.make_timestamp_ltz | on | control | 23.428 | 23.502 | 0.078 | 1.046 | within floor |
| datetime.make_timestamp_ntz | off | control | 4.272 | 4.247 | -0.022 | 0.174 | within floor |
| datetime.make_timestamp_ntz | on | control | 4.264 | 4.249 | -0.017 | 0.181 | within floor |
| datetime.session_timestamp_to_ntz | native | control | 0.075 | 0.074 | -0.000 | 0.005 | within floor |
| datetime.session_timestamp_to_ntz | off | control | 0.028 | 0.024 | -0.004 | 0.004 | faster |
| datetime.session_timestamp_to_ntz | on | control | 0.029 | 0.024 | -0.005 | 0.003 | faster |
| datetime.timezone_projection_proof | native | control | -0.000 | -0.000 | -0.000 | 0.001 | within floor |
| datetime.timezone_projection_proof | off | control | -0.000 | -0.000 | -0.001 | 0.002 | within floor |
| datetime.timezone_projection_proof | on | control | 0.000 | -0.000 | -0.000 | 0.001 | within floor |
| datetime.to_time | native | control | 69.339 | 69.481 | 0.503 | 1.526 | within floor |
| datetime.to_time | off | control | 7.676 | 7.682 | 0.003 | 0.246 | within floor |
| datetime.to_time | on | control | 7.684 | 7.708 | 0.023 | 0.484 | within floor |
| datetime.to_timestamp_ntz | native | control | 22.338 | 22.291 | -0.119 | 1.005 | within floor |
| datetime.to_timestamp_ntz | off | control | 15.369 | 15.383 | 0.026 | 0.601 | within floor |
| datetime.to_timestamp_ntz | on | control | 15.449 | 15.380 | 0.025 | 0.794 | within floor |
| datetime.to_unix_timestamp | native | control | 22.656 | 22.982 | 0.345 | 1.180 | within floor |
| datetime.to_unix_timestamp | off | control | 13.153 | 12.772 | -0.165 | 1.212 | within floor |
| datetime.to_unix_timestamp | on | control | 12.938 | 12.852 | 0.027 | 1.133 | within floor |
| datetime.to_utc_timestamp.los_angeles | off | control | 1.132 | 1.137 | 0.004 | 0.146 | within floor |
| datetime.to_utc_timestamp.los_angeles | on | control | 1.130 | 1.131 | 0.006 | 0.064 | within floor |
| datetime.to_utc_timestamp.offset | off | control | 0.762 | 0.762 | -0.001 | 0.048 | within floor |
| datetime.to_utc_timestamp.offset | on | control | 0.766 | 0.759 | -0.001 | 0.059 | within floor |
| datetime.to_utc_timestamp | native | control | 0.047 | 0.049 | 0.002 | 0.008 | within floor |
| datetime.to_utc_timestamp | off | control | 0.581 | 0.576 | -0.007 | 0.044 | within floor |
| datetime.to_utc_timestamp | on | control | 0.579 | 0.577 | -0.001 | 0.054 | within floor |
| datetime.try_make_timestamp | off | control | 23.457 | 23.452 | 0.025 | 1.022 | within floor |
| datetime.try_make_timestamp | on | control | 23.418 | 23.523 | 0.137 | 1.368 | within floor |
| datetime.try_make_timestamp_ltz | off | control | 23.321 | 23.463 | 0.087 | 1.062 | within floor |
| datetime.try_make_timestamp_ltz | on | control | 23.439 | 23.340 | -0.078 | 1.297 | within floor |
| datetime.try_make_timestamp_ntz | off | control | 4.266 | 4.254 | -0.017 | 0.130 | within floor |
| datetime.try_make_timestamp_ntz | on | control | 4.276 | 4.253 | -0.013 | 0.167 | within floor |
| datetime.try_to_time | native | control | 69.907 | 69.381 | -0.101 | 3.443 | within floor |
| datetime.try_to_time | off | control | 7.718 | 7.983 | 0.050 | 0.316 | within floor |
| datetime.try_to_time | on | control | 8.084 | 7.772 | 0.030 | 0.237 | within floor |
| datetime.unix_timestamp | native | control | 23.066 | 22.937 | 0.075 | 1.040 | within floor |
| datetime.unix_timestamp | off | control | 13.244 | 13.282 | -0.206 | 0.601 | within floor |
| datetime.unix_timestamp | on | control | 13.049 | 13.354 | 0.220 | 0.494 | within floor |

## Decision

Hold the candidate on `perf/1409-utc-array-session-parse`. The comparison misses the merge rule.
Neither ANSI mode cleared its improvement floor for convert_timezone.los_angeles, convert_timezone.offset.

A difference within its floor is not resolvable on Apple Silicon.

Baseline `580b2edaa2c26e0807de7a60010f82c85ac3dc10`. Candidate `011b49e13bff890690a54849572c9b8fa8e6eb68`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 20,412 samples from 2,268 processes.

See the [preregistered protocol](../second_round_168/1409-utc-array-session-parse.md), [cell medians and native gaps](second-round-1409-utc-array-session-parse-cells.csv), [typed results](second-round-1409-utc-array-session-parse-proof.json.gz), [power record](second-round-1409-utc-array-session-parse-session.json.gz), [raw samples](second-round-1409-utc-array-session-parse-samples.jsonl.gz).

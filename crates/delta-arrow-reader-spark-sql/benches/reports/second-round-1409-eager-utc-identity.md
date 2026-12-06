# Eager UTC identity after the closing repeat

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The candidate bypasses singleton shift dispatch for two resolved UTC zones on the eager microsecond path. The ordinary output check still examines the full stored value buffer before applying the UTC timestamp type.

The two release binaries matched 90 of 90 full row and executed-type references. Each check read one million input rows. Review traced source and target error propagation before the identity check and compared it with the fixed zero-offset path. The differential covers sliced timestamps, hidden in-range and out-of-range values, visible range boundaries and failures, mixed and all-NULL values, and empty input. It checks the executed type, values buffer, validity and root errors.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| conversion.time | native | control | 8.238 | 8.052 | -0.046 | 0.348 | within floor |
| conversion.time | off | control | 8.097 | 8.266 | 0.054 | 0.289 | within floor |
| conversion.time | on | control | 8.118 | 8.149 | 0.051 | 0.305 | within floor |
| datetime.convert_timezone.los_angeles | off | control | 3.983 | 4.016 | -0.000 | 0.253 | within floor |
| datetime.convert_timezone.los_angeles | on | control | 4.174 | 4.002 | -0.135 | 0.348 | within floor |
| datetime.convert_timezone.offset | off | control | 3.539 | 3.598 | 0.030 | 0.327 | within floor |
| datetime.convert_timezone.offset | on | control | 3.658 | 3.561 | 0.014 | 0.211 | within floor |
| datetime.convert_timezone | native | control | 0.075 | 0.076 | 0.001 | 0.004 | within floor |
| datetime.convert_timezone | off | control | 0.157 | 0.155 | -0.000 | 0.013 | within floor |
| datetime.convert_timezone | on | control | 0.158 | 0.155 | -0.001 | 0.007 | within floor |
| datetime.from_unixtime | native | control | 202.262 | 202.916 | -0.239 | 2.996 | within floor |
| datetime.from_unixtime | off | control | 125.559 | 128.679 | 2.490 | 2.250 | slower |
| datetime.from_unixtime | on | control | 124.898 | 126.776 | 2.421 | 2.884 | within floor |
| datetime.from_utc_timestamp.los_angeles | off | control | 1.226 | 1.202 | 0.013 | 0.182 | within floor |
| datetime.from_utc_timestamp.los_angeles | on | control | 1.240 | 1.202 | -0.051 | 0.137 | within floor |
| datetime.from_utc_timestamp.offset | off | control | 0.779 | 0.797 | -0.005 | 0.134 | within floor |
| datetime.from_utc_timestamp.offset | on | control | 0.780 | 0.767 | -0.005 | 0.162 | within floor |
| datetime.from_utc_timestamp | native | control | 0.050 | 0.048 | -0.003 | 0.004 | within floor |
| datetime.from_utc_timestamp | off | control | 0.603 | 0.605 | 0.001 | 0.052 | within floor |
| datetime.from_utc_timestamp | on | control | 0.604 | 0.602 | -0.002 | 0.042 | within floor |
| datetime.make_time | native | control | 3.134 | 3.163 | 0.010 | 0.330 | within floor |
| datetime.make_time | off | control | 2.626 | 2.670 | 0.037 | 0.149 | within floor |
| datetime.make_time | on | control | 2.629 | 2.609 | -0.007 | 0.197 | within floor |
| datetime.timezone_projection_proof | native | control | -0.000 | -0.000 | 0.000 | 0.002 | within floor |
| datetime.timezone_projection_proof | off | control | -0.000 | -0.000 | 0.000 | 0.002 | within floor |
| datetime.timezone_projection_proof | on | control | -0.000 | -0.001 | 0.000 | 0.002 | within floor |
| datetime.to_time | native | control | 70.775 | 70.413 | -0.153 | 1.609 | within floor |
| datetime.to_time | off | control | 8.056 | 8.011 | -0.030 | 0.286 | within floor |
| datetime.to_time | on | control | 7.969 | 8.104 | 0.135 | 0.430 | within floor |
| datetime.to_unix_timestamp | native | control | 23.756 | 23.188 | -0.196 | 0.847 | within floor |
| datetime.to_unix_timestamp | off | control | 13.072 | 13.059 | -0.099 | 0.558 | within floor |
| datetime.to_unix_timestamp | on | control | 13.108 | 13.140 | 0.063 | 0.468 | within floor |
| datetime.to_utc_timestamp.los_angeles | off | control | 1.160 | 1.264 | 0.071 | 0.118 | within floor |
| datetime.to_utc_timestamp.los_angeles | on | control | 1.131 | 1.149 | 0.005 | 0.151 | within floor |
| datetime.to_utc_timestamp.offset | off | control | 0.771 | 0.768 | 0.001 | 0.103 | within floor |
| datetime.to_utc_timestamp.offset | on | control | 0.773 | 0.777 | -0.003 | 0.178 | within floor |
| datetime.to_utc_timestamp | native | control | 0.049 | 0.047 | -0.002 | 0.005 | within floor |
| datetime.to_utc_timestamp | off | target | 0.605 | 0.581 | -0.004 | 0.042 | within floor |
| datetime.to_utc_timestamp | on | target | 0.583 | 0.587 | 0.001 | 0.057 | within floor |
| datetime.try_to_time | native | control | 70.456 | 69.962 | -0.233 | 1.644 | within floor |
| datetime.try_to_time | off | control | 7.865 | 8.002 | 0.164 | 0.284 | within floor |
| datetime.try_to_time | on | control | 7.866 | 7.856 | 0.011 | 0.306 | within floor |
| datetime.unix_timestamp | native | control | 23.571 | 23.060 | -0.335 | 0.865 | within floor |
| datetime.unix_timestamp | off | control | 12.933 | 13.275 | 0.225 | 0.369 | within floor |
| datetime.unix_timestamp | on | control | 12.968 | 13.054 | 0.012 | 0.350 | within floor |

## Decision

scalar.datetime.from_unixtime/spark-off. FROM_UNIXTIME uses SparkDateFormat, outside the eager UTC shift. Its 104-byte receiver and invoked vtable slots match. The ordinary timestamp-seconds branch reads the same 53-byte format and 733-byte calendar table. The NULL append, finish and conversion leaves cover 545 executed-routine instructions. Their field and stack layouts and all referenced data match. The writer, timezone conversion, display and common execution routines also match. This control is a build-layout shift. [Instruction and state comparison](second-round-1409-eager-utc-identity-layout.json.gz).

Hold the candidate on `perf/1409-eager-utc-identity`. The comparison misses the merge rule.
Neither ANSI mode cleared its improvement floor for to_utc_timestamp.

A difference within its floor is not resolvable on Apple Silicon.

Baseline `8c9e33f1284aa73d72323f85c55f764e83d31c29`. Candidate `1409de40091affac70f13078fe193f6ba046ad2c`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 14,580 samples from 1,620 processes.

See the [preregistered protocol](../second_round_168/1409-eager-utc-identity.md), [cell medians and native gaps](second-round-1409-eager-utc-identity-cells.csv), [typed results](second-round-1409-eager-utc-identity-proof.json.gz), [power record](second-round-1409-eager-utc-identity-session.json.gz), [raw samples](second-round-1409-eager-utc-identity-samples.jsonl.gz).

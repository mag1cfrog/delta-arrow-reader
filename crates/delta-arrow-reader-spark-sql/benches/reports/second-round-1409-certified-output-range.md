# Reuse verified singleton output ranges for UTC tagging

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Eager singleton shifts with a microsecond UTC output reuse the bounds from a successful fixed-offset or Los Angeles conversion. The Los Angeles path also checks the shifted payload stored under each NULL. All other rows retain the original UTC guard, strict cast and range repair.

The two release binaries matched 90 of 90 full row and executed-type references. Each check read one million input rows. Source review verified the two-day bound for every valid fixed-offset pair, the transition-range proof and the logical indexing of sliced Arrow NULL buffers. The differential compares values, NULLs and range outcomes with the original tagging path on sliced batches with ordinary and out-of-range masked payloads.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| conversion.time | native | control | 7.830 | 7.829 | 0.001 | 0.130 | within floor |
| conversion.time | off | control | 7.711 | 7.690 | -0.040 | 0.243 | within floor |
| conversion.time | on | control | 7.709 | 7.685 | -0.021 | 0.063 | within floor |
| datetime.convert_timezone.los_angeles | off | control | 3.780 | 3.779 | 0.005 | 0.178 | within floor |
| datetime.convert_timezone.los_angeles | on | control | 3.782 | 3.805 | 0.023 | 0.051 | within floor |
| datetime.convert_timezone.offset | off | control | 3.308 | 3.295 | -0.007 | 0.046 | within floor |
| datetime.convert_timezone.offset | on | control | 3.304 | 3.302 | -0.010 | 0.074 | within floor |
| datetime.convert_timezone | native | control | 0.074 | 0.074 | 0.000 | 0.003 | within floor |
| datetime.convert_timezone | off | control | 0.154 | 0.160 | 0.005 | 0.004 | slower |
| datetime.convert_timezone | on | control | 0.153 | 0.158 | 0.006 | 0.003 | slower |
| datetime.from_unixtime | native | control | 197.225 | 196.383 | -0.705 | 0.968 | within floor |
| datetime.from_unixtime | off | control | 124.104 | 123.747 | -0.157 | 2.061 | within floor |
| datetime.from_unixtime | on | control | 123.800 | 123.652 | -0.132 | 1.977 | within floor |
| datetime.from_utc_timestamp.los_angeles | off | target | 1.437 | 1.134 | -0.308 | 0.039 | faster |
| datetime.from_utc_timestamp.los_angeles | on | target | 1.444 | 1.129 | -0.314 | 0.063 | faster |
| datetime.from_utc_timestamp.offset | off | target | 1.124 | 0.759 | -0.360 | 0.029 | faster |
| datetime.from_utc_timestamp.offset | on | target | 1.122 | 0.761 | -0.367 | 0.062 | faster |
| datetime.from_utc_timestamp | native | control | 0.048 | 0.047 | -0.002 | 0.002 | within floor |
| datetime.from_utc_timestamp | off | control | 0.568 | 0.577 | 0.009 | 0.013 | within floor |
| datetime.from_utc_timestamp | on | control | 0.568 | 0.577 | 0.007 | 0.013 | within floor |
| datetime.make_time | native | control | 2.888 | 2.889 | 0.000 | 0.107 | within floor |
| datetime.make_time | off | control | 2.498 | 2.491 | -0.009 | 0.036 | within floor |
| datetime.make_time | on | control | 2.494 | 2.495 | 0.000 | 0.024 | within floor |
| datetime.timezone_projection_proof | native | control | 0.000 | -0.000 | -0.000 | 0.000 | within floor |
| datetime.timezone_projection_proof | off | control | -0.000 | -0.000 | -0.000 | 0.001 | within floor |
| datetime.timezone_projection_proof | on | control | -0.000 | 0.000 | 0.001 | 0.001 | within floor |
| datetime.to_time | native | control | 68.761 | 68.541 | -0.221 | 1.693 | within floor |
| datetime.to_time | off | control | 7.706 | 7.677 | 0.029 | 0.150 | within floor |
| datetime.to_time | on | control | 7.698 | 7.684 | -0.018 | 0.087 | within floor |
| datetime.to_unix_timestamp | native | control | 22.778 | 22.553 | -0.157 | 0.337 | within floor |
| datetime.to_unix_timestamp | off | control | 12.783 | 12.773 | 0.008 | 0.492 | within floor |
| datetime.to_unix_timestamp | on | control | 12.906 | 12.765 | -0.033 | 0.265 | within floor |
| datetime.to_utc_timestamp.los_angeles | off | target | 1.433 | 1.126 | -0.309 | 0.104 | faster |
| datetime.to_utc_timestamp.los_angeles | on | target | 1.439 | 1.127 | -0.315 | 0.022 | faster |
| datetime.to_utc_timestamp.offset | off | target | 1.131 | 0.758 | -0.372 | 0.040 | faster |
| datetime.to_utc_timestamp.offset | on | target | 1.133 | 0.759 | -0.390 | 0.026 | faster |
| datetime.to_utc_timestamp | native | control | 0.048 | 0.047 | -0.002 | 0.002 | within floor |
| datetime.to_utc_timestamp | off | control | 0.568 | 0.578 | 0.009 | 0.026 | within floor |
| datetime.to_utc_timestamp | on | control | 0.568 | 0.579 | 0.008 | 0.009 | within floor |
| datetime.try_to_time | native | control | 69.082 | 68.790 | -0.466 | 1.694 | within floor |
| datetime.try_to_time | off | control | 7.702 | 7.692 | 0.013 | 0.058 | within floor |
| datetime.try_to_time | on | control | 7.693 | 7.699 | -0.003 | 0.189 | within floor |
| datetime.unix_timestamp | native | control | 22.718 | 22.712 | 0.103 | 0.602 | within floor |
| datetime.unix_timestamp | off | control | 12.909 | 12.839 | 0.097 | 0.336 | within floor |
| datetime.unix_timestamp | on | control | 12.859 | 12.728 | -0.079 | 0.403 | within floor |

## Decision

2 controls. The UTC identity plans agree in both ANSI modes. The 20 timed-path routines have the same 7,417 normalized instructions. An additional cast routine matches across 73 instructions. All 11 physical or UDF layouts and 25 dynamic method slots agree, including the actual timestamp lambda selected at its call site. The control differences are build-layout shifts. [Instruction and state comparison](second-round-1409-certified-output-range-layout.json.gz).

The candidate meets the merge rule.

Baseline `f613df55fc9db91a5268f5b8b5659c3853c2c331`. Candidate `580b2edaa2c26e0807de7a60010f82c85ac3dc10`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 14,580 samples from 1,620 processes.

See the [preregistered protocol](../second_round_168/1409-certified-output-range.md), [cell medians and native gaps](second-round-1409-certified-output-range-cells.csv), [typed results](second-round-1409-certified-output-range-proof.json.gz), [power record](second-round-1409-certified-output-range-session.json.gz), [raw samples](second-round-1409-certified-output-range-samples.jsonl.gz).

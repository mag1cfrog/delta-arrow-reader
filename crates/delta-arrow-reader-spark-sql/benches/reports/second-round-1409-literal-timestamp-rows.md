# Literal time-zone pairs keep the original timestamp rows

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

For two distinct, valid literal zones and a microsecond NTZ timestamp, the classic converter preserves the nullable row set through the existing singleton conversion. The original active-row evaluator handles all other inputs.

The two release binaries matched 48 of 48 full row and executed-type references. Each check read one million input rows. Both builds preserve the original Arrow take on every lambda capture. The new differential compares literal and runtime zones on empty, all-NULL, mixed, DST, range-boundary and failing inputs in both ANSI modes. The focused time-zone suites passed all 21 tests.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| datetime.convert_timezone.los_angeles | off | target | 22.593 | 3.974 | -18.588 | 0.529 | faster |
| datetime.convert_timezone.los_angeles | on | target | 22.913 | 3.992 | -18.896 | 0.587 | faster |
| datetime.convert_timezone.offset | off | target | 22.342 | 3.419 | -18.907 | 0.726 | faster |
| datetime.convert_timezone.offset | on | target | 22.294 | 3.432 | -18.898 | 0.674 | faster |
| datetime.convert_timezone | native | control | 0.075 | 0.074 | -0.001 | 0.004 | within floor |
| datetime.convert_timezone | off | control | 0.159 | 0.157 | -0.002 | 0.010 | within floor |
| datetime.convert_timezone | on | control | 0.157 | 0.156 | -0.001 | 0.010 | within floor |
| datetime.from_utc_timestamp.los_angeles | off | control | 1.460 | 1.483 | 0.007 | 0.100 | within floor |
| datetime.from_utc_timestamp.los_angeles | on | control | 1.463 | 1.481 | 0.002 | 0.089 | within floor |
| datetime.from_utc_timestamp.offset | off | control | 1.140 | 1.193 | 0.020 | 0.064 | within floor |
| datetime.from_utc_timestamp.offset | on | control | 1.172 | 1.127 | -0.022 | 0.158 | within floor |
| datetime.from_utc_timestamp | native | control | 0.049 | 0.049 | 0.001 | 0.003 | within floor |
| datetime.from_utc_timestamp | off | control | 0.584 | 0.585 | -0.002 | 0.024 | within floor |
| datetime.from_utc_timestamp | on | control | 0.574 | 0.575 | -0.002 | 0.024 | within floor |
| datetime.timezone_projection_proof | native | control | -0.000 | -0.000 | -0.000 | 0.001 | within floor |
| datetime.timezone_projection_proof | off | control | 0.000 | -0.001 | -0.001 | 0.002 | within floor |
| datetime.timezone_projection_proof | on | control | -0.001 | -0.000 | 0.001 | 0.005 | within floor |
| datetime.to_utc_timestamp.los_angeles | off | control | 1.452 | 1.477 | -0.001 | 0.172 | within floor |
| datetime.to_utc_timestamp.los_angeles | on | control | 1.486 | 1.483 | -0.017 | 0.401 | within floor |
| datetime.to_utc_timestamp.offset | off | control | 1.133 | 1.222 | 0.009 | 0.138 | within floor |
| datetime.to_utc_timestamp.offset | on | control | 1.150 | 1.161 | 0.007 | 0.099 | within floor |
| datetime.to_utc_timestamp | native | control | 0.048 | 0.049 | 0.000 | 0.007 | within floor |
| datetime.to_utc_timestamp | off | control | 0.572 | 0.576 | -0.003 | 0.026 | within floor |
| datetime.to_utc_timestamp | on | control | 0.581 | 0.583 | -0.005 | 0.020 | within floor |

## Decision

The candidate meets the merge rule.

Baseline `9fb95ba8fb1dc2048b1197cec9420a28ea98b022`. Candidate `f613df55fc9db91a5268f5b8b5659c3853c2c331`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 7,776 samples from 864 processes.

See the [preregistered protocol](../second_round_168/1409-literal-timestamp-rows.md), [cell medians and native gaps](second-round-1409-literal-timestamp-rows-cells.csv), [typed results](second-round-1409-literal-timestamp-rows-proof.json.gz), [power record](second-round-1409-literal-timestamp-rows-session.json.gz), [raw samples](second-round-1409-literal-timestamp-rows-samples.jsonl.gz).

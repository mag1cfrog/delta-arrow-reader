# Mask an Int32 divisor before widening for TRY_DIVIDE

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

For a Float64 column dividend and a plain Int32 column cast to Float64, the plan checks for zero in the Int32 domain, then widens for the same floating division.

The two release binaries matched 36 of 36 full row and executed-type references. Each check read one million input rows. The SQL review confirmed every Int32 value is exactly representable as Float64 and the guarded column reads are infallible. The differential checks both signed bounds, NULL, signed zeros, infinity and NaN against stored Float64 divisor values and compares the executed schema.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| math.mod | native | control | 1.376 | 1.426 | -0.001 | 0.167 | within floor |
| math.mod | off | control | 1.576 | 1.560 | 0.013 | 0.187 | within floor |
| math.mod | on | control | 1.396 | 1.338 | -0.058 | 0.244 | within floor |
| math.op_25 | native | control | 1.439 | 1.365 | -0.004 | 0.224 | within floor |
| math.op_25 | off | control | 1.684 | 1.708 | -0.022 | 0.208 | within floor |
| math.op_25 | on | control | 1.357 | 1.460 | 0.079 | 0.170 | within floor |
| math.op_2f | native | control | 1.785 | 1.808 | 0.024 | 0.256 | within floor |
| math.op_2f | off | control | 2.014 | 2.128 | 0.002 | 0.169 | within floor |
| math.op_2f | on | control | 1.878 | 1.963 | -0.065 | 0.168 | within floor |
| math.try_divide.computed_positive | native | control | 1.966 | 1.968 | 0.005 | 0.276 | within floor |
| math.try_divide.computed_positive | off | control | 1.434 | 1.385 | -0.041 | 0.219 | within floor |
| math.try_divide.computed_positive | on | control | 2.330 | 2.407 | -0.012 | 0.198 | within floor |
| math.try_divide | native | control | 1.101 | 1.094 | 0.020 | 0.158 | within floor |
| math.try_divide | off | target | 1.280 | 1.262 | -0.018 | 0.231 | within floor |
| math.try_divide | on | target | 1.245 | 1.337 | 0.081 | 0.166 | within floor |
| math.try_mod | native | control | 1.539 | 1.372 | -0.171 | 0.223 | within floor |
| math.try_mod | off | control | 1.597 | 1.606 | -0.030 | 0.113 | within floor |
| math.try_mod | on | control | 1.594 | 1.566 | -0.012 | 0.168 | within floor |

## Decision

Hold the candidate on `perf/1412-try-divide-int-mask`. The comparison misses the merge rule.

Baseline `65ba431b857ea36bd5da0a23788d52d98f72e4f9`. Candidate `6fd2b76a9284ed31264474a7eb505ba996f6d1f3`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 5,832 samples from 648 processes.

See the [preregistered protocol](../second_round_168/1412-try-divide-int-mask.md), [cell medians and native gaps](second-round-1412-try-divide-int-mask-cells.csv), [typed results](second-round-1412-try-divide-int-mask-proof.json.gz), [power record](second-round-1412-try-divide-int-mask-session.json.gz), [raw samples](second-round-1412-try-divide-int-mask-samples.jsonl.gz).

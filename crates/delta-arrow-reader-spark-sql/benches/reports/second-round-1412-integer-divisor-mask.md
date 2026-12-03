# Combine nonzero integer divisor bits with input validity once

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Eligible non-strict division and remainder plans use a typed nonzero mask for Int32 or Int64 columns, including an Int32 column widened to Int64. The Spark adapter intersects the nonzero bits with the input validity and shares the values buffer.

The two release binaries matched 48 of 48 full row and executed-type references. Each check read one million input rows. The SQL review traced the five target plans and the other frozen callers. It narrowed the cast guard to the lossless integer widening and added scalar, absent-bitmap and sliced-mask differentials against the original typed NULLIF. Visible and hidden zeros, signed limits, empty arrays, and NULL scalars are covered.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| conditional.nullifzero | native | control | 0.270 | 0.266 | -0.001 | 0.032 | within floor |
| conditional.nullifzero | off | control | 0.243 | 0.254 | -0.003 | 0.043 | within floor |
| conditional.nullifzero | on | control | 0.248 | 0.249 | 0.005 | 0.048 | within floor |
| math.div | native | control | 2.638 | 2.836 | 0.228 | 0.559 | within floor |
| math.div | off | control | 1.531 | 1.601 | 0.030 | 0.184 | within floor |
| math.div | on | control | 1.231 | 1.229 | -0.020 | 0.162 | within floor |
| math.mod | native | control | 1.410 | 1.471 | 0.029 | 0.194 | within floor |
| math.mod | off | target | 1.495 | 1.720 | 0.183 | 0.214 | within floor |
| math.mod | on | control | 1.358 | 1.355 | -0.024 | 0.139 | within floor |
| math.op_25 | native | control | 1.384 | 1.374 | -0.004 | 0.123 | within floor |
| math.op_25 | off | target | 1.592 | 1.684 | 0.098 | 0.153 | within floor |
| math.op_25 | on | control | 1.393 | 1.376 | -0.011 | 0.201 | within floor |
| math.op_2f | native | control | 2.023 | 1.952 | -0.020 | 0.263 | within floor |
| math.op_2f | off | target | 2.083 | 2.138 | 0.038 | 0.217 | within floor |
| math.op_2f | on | control | 2.049 | 1.930 | -0.018 | 0.186 | within floor |
| math.pmod | native | control | 3.049 | 3.202 | -0.056 | 0.238 | within floor |
| math.pmod | off | control | 1.868 | 1.869 | -0.029 | 0.162 | within floor |
| math.pmod | on | control | 1.805 | 1.766 | -0.056 | 0.207 | within floor |
| math.try_divide | native | control | 1.189 | 1.218 | 0.025 | 0.167 | within floor |
| math.try_divide | off | control | 1.282 | 1.281 | -0.004 | 0.175 | within floor |
| math.try_divide | on | control | 1.384 | 1.321 | -0.048 | 0.160 | within floor |
| math.try_mod | native | control | 1.421 | 1.431 | 0.025 | 0.155 | within floor |
| math.try_mod | off | target | 1.730 | 1.661 | 0.063 | 0.205 | within floor |
| math.try_mod | on | target | 1.629 | 1.651 | 0.063 | 0.221 | within floor |

## Decision

Hold the candidate on `perf/1412-integer-divisor-mask`. The comparison misses the merge rule.

Baseline `65ba431b857ea36bd5da0a23788d52d98f72e4f9`. Candidate `a7dcbb8fd8f9125d14faa71b785c11c1ab85d026`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 7,776 samples from 864 processes.

See the [preregistered protocol](../second_round_168/1412-integer-divisor-mask.md), [cell medians and native gaps](second-round-1412-integer-divisor-mask-cells.csv), [typed results](second-round-1412-integer-divisor-mask-proof.json.gz), [power record](second-round-1412-integer-divisor-mask-session.json.gz), [raw samples](second-round-1412-integer-divisor-mask-samples.jsonl.gz).

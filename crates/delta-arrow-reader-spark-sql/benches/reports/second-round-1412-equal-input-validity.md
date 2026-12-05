# Reuse equal BIGINT operand validity

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

For two complete word-aligned BIGINT validity masks, the checked kernel reuses the left mask when the two counts and logical bytes agree. A different mask, offset, partial word or signed width uses the existing Arrow union.

The two release binaries matched 66 of 66 full row and executed-type references. Each check read one million input rows. The focused differential checks complete physical values, NULL positions, bitmap offsets and bitmap bytes for equal and unequal masks, including equal counts at different positions, sliced inputs and short tails. It also checks buffer reuse for an eligible aligned pair.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| array.sequence | native | control | 9.825 | 9.894 | 0.097 | 0.338 | within floor |
| array.sequence | off | control | 18.649 | 19.051 | 0.408 | 0.795 | within floor |
| array.sequence | on | control | 18.872 | 19.255 | 0.365 | 0.526 | within floor |
| lambda.aggregate | off | control | 43.102 | 43.145 | 0.080 | 4.339 | within floor |
| lambda.aggregate | on | control | 43.316 | 43.319 | -0.000 | 2.672 | within floor |
| lambda.reduce | off | control | 43.067 | 43.126 | 0.109 | 3.319 | within floor |
| lambda.reduce | on | control | 43.295 | 43.359 | 0.084 | 1.876 | within floor |
| lambda.transform | off | control | 1.211 | 1.218 | 0.007 | 0.063 | within floor |
| lambda.transform | on | control | 13.621 | 13.589 | -0.000 | 0.440 | within floor |
| map.map | native | control | 220.176 | 221.934 | 1.748 | 11.545 | within floor |
| map.map | off | control | 152.254 | 152.129 | 0.251 | 4.091 | within floor |
| map.map | on | control | 152.205 | 153.011 | 0.607 | 2.474 | within floor |
| map.map_from_arrays | native | control | 219.949 | 221.905 | 1.768 | 7.137 | within floor |
| map.map_from_arrays | off | control | 151.915 | 152.532 | 0.267 | 0.639 | within floor |
| map.map_from_arrays | on | control | 152.262 | 152.512 | 0.389 | 0.678 | within floor |
| math.op_2a | native | control | 0.625 | 0.619 | -0.005 | 0.095 | within floor |
| math.op_2a | off | control | 0.560 | 0.559 | -0.001 | 0.089 | within floor |
| math.op_2a | on | target | 1.182 | 1.139 | -0.039 | 0.178 | within floor |
| math.op_2b | native | control | 0.565 | 0.559 | -0.004 | 0.057 | within floor |
| math.op_2b | off | control | 0.497 | 0.489 | 0.001 | 0.034 | within floor |
| math.op_2b | on | target | 1.005 | 0.988 | -0.031 | 0.146 | within floor |
| math.op_2d | native | control | 0.560 | 0.554 | -0.010 | 0.034 | within floor |
| math.op_2d | off | control | 0.481 | 0.485 | 0.001 | 0.079 | within floor |
| math.op_2d | on | target | 1.032 | 0.996 | -0.052 | 0.550 | within floor |
| math.try_add | native | control | 0.565 | 0.557 | -0.026 | 0.085 | within floor |
| math.try_add | off | target | 1.020 | 0.999 | -0.036 | 0.062 | within floor |
| math.try_add | on | target | 1.026 | 1.008 | -0.047 | 0.135 | within floor |
| math.try_multiply | native | control | 0.623 | 0.621 | -0.004 | 0.081 | within floor |
| math.try_multiply | off | target | 1.172 | 1.143 | -0.027 | 0.154 | within floor |
| math.try_multiply | on | target | 1.187 | 1.144 | -0.045 | 0.159 | within floor |
| math.try_subtract | native | control | 0.560 | 0.558 | 0.002 | 0.072 | within floor |
| math.try_subtract | off | target | 1.018 | 1.016 | -0.002 | 0.071 | within floor |
| math.try_subtract | on | target | 1.020 | 0.992 | -0.043 | 0.076 | within floor |

## Decision

Hold the candidate on `perf/1412-equal-input-validity`. The comparison misses the merge rule.
No targeted ANSI mode cleared its improvement floor for op_2a, op_2b, op_2d, try_add, try_multiply, try_subtract.

A difference within its floor is not resolvable on Apple Silicon.

Baseline `580b2edaa2c26e0807de7a60010f82c85ac3dc10`. Candidate `68122620947eb383f75b3deb088a1d312548418a`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 10,692 samples from 1,188 processes.

See the [preregistered protocol](../second_round_168/1412-equal-input-validity.md), [cell medians and native gaps](second-round-1412-equal-input-validity-cells.csv), [typed results](second-round-1412-equal-input-validity-proof.json.gz), [power record](second-round-1412-equal-input-validity-session.json.gz), [raw samples](second-round-1412-equal-input-validity-samples.jsonl.gz).

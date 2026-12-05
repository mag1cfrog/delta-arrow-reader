# Remove a redundant operand annotation in checked BIGINT arithmetic

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The existing checked scan rewrite passes a bare INT-to-BIGINT cast to the checked kernel when the annotation carries default field metadata, has permanent lifetime and no hidden sort declaration, and the operands agree in type and nullability. The checked call consumes only those two field properties. Annotations outside that operand and other casts keep their existing evaluation.

The two release binaries matched 102 of 102 full row and executed-type references. Each check read one million input rows. The configured Spark session verifies that the direct checked plan retains the widening cast and drops its annotation, and that the comparison evaluates a computed operand. The differential compares the full output field and every value against a computed right operand in both ANSI modes for all six statements. It includes NULL on either side and signed limits. The frozen comparison also covers the six computed controls.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| array.sequence | native | control | 9.828 | 9.849 | 0.030 | 0.068 | within floor |
| array.sequence | off | control | 18.470 | 18.403 | -0.058 | 0.108 | within floor |
| array.sequence | on | control | 18.618 | 18.645 | 0.033 | 0.527 | within floor |
| lambda.aggregate | off | control | 43.050 | 43.045 | -0.033 | 0.197 | within floor |
| lambda.aggregate | on | control | 43.335 | 43.406 | 0.027 | 0.875 | within floor |
| lambda.reduce | off | control | 43.033 | 43.107 | 0.050 | 0.104 | within floor |
| lambda.reduce | on | control | 43.299 | 43.376 | 0.032 | 1.167 | within floor |
| lambda.transform | off | control | 1.215 | 1.211 | 0.002 | 0.055 | within floor |
| lambda.transform | on | control | 13.629 | 13.566 | -0.013 | 0.244 | within floor |
| map.map | native | control | 220.027 | 220.639 | 0.298 | 1.426 | within floor |
| map.map | off | control | 151.990 | 152.060 | 0.208 | 1.568 | within floor |
| map.map | on | control | 152.214 | 152.024 | -0.031 | 1.708 | within floor |
| map.map_from_arrays | native | control | 220.290 | 221.159 | 1.574 | 2.747 | within floor |
| map.map_from_arrays | off | control | 152.036 | 151.672 | -0.324 | 2.030 | within floor |
| map.map_from_arrays | on | control | 152.036 | 151.820 | -0.243 | 2.797 | within floor |
| math.op_2a.computed_widening | native | control | 3.243 | 3.234 | -0.010 | 0.041 | within floor |
| math.op_2a.computed_widening | off | control | 3.197 | 3.172 | -0.025 | 0.179 | within floor |
| math.op_2a.computed_widening | on | control | 3.910 | 3.896 | 0.001 | 0.206 | within floor |
| math.op_2a | native | control | 0.622 | 0.629 | 0.002 | 0.025 | within floor |
| math.op_2a | off | control | 0.565 | 0.568 | 0.004 | 0.032 | within floor |
| math.op_2a | on | target | 1.184 | 1.115 | -0.073 | 0.143 | within floor |
| math.op_2b.computed_widening | native | control | 3.158 | 3.147 | -0.014 | 0.061 | within floor |
| math.op_2b.computed_widening | off | control | 3.097 | 3.107 | 0.015 | 0.168 | within floor |
| math.op_2b.computed_widening | on | control | 3.751 | 3.762 | 0.018 | 0.028 | within floor |
| math.op_2b | native | control | 0.562 | 0.571 | 0.009 | 0.020 | within floor |
| math.op_2b | off | control | 0.479 | 0.500 | 0.008 | 0.020 | within floor |
| math.op_2b | on | target | 1.027 | 0.958 | -0.054 | 0.098 | within floor |
| math.op_2d.computed_widening | native | control | 3.153 | 3.146 | -0.007 | 0.144 | within floor |
| math.op_2d.computed_widening | off | control | 3.099 | 3.089 | -0.013 | 0.170 | within floor |
| math.op_2d.computed_widening | on | control | 3.765 | 3.771 | 0.005 | 0.021 | within floor |
| math.op_2d | native | control | 0.564 | 0.563 | 0.001 | 0.027 | within floor |
| math.op_2d | off | control | 0.480 | 0.484 | 0.002 | 0.042 | within floor |
| math.op_2d | on | target | 1.029 | 0.975 | -0.053 | 0.045 | faster |
| math.try_add.computed_widening | native | control | 3.158 | 3.146 | -0.007 | 0.067 | within floor |
| math.try_add.computed_widening | off | control | 3.758 | 3.756 | 0.007 | 0.120 | within floor |
| math.try_add.computed_widening | on | control | 3.755 | 3.749 | 0.002 | 0.103 | within floor |
| math.try_add | native | control | 0.559 | 0.565 | 0.007 | 0.016 | within floor |
| math.try_add | off | target | 1.023 | 0.978 | -0.042 | 0.120 | within floor |
| math.try_add | on | target | 1.028 | 0.957 | -0.062 | 0.043 | faster |
| math.try_multiply.computed_widening | native | control | 3.240 | 3.231 | -0.015 | 0.053 | within floor |
| math.try_multiply.computed_widening | off | control | 3.906 | 3.911 | -0.004 | 0.107 | within floor |
| math.try_multiply.computed_widening | on | control | 3.903 | 3.905 | -0.002 | 0.136 | within floor |
| math.try_multiply | native | control | 0.630 | 0.625 | -0.004 | 0.022 | within floor |
| math.try_multiply | off | target | 1.166 | 1.130 | -0.041 | 0.028 | faster |
| math.try_multiply | on | target | 1.170 | 1.135 | -0.047 | 0.026 | faster |
| math.try_subtract.computed_widening | native | control | 3.159 | 3.149 | -0.009 | 0.032 | within floor |
| math.try_subtract.computed_widening | off | control | 3.763 | 3.758 | -0.004 | 0.070 | within floor |
| math.try_subtract.computed_widening | on | control | 3.757 | 3.754 | -0.002 | 0.083 | within floor |
| math.try_subtract | native | control | 0.547 | 0.566 | 0.008 | 0.055 | within floor |
| math.try_subtract | off | target | 1.021 | 0.986 | -0.027 | 0.036 | within floor |
| math.try_subtract | on | target | 1.018 | 0.996 | 0.002 | 0.037 | within floor |

## Decision

Hold the candidate on `perf/1412-checked-widening-annotation`. The comparison misses the merge rule.
No targeted ANSI mode cleared its improvement floor for op_2a, op_2b, try_subtract.

A difference within its floor is not resolvable on Apple Silicon.

Baseline `580b2edaa2c26e0807de7a60010f82c85ac3dc10`. Candidate `6addb5271e79f3ac0380601799c9088825d9d561`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 16,524 samples from 1,836 processes.

See the [preregistered protocol](../second_round_168/1412-checked-widening-annotation.md), [cell medians and native gaps](second-round-1412-checked-widening-annotation-cells.csv), [typed results](second-round-1412-checked-widening-annotation-proof.json.gz), [power record](second-round-1412-checked-widening-annotation-session.json.gz), [raw samples](second-round-1412-checked-widening-annotation-samples.jsonl.gz).

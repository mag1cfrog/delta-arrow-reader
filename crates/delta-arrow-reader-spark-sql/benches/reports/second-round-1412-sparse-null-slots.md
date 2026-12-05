# Clear sparse BIGINT NULL slots by word

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

For BIGINT results with at most one NULL in eight rows, the checked kernel walks the missing bits of each logical validity word and writes zero into those slots. It masks the short tail. The original range fill serves dense masks and other signed widths.

The two release binaries matched 66 of 66 full row and executed-type references. Each check read one million input rows. The focused Arrow differential compares the complete physical value buffers and validity, including nonzero hidden input values, for distinct input bitmap offsets, sparse and dense masks and lengths on either side of a word boundary. Existing checked and TRY tests exercise both ANSI settings, signed limits and the original overflow fallback.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| array.sequence | native | control | 9.883 | 9.889 | 0.022 | 0.348 | within floor |
| array.sequence | off | control | 18.642 | 19.049 | 0.407 | 0.481 | within floor |
| array.sequence | on | control | 18.845 | 19.374 | 0.500 | 0.440 | slower |
| lambda.aggregate | off | control | 43.097 | 43.150 | 0.027 | 1.247 | within floor |
| lambda.aggregate | on | control | 43.288 | 43.249 | 0.035 | 0.596 | within floor |
| lambda.reduce | off | control | 43.112 | 43.018 | -0.071 | 0.766 | within floor |
| lambda.reduce | on | control | 43.527 | 43.331 | -0.001 | 0.961 | within floor |
| lambda.transform | off | control | 1.219 | 1.223 | 0.007 | 0.062 | within floor |
| lambda.transform | on | control | 13.629 | 13.622 | -0.024 | 0.576 | within floor |
| map.map | native | control | 219.981 | 221.215 | 1.207 | 3.407 | within floor |
| map.map | off | control | 152.669 | 152.309 | 0.114 | 2.613 | within floor |
| map.map | on | control | 152.111 | 152.871 | 0.272 | 4.526 | within floor |
| map.map_from_arrays | native | control | 220.309 | 220.855 | 0.557 | 3.822 | within floor |
| map.map_from_arrays | off | control | 151.872 | 152.026 | 0.154 | 2.944 | within floor |
| map.map_from_arrays | on | control | 152.291 | 152.241 | -0.188 | 2.132 | within floor |
| math.op_2a | native | control | 0.623 | 0.626 | 0.002 | 0.034 | within floor |
| math.op_2a | off | control | 0.563 | 0.566 | 0.003 | 0.039 | within floor |
| math.op_2a | on | target | 1.173 | 1.082 | -0.105 | 0.049 | faster |
| math.op_2b | native | control | 0.562 | 0.563 | 0.001 | 0.028 | within floor |
| math.op_2b | off | control | 0.510 | 0.513 | 0.017 | 0.041 | within floor |
| math.op_2b | on | target | 1.017 | 0.929 | -0.072 | 0.158 | within floor |
| math.op_2d | native | control | 0.567 | 0.564 | -0.001 | 0.018 | within floor |
| math.op_2d | off | control | 0.485 | 0.506 | 0.023 | 0.050 | within floor |
| math.op_2d | on | target | 1.030 | 0.924 | -0.116 | 0.162 | within floor |
| math.try_add | native | control | 0.563 | 0.562 | 0.003 | 0.020 | within floor |
| math.try_add | off | target | 1.028 | 0.926 | -0.095 | 0.126 | within floor |
| math.try_add | on | target | 1.036 | 0.933 | -0.105 | 0.154 | within floor |
| math.try_multiply | native | control | 0.625 | 0.626 | 0.002 | 0.031 | within floor |
| math.try_multiply | off | target | 1.165 | 1.075 | -0.099 | 0.083 | faster |
| math.try_multiply | on | target | 1.203 | 1.087 | -0.106 | 0.137 | within floor |
| math.try_subtract | native | control | 0.566 | 0.545 | -0.011 | 0.089 | within floor |
| math.try_subtract | off | target | 1.017 | 0.911 | -0.115 | 0.043 | faster |
| math.try_subtract | on | target | 1.012 | 0.921 | -0.091 | 0.048 | faster |

## Decision

scalar.array.sequence/spark-on. The two plans run the same Int32 SEQUENCE with a scalar right operand in checked addition. Both lazy sequence evaluators directly call evaluate_int_sequence_lambdas at instruction 187. That executed callee has 701 and 411 instructions and different stack frames from entry. Its selected-row lambda callee has 222 and 81 instructions. The checked UDF, lazy sequence and two physical expression states keep the same sizes and alignments. The control executes different instructions, so its timing gate stands. [Instruction and state comparison](second-round-1412-sparse-null-slots-layout.json.gz).

Hold the candidate on `perf/1412-sparse-null-slots`. The comparison misses the merge rule.
No targeted ANSI mode cleared its improvement floor for op_2b, op_2d, try_add.
At least one slower control executes different code in the two builds.

A difference within its floor is not resolvable on Apple Silicon.

Baseline `580b2edaa2c26e0807de7a60010f82c85ac3dc10`. Candidate `02a135764692e634a73969cdc27c72f9f88413af`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 10,692 samples from 1,188 processes.

See the [preregistered protocol](../second_round_168/1412-sparse-null-slots.md), [cell medians and native gaps](second-round-1412-sparse-null-slots-cells.csv), [typed results](second-round-1412-sparse-null-slots-proof.json.gz), [power record](second-round-1412-sparse-null-slots-session.json.gz), [raw samples](second-round-1412-sparse-null-slots-samples.jsonl.gz).

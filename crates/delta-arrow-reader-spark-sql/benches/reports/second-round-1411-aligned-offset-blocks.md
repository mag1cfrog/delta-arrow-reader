# Check BIGINT list alignment in offset blocks

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Both generators spend about 0.37 to 0.39 ns per input row testing each unit step before expansion. Accumulate comparisons inside a fixed block and stop after the first non-unit block.

The two release binaries matched 42 of 42 full row and executed-type references. Each check read one million input rows. Review checked the one-position shift between the two slices and the last partial block. The differential compares the predicate with the original at every possible mismatch position around two block boundaries. The fork test also compares full output, types and fallback with general expansion on sliced nullable inputs. An independent source review requested isolated two-child and zero-child lists at every breakpoint. The checked-in predicate test covers both.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| generator.generator.explode | native | control | 15.925 | 15.892 | -0.031 | 0.348 | within floor |
| generator.generator.explode | off | control | 15.909 | 16.060 | 0.174 | 0.567 | within floor |
| generator.generator.explode | on | control | 15.948 | 15.985 | 0.121 | 0.541 | within floor |
| generator.generator.explode_outer | off | control | 61.014 | 61.698 | 0.548 | 2.051 | within floor |
| generator.generator.explode_outer | on | control | 61.239 | 61.267 | 0.195 | 0.532 | within floor |
| generator.generator.inline | native | control | 1.697 | 1.703 | -0.000 | 0.133 | within floor |
| generator.generator.inline | off | target | 2.122 | 1.815 | -0.306 | 0.298 | faster |
| generator.generator.inline | on | target | 2.114 | 1.815 | -0.299 | 0.066 | faster |
| generator.generator.inline_outer | native | control | 0.046 | 0.047 | 0.001 | 0.002 | within floor |
| generator.generator.inline_outer | off | target | 0.805 | 0.485 | -0.321 | 0.017 | faster |
| generator.generator.inline_outer | on | target | 0.805 | 0.482 | -0.323 | 0.026 | faster |
| generator.generator.posexplode | off | control | 21.081 | 21.505 | 0.336 | 0.229 | slower |
| generator.generator.posexplode | on | control | 21.043 | 21.323 | 0.380 | 0.336 | slower |
| generator.generator.posexplode_outer | off | control | 68.291 | 68.653 | 0.362 | 0.708 | within floor |
| generator.generator.posexplode_outer | on | control | 68.030 | 68.464 | 0.523 | 0.702 | within floor |
| generator.generator.stack | native | control | 43.297 | 43.523 | 0.249 | 0.650 | within floor |
| generator.generator.stack | off | control | 43.161 | 43.360 | 0.166 | 0.201 | within floor |
| generator.generator.stack | on | control | 43.264 | 43.475 | 0.216 | 1.154 | within floor |
| generator.generator.unnest_aligned_bigint | native | control | 15.965 | 15.614 | -0.292 | 0.338 | within floor |
| generator.generator.unnest_aligned_bigint | off | control | 15.917 | 15.600 | -0.300 | 0.130 | faster |
| generator.generator.unnest_aligned_bigint | on | control | 15.886 | 15.626 | -0.298 | 0.127 | faster |

## Decision

2 controls. POSEXPLODE uses UnnestExec on the array of position/value structs. Both stream vtables dispatch poll_next (+24) to a four-instruction wrapper which branches directly to poll_next_impl at instruction 3. That routine has 2,978 and 3,090 instructions. At instruction 7, before the first conditional branch, its stack allocation changes from 1,456 to 1,488 bytes. UnnestExec retains a 120-byte state and UnnestStream a 176-byte state, both aligned to 8. The changed prologue executes even on the general fallback. Both control gates stand. [Instruction and state comparison](second-round-1411-aligned-offset-blocks-layout.json.gz).

Hold the candidate on `perf/1411-aligned-offset-blocks`. The comparison misses the merge rule.
At least one slower control executes different code in the two builds.

A difference within its floor is not resolvable on Apple Silicon.

Baseline `580b2edaa2c26e0807de7a60010f82c85ac3dc10`. Candidate `9f081631003dec366f2ade4fdb34158a8cc28ef7`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 6,804 samples from 756 processes.

See the [preregistered protocol](../second_round_168/1411-aligned-offset-blocks.md), [cell medians and native gaps](second-round-1411-aligned-offset-blocks-cells.csv), [typed results](second-round-1411-aligned-offset-blocks-proof.json.gz), [power record](second-round-1411-aligned-offset-blocks-session.json.gz), [raw samples](second-round-1411-aligned-offset-blocks-samples.jsonl.gz).

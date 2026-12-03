# FLATTEN with nullable inner lists

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The candidate counts valid bits in the inner-list bitmap for the same visible ranges as the original guard.

The two release binaries matched 30 of 30 full row and executed-type references. Each check read one million input rows. The direct differential compares the guard with each visible parent's list across all slices of a fixture with a nonzero child bitmap offset, for both List and LargeList offsets. It covers empty runs and hidden and visible NULLs. Review checked the bitmap offset, the parent range endpoints, and the unchanged fallback for a visible inner NULL. The frozen 633-case function manifest has one FLATTEN statement. Existing Spark 4.2.0 references cover both ANSI modes, including visible inner NULLs and errors. In the pinned Arrow 58.4.0 implementation, the old NULL count subtracts this same valid-bit count from the range length.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| flatten | native | control | 0.900 | 0.895 | -0.005 | 0.070 | within floor |
| flatten | off | target | 1.565 | 1.417 | -0.142 | 0.042 | faster |
| flatten | on | target | 1.568 | 1.424 | -0.145 | 0.023 | faster |
| sequence.bigint | native | control | 8.597 | 8.610 | -0.009 | 0.626 | within floor |
| sequence.bigint | off | control | 26.872 | 26.729 | -0.056 | 0.372 | within floor |
| sequence.bigint | on | control | 26.695 | 26.979 | 0.298 | 0.147 | slower |
| sequence.descending | native | control | 10.345 | 10.351 | 0.017 | 0.250 | within floor |
| sequence.descending | off | control | 19.339 | 19.322 | 0.004 | 0.326 | within floor |
| sequence.descending | on | control | 19.528 | 19.516 | -0.010 | 0.313 | within floor |
| sequence.nonnull | native | control | 11.670 | 11.672 | 0.003 | 0.473 | within floor |
| sequence.nonnull | off | control | 10.575 | 10.579 | 0.011 | 0.372 | within floor |
| sequence.nonnull | on | control | 10.804 | 10.776 | -0.018 | 0.273 | within floor |
| sequence | native | control | 9.888 | 9.882 | -0.034 | 0.248 | within floor |
| sequence | off | control | 19.029 | 19.095 | 0.033 | 0.230 | within floor |
| sequence | on | control | 19.304 | 19.310 | 0.030 | 0.385 | within floor |

## Decision

scalar.array.sequence.bigint/spark-on. The BIGINT control is a build-layout shift. The linked comparison matched 259 routine bodies (77,918 instructions) and 71 state records for 12 types. The checked-add operand points to the same empty string and the following 4,096 bytes match. [Instruction and state comparison](second-round-1410-flatten-validity-layout.json.gz).

The candidate meets the merge rule.

Baseline `f6cc71c997b6ef69c4f60fd0fa37ba021175ceca`. Candidate `ae8af0f4867ce19b093ddf13c37f50a5539d39a1`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 4,860 samples from 540 processes.

See the [preregistered protocol](../second_round_168/1410-flatten-validity.md), [cell medians and native gaps](second-round-1410-flatten-validity-cells.csv), [typed results](second-round-1410-flatten-validity-proof.json.gz), [power record](second-round-1410-flatten-validity-session.json.gz), [raw samples](second-round-1410-flatten-validity-samples.jsonl.gz).

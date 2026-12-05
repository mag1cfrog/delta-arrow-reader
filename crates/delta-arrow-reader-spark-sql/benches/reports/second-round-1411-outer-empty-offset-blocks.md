# Check outer list emptiness in offset blocks

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

INLINE_OUTER spends about 0.34 ns per input row looking for an empty list before projection. Compare adjacent offsets in blocks and use the original mask builder to combine empty-list and parent validity.

The two release binaries matched 18 of 18 full row and executed-type references. Each check read one million input rows. Review checked that a list with two or more children is nonempty, slices may start at positive offsets, and adjacent pairs crossing a block boundary are included. The original mask builder and child validity rules handle every detected empty list.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| generator.generator.inline | native | control | 1.699 | 1.696 | -0.001 | 0.076 | within floor |
| generator.generator.inline | off | control | 2.113 | 2.097 | -0.008 | 0.070 | within floor |
| generator.generator.inline | on | control | 2.114 | 2.105 | 0.001 | 0.123 | within floor |
| generator.generator.inline_outer | native | control | 0.046 | 0.047 | 0.001 | 0.004 | within floor |
| generator.generator.inline_outer | off | target | 0.808 | 0.589 | -0.218 | 0.031 | faster |
| generator.generator.inline_outer | on | target | 0.803 | 0.588 | -0.213 | 0.034 | faster |
| generator.generator.stack | native | control | 43.461 | 43.139 | -0.348 | 1.411 | within floor |
| generator.generator.stack | off | control | 43.145 | 42.914 | -0.265 | 0.328 | within floor |
| generator.generator.stack | on | control | 43.131 | 42.824 | -0.364 | 0.856 | within floor |

## Decision

The candidate meets the merge rule.

A difference within its floor is not resolvable on Apple Silicon.

Baseline `580b2edaa2c26e0807de7a60010f82c85ac3dc10`. Candidate `67a5870b2070cb6f85760b3023618d498d55bbd3`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 2,916 samples from 324 processes.

See the [preregistered protocol](../second_round_168/1411-outer-empty-offset-blocks.md), [cell medians and native gaps](second-round-1411-outer-empty-offset-blocks-cells.csv), [typed results](second-round-1411-outer-empty-offset-blocks-proof.json.gz), [power record](second-round-1411-outer-empty-offset-blocks-session.json.gz), [raw samples](second-round-1411-outer-empty-offset-blocks-samples.jsonl.gz).

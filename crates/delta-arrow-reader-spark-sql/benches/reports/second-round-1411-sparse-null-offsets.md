# Check sparse NULL offsets in contiguous UTF-8 conversions

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

For contiguous arrays with at most one NULL per eight rows on average, the shared guard walks logical bitmap words and checks the adjacent offsets for each NULL slot. Denser inputs use the original NULL-run check.

The two release binaries matched 24 of 24 full row and executed-type references. Each check read one million input rows. The source and SQL reviews verified that offset slices and the logical bitmap use the same row indices. The final word masks padding and both Arrow offset widths use the same condition. The focused differential checks sparse and dense paths around the density threshold, unaligned slices, empty tails and hidden payloads. Binary TO_CHAR and TO_VARCHAR use the same decoder, and the ENCODE control uses the shared guard.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| string.decode.to_char | native | control | 0.900 | 0.905 | 0.007 | 0.063 | within floor |
| string.decode.to_char | off | control | 1.022 | 0.950 | -0.070 | 0.030 | faster |
| string.decode.to_char | on | control | 1.026 | 0.949 | -0.078 | 0.036 | faster |
| string.decode.to_varchar | native | control | 0.904 | 0.904 | -0.001 | 0.094 | within floor |
| string.decode.to_varchar | off | control | 1.025 | 0.953 | -0.075 | 0.040 | faster |
| string.decode.to_varchar | on | control | 1.019 | 0.953 | -0.059 | 0.026 | faster |
| string.decode | native | control | 0.906 | 0.907 | 0.000 | 0.040 | within floor |
| string.decode | off | target | 1.027 | 0.955 | -0.076 | 0.073 | faster |
| string.decode | on | target | 1.026 | 0.954 | -0.073 | 0.055 | faster |
| string.encode | native | control | 0.072 | 0.072 | 0.000 | 0.003 | within floor |
| string.encode | off | control | 0.192 | 0.094 | -0.099 | 0.029 | faster |
| string.encode | on | control | 0.192 | 0.089 | -0.102 | 0.026 | faster |

## Decision

The candidate meets the merge rule.

Baseline `65e169ac85a6c7bb5043b4b8d8082b9b4acdfb3b`. Candidate `9fb95ba8fb1dc2048b1197cec9420a28ea98b022`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 3,888 samples from 432 processes.

See the [preregistered protocol](../second_round_168/1411-sparse-null-offsets.md), [cell medians and native gaps](second-round-1411-sparse-null-offsets-cells.csv), [typed results](second-round-1411-sparse-null-offsets-proof.json.gz), [entry points and malformed UTF-8](second-round-1411-sparse-null-offsets-boundaries.json.gz), [power record](second-round-1411-sparse-null-offsets-session.json.gz), [raw samples](second-round-1411-sparse-null-offsets-samples.jsonl.gz).

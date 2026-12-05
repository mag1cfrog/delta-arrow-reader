# Bind the UTF-8 charset in ENCODE on Utf8 columns

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The measured ENCODE prepares two argument fields on each batch even when the charset is a UTF-8 literal. Bind that literal in the optimized function and retain the existing buffer and fallback implementations.

The two release binaries matched 24 of 24 full row and executed-type references. Each check read one million input rows. The rewrite admits a resolved Utf8 column and its validated literal. Review checked the original expression name, Binary return field, nullable output and per-NULL byte offsets on sliced arrays. The original encoder handles hidden bytes. Mixed-case and dynamic charsets exercise both plans. A separate public-planner comparison checks field names, nullability, metadata and rows for literal, row-dependent and typed NULL charsets in both ANSI modes.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| string.decode | native | control | 0.903 | 0.903 | -0.001 | 0.043 | within floor |
| string.decode | off | control | 0.948 | 0.948 | -0.004 | 0.044 | within floor |
| string.decode | on | control | 0.960 | 0.951 | -0.008 | 0.023 | within floor |
| string.encode | native | control | 0.071 | 0.071 | 0.001 | 0.004 | within floor |
| string.encode | off | target | 0.089 | 0.085 | -0.004 | 0.015 | within floor |
| string.encode | on | target | 0.092 | 0.085 | -0.003 | 0.006 | within floor |
| second_round.encode_dynamic_charset | native | control | 0.072 | 0.071 | -0.001 | 0.001 | faster |
| second_round.encode_dynamic_charset | off | control | 55.319 | 55.316 | 0.027 | 1.559 | within floor |
| second_round.encode_dynamic_charset | on | control | 55.397 | 55.381 | 0.013 | 1.754 | within floor |
| second_round.encode_mixed_literal | native | control | 0.071 | 0.071 | -0.000 | 0.002 | within floor |
| second_round.encode_mixed_literal | off | target | 0.091 | 0.088 | -0.003 | 0.010 | within floor |
| second_round.encode_mixed_literal | on | target | 0.087 | 0.084 | -0.004 | 0.011 | within floor |

## Decision

Hold the candidate on `perf/1411-encode-literal-charset`. The comparison misses the merge rule.
No targeted ANSI mode cleared its improvement floor for scalar.string.encode, second_round.encode_mixed_literal.

A difference within its floor is not resolvable on Apple Silicon.

Baseline `67a5870b2070cb6f85760b3023618d498d55bbd3`. Candidate `d556edf19d7bd206b7bc89bbbcebe68601c0af1f`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 3,888 samples from 432 processes.

See the [preregistered protocol](../second_round_168/1411-encode-literal-charset.md), [cell medians and native gaps](second-round-1411-encode-literal-charset-cells.csv), [typed results](second-round-1411-encode-literal-charset-proof.json.gz), [power record](second-round-1411-encode-literal-charset-session.json.gz), [raw samples](second-round-1411-encode-literal-charset-samples.jsonl.gz).

All twelve additional public-planner cases matched on the complete analyzed and executed field, source metadata behavior and decoded rows in both ANSI modes. Only the literal column cases used the bound function. [Field captures](second-round-1411-encode-literal-charset-fields.json.gz).

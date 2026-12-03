# One subtraction for BIGINT complement on a scan column

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The projection rewrite traces the BIGINT operand to a table scan before replacing the extra negation with -1 minus the column. A derived scalar and an unknown origin keep the original expression.

The two release binaries matched 18 of 18 full row and executed-type references. Each check read one million input rows. The source review identified the difference between wrapping array negation and checked scalar negation. The scan-origin guard addresses that case. The differential covers both column limits, NULLs, a computed-column fallback and a minimum-valued derived scalar in both ANSI modes.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| bitwise.op_7e.computed | native | control | 3.391 | 3.323 | 0.009 | 0.268 | within floor |
| bitwise.op_7e.computed | off | control | 3.445 | 3.634 | 0.008 | 0.186 | within floor |
| bitwise.op_7e.computed | on | control | 3.316 | 3.390 | 0.109 | 1.677 | within floor |
| bitwise.op_7e | native | control | 0.358 | 0.352 | -0.031 | 0.096 | within floor |
| bitwise.op_7e | off | target | 0.432 | 0.329 | -0.108 | 0.230 | within floor |
| bitwise.op_7e | on | target | 0.569 | 0.304 | -0.211 | 0.200 | faster |
| math.negative | native | control | 0.330 | 0.359 | 0.031 | 0.247 | within floor |
| math.negative | off | control | 0.309 | 0.299 | 0.011 | 0.158 | within floor |
| math.negative | on | control | 0.399 | 0.444 | 0.032 | 0.149 | within floor |

## Decision

The candidate meets the merge rule.

Baseline `65ba431b857ea36bd5da0a23788d52d98f72e4f9`. Candidate `65e169ac85a6c7bb5043b4b8d8082b9b4acdfb3b`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 2,916 samples from 324 processes.

See the [preregistered protocol](../second_round_168/1412-bigint-complement.md), [cell medians and native gaps](second-round-1412-bigint-complement-cells.csv), [typed results](second-round-1412-bigint-complement-proof.json.gz), [power record](second-round-1412-bigint-complement-session.json.gz), [raw samples](second-round-1412-bigint-complement-samples.jsonl.gz).

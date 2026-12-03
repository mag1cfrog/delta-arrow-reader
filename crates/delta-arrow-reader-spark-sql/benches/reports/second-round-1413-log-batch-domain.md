# Logarithm arguments share batches whose minimum is positive

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The result shares its original values and validity when every valid Float64 compares greater than positive zero. Other batches and scalar arguments keep the existing comparison.

The two release binaries matched 60 of 60 full row and executed-type references. Each check read one million input rows. Arrow ignores invalid payloads in its minimum and orders floating point values with total_cmp, as its Gt kernel does. The existing SQL differential checks Float64 bits and types against CASE in both ANSI modes on mixed signs, signed zeros, infinities and NaNs. The five mixed-domain controls replace old NULLs with an input whose required result is still NULL.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| math.ln.mixed_domain | native | control | 3.411 | 3.426 | 0.021 | 0.101 | within floor |
| math.ln.mixed_domain | off | control | 6.008 | 6.723 | 0.710 | 0.176 | slower |
| math.ln.mixed_domain | on | control | 6.015 | 6.720 | 0.694 | 0.224 | slower |
| math.ln | native | control | 3.404 | 3.430 | 0.014 | 0.156 | within floor |
| math.ln | off | target | 3.683 | 5.169 | 1.493 | 0.175 | slower |
| math.ln | on | target | 3.684 | 5.179 | 1.491 | 0.103 | slower |
| math.log.mixed_domain | native | control | 3.575 | 3.580 | 0.004 | 0.154 | within floor |
| math.log.mixed_domain | off | control | 6.205 | 6.899 | 0.685 | 0.183 | slower |
| math.log.mixed_domain | on | control | 6.174 | 6.902 | 0.724 | 0.222 | slower |
| math.log | native | control | 3.594 | 3.590 | -0.001 | 0.107 | within floor |
| math.log | off | target | 3.869 | 5.341 | 1.472 | 0.333 | slower |
| math.log | on | target | 3.858 | 5.330 | 1.472 | 0.122 | slower |
| math.log10.mixed_domain | native | control | 3.671 | 3.667 | 0.000 | 0.328 | within floor |
| math.log10.mixed_domain | off | control | 6.270 | 6.974 | 0.695 | 0.069 | slower |
| math.log10.mixed_domain | on | control | 6.271 | 6.981 | 0.695 | 0.069 | slower |
| math.log10 | native | control | 3.688 | 3.666 | -0.011 | 0.099 | within floor |
| math.log10 | off | target | 3.934 | 5.406 | 1.477 | 0.350 | slower |
| math.log10 | on | target | 3.941 | 5.401 | 1.469 | 0.364 | slower |
| math.log1p.mixed_domain | native | control | 5.945 | 5.930 | -0.003 | 0.062 | within floor |
| math.log1p.mixed_domain | off | control | 8.723 | 9.422 | 0.698 | 0.241 | slower |
| math.log1p.mixed_domain | on | control | 8.718 | 9.422 | 0.704 | 0.161 | slower |
| math.log1p | native | control | 5.946 | 5.966 | 0.004 | 0.180 | within floor |
| math.log1p | off | target | 6.163 | 7.651 | 1.499 | 0.182 | slower |
| math.log1p | on | target | 6.154 | 7.659 | 1.505 | 0.178 | slower |
| math.log2.mixed_domain | native | control | 3.398 | 3.401 | 0.002 | 0.099 | within floor |
| math.log2.mixed_domain | off | control | 6.013 | 6.746 | 0.730 | 0.138 | slower |
| math.log2.mixed_domain | on | control | 6.015 | 6.748 | 0.755 | 0.248 | slower |
| math.log2 | native | control | 3.398 | 3.406 | 0.011 | 0.145 | within floor |
| math.log2 | off | target | 3.665 | 5.149 | 1.498 | 0.122 | slower |
| math.log2 | on | target | 3.669 | 5.147 | 1.490 | 0.175 | slower |

## Decision

All 10 mixed-domain controls. The shared positive-domain evaluator changes from 792 to 850 instructions. The candidate calls Arrow's batch aggregate before its original elementwise comparison. The mixed-domain rows execute both operations, so their timing gates stand. [Instruction and state comparison](second-round-1413-log-batch-domain-layout.json.gz).

Hold the candidate on `perf/1413-log-batch-domain`. The comparison misses the merge rule.

Baseline `8defadaa2608637c791d9a04fbed4b8fbb72de56`. Candidate `6e7f40b2e9594dafdfb9d6a51ab24af9520615d8`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 9,720 samples from 1,080 processes.

See the [preregistered protocol](../second_round_168/1413-log-batch-domain.md), [cell medians and native gaps](second-round-1413-log-batch-domain-cells.csv), [typed results](second-round-1413-log-batch-domain-proof.json.gz), [power record](second-round-1413-log-batch-domain-session.json.gz), [raw samples](second-round-1413-log-batch-domain-samples.jsonl.gz).

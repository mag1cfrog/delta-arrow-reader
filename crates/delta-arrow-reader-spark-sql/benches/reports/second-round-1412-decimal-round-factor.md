# Prepare Decimal128 rounding factors once per array

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The Spark wrapper computes the scalar power of ten and half threshold once for a Decimal128 array. On a nonnegative target equal to the output scale, it rounds each coefficient using the truncated quotient and signed remainder. The existing ROUND kernel handles other shapes.

The two release binaries matched 36 of 36 full row and executed-type references. Each check read one million input rows. Source review checked the fallback order, nullable buffers and precision-38 result validation. The factor is at least ten, so both the product of the truncated quotient and the rounded quotient fit in i128, including masked extreme values. The differential compares the original RoundFunc and Spark wrapper on both sides of signed ties, full precision, hidden extremes, sliced masks, empty arrays and fallback scales in both ANSI modes.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| conversion.decimal.lower_scale | native | control | 15.220 | 15.143 | -0.049 | 0.427 | within floor |
| conversion.decimal.lower_scale | off | control | 10.477 | 9.147 | -1.449 | 0.264 | faster |
| conversion.decimal.lower_scale | on | control | 10.828 | 9.486 | -1.395 | 0.295 | faster |
| conversion.decimal.same_scale | native | control | 11.090 | 10.911 | -0.043 | 0.305 | within floor |
| conversion.decimal.same_scale | off | control | 6.398 | 6.516 | 0.065 | 0.292 | within floor |
| conversion.decimal.same_scale | on | control | 6.955 | 6.917 | 0.167 | 1.851 | within floor |
| conversion.decimal | native | control | 3.404 | 3.449 | 0.017 | 0.296 | within floor |
| conversion.decimal | off | control | 2.944 | 2.993 | -0.013 | 0.259 | within floor |
| conversion.decimal | on | control | 3.349 | 3.466 | 0.135 | 0.286 | within floor |
| math.rint | native | control | 1.120 | 1.114 | -0.006 | 0.948 | within floor |
| math.rint | off | control | 1.040 | 1.099 | 0.006 | 0.130 | within floor |
| math.rint | on | control | 1.032 | 1.079 | 0.028 | 0.166 | within floor |
| math.round | native | control | 1.151 | 1.091 | -0.060 | 0.103 | within floor |
| math.round | off | control | 1.106 | 1.196 | 0.103 | 0.145 | within floor |
| math.round | on | control | 1.056 | 1.058 | -0.002 | 0.180 | within floor |
| shape.decimal_division_round | native | control | 20.088 | 20.171 | 0.252 | 0.533 | within floor |
| shape.decimal_division_round | off | target | 22.068 | 20.770 | -1.264 | 0.577 | faster |
| shape.decimal_division_round | on | target | 22.160 | 20.983 | -1.075 | 0.863 | faster |

## Decision

The candidate meets the merge rule.

Baseline `1603578ef853fafb0ba5932532c25751febe1a4d`. Candidate `65ba431b857ea36bd5da0a23788d52d98f72e4f9`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 5,832 samples from 648 processes.

See the [preregistered protocol](../second_round_168/1412-decimal-round-factor.md), [cell medians and native gaps](second-round-1412-decimal-round-factor-cells.csv), [typed results](second-round-1412-decimal-round-factor-proof.json.gz), [power record](second-round-1412-decimal-round-factor-session.json.gz), [raw samples](second-round-1412-decimal-round-factor-samples.jsonl.gz).

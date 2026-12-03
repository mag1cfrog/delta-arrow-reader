# Group B arithmetic costs

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The ordinary and observed releases matched 60 of 60 full references. Each of the ten statements read one million rows. TRY_SUM returned one row and the other nine statements each returned one million. [Typed output checks and physical plans](second-round-1412-group-b-proof.json.gz).

## Apple Silicon, native macOS

The ordinary release determines the gap to native. Each time is in ns per input row above projection. The gap is paired within a block.

| Function | ANSI | Spark | Native | Paired gap | Native A/A floor | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| DECIMAL_DIVISION_ROUND | off | 21.377 | 19.471 | 1.926 | 0.438 | slower |
| DECIMAL_DIVISION_ROUND | on | 21.392 | 19.471 | 1.921 | 0.438 | slower |
| HEX | off | 10.002 | 8.255 | 1.743 | 0.268 | slower |
| HEX | on | 9.977 | 8.255 | 1.730 | 0.268 | slower |
| TRY_SUM | off | 0.765 | 0.376 | 0.389 | 0.008 | slower |
| TRY_SUM | on | 0.768 | 0.376 | 0.393 | 0.008 | slower |
| OP_25 | off | 1.530 | 1.350 | 0.181 | 0.024 | slower |
| OP_25 | on | 1.299 | 1.350 | -0.051 | 0.024 | faster |
| TRY_MOD | off | 1.530 | 1.346 | 0.183 | 0.011 | slower |
| TRY_MOD | on | 1.530 | 1.346 | 0.181 | 0.011 | slower |
| OP_2F | off | 1.869 | 1.727 | 0.141 | 0.022 | slower |
| OP_2F | on | 1.811 | 1.727 | 0.083 | 0.022 | slower |
| TRY_DIVIDE | off | 1.193 | 1.068 | 0.127 | 0.024 | slower |
| TRY_DIVIDE | on | 1.193 | 1.068 | 0.128 | 0.024 | slower |
| OP_7E | off | 0.397 | 0.274 | 0.123 | 0.042 | slower |
| OP_7E | on | 0.399 | 0.274 | 0.129 | 0.042 | slower |
| MOD | off | 1.465 | 1.355 | 0.115 | 0.014 | slower |
| MOD | on | 1.277 | 1.355 | -0.076 | 0.014 | faster |
| NEGATIVE | off | 0.229 | 0.254 | -0.025 | 0.044 | within floor |
| NEGATIVE | on | 0.311 | 0.254 | 0.054 | 0.044 | slower |

## Attribution

### DECIMAL_DIVISION_ROUND

The fused quotient loop costs 11.796 / 11.799 ns per input row, compared with 7.997 for native division. It uses Spark's intermediate precision and HALF_UP semantics. No wide fallback ran. These intervals include the nullable output builder, so they cannot identify a redundant part of the quotient itself. The ROUND wrapper delegates 8.186 / 8.220 ns to the shared ROUND kernel, compared with 6.207 for native ROUND. For the frozen scalar target the Decimal128 kernel computes the same power of ten and half threshold for every value. Trial one batch-level factor in the Spark decimal wrapper. The cast follow-up below separates the other conversions.

### HEX

The integer formatter and output builder take 10.332 / 10.322 ns per input row. Native TO_HEX takes 7.679 and UPPER 0.466. The formatting replay costs 3.208 / 3.199 after its matching traversal. Small negative values require 16 uppercase digits, and the byte-pair loop rewrites their leading FF bytes one pair at a time. Trial one bulk prefix write in the signed formatter. The append replay costs 10.246 / 10.237 with separately stored byte slices. This includes the replay builder and its different memory access pattern, so it does not establish a 10 ns cost for production appends. Keep it separate from the formatting estimate.

### TRY_SUM

The bounds proof reads the input values at 0.402 / 0.401 ns per row. The subsequent Arrow sum reads them again at 0.343 / 0.343. Native SUM spends 0.356 on its entire update. Single-value updates cost 0.009 in both modes. Trial one combined range proof and subtotal on the guarded batch, keeping the original accumulator for any unproved batch and committing the subtotal only after the proof succeeds.

### OP_25

Legacy integer NULLIF takes 0.202 ns per input row. The checked remainder kernel takes 1.099 on both Spark and native. ANSI on omits the mask and is faster than native in this session. The nullable comparison and generic NULLIF consume the same input validity twice. Trial one shared Spark integer-divisor mask that combines nonzero bits with input validity once and reuses the values buffer. Include the legacy division path. The entire NULLIF interval is an upper bound on the saving.

### TRY_MOD

Both modes first mask zero divisors, at 0.202 / 0.201 ns per input row, then call the checked remainder. Its Arrow kernel takes 1.095 / 1.098, close to native at 1.097. The nullable comparison and generic NULLIF consume the same input validity twice. Trial one shared Spark integer-divisor mask that combines nonzero bits with input validity once and reuses the values buffer. Include the legacy division path. The entire NULLIF interval is an upper bound on the saving.

### OP_2F

In ANSI mode the separate shared-validity divisor check costs 0.156 ns per row before 0.221 for division. Native division takes 0.233. Trial one jointly valid pass for two Float64 arrays that performs the existing zero check and division together. This differs from the previously held direct and block scans, which both retained the following division pass. In legacy mode the integer NULLIF before widening costs 0.213. Its handling is shared with the integer denominator work below.

### TRY_DIVIDE

Both modes cast the Int32 divisor to Float64 and then compute a zero mask. The Spark zero UDF takes 0.191 ns per row, of which 0.136 is the zero test and 0.038 the mask application. The native statement only casts and divides. Trial applying the zero mask while the plain divisor column is still Int32 and then widening to Float64. Preserve ordinary floating divisors, scalar evaluation, signed zeros and NaNs.

### OP_7E

The Spark plan negates the whole BIGINT column and subtracts one. The two Arrow kernels cost 0.193 and 0.196 ns per row with ANSI off, 0.190 and 0.196 with ANSI on. Native uses one subtraction at 0.224. Trial one single-operation complement for a plain BIGINT column, with differential coverage for MIN and MAX and the same physical types and NULLs. Keep the original expression for other inputs.

### MOD

Legacy applies integer NULLIF before widening, at 0.214 ns per input row. The checked remainder takes 1.087, close to native at 1.106. ANSI on omits the mask and is faster than native. The nullable comparison and generic NULLIF consume the same input validity twice. Trial one shared Spark integer-divisor mask that combines nonzero bits with input validity once and reuses the values buffer. Include the legacy division path. The entire NULLIF interval is an upper bound on the saving.

### NEGATIVE

ANSI on scans the raw BIGINT values for MIN at 0.115 ns per row before wrapping negation at 0.136. Native negation takes 0.188. ANSI off is within its native floor. Trial one pass that produces the wrapping values and accumulates a minimum-value flag, retaining the original checked evaluation when the flag is set. Compare hidden and visible MIN values, slices, empty and scalar inputs.

## Session

Nine blocks completed from 2026-12-03T16:15:18.154499+00:00 to 2026-12-03T16:36:24.888955+00:00. The Mac stayed on mains power with its lid open. The session retained 9,720 samples from 1,080 processes.

The [protocol](../second_round_168/1412-group-b.md) preceded the first block. [Observed phase costs, floors and counts](second-round-1412-group-b-phases.csv), [Paired gaps](second-round-1412-group-b-gaps.csv), [Elapsed costs](second-round-1412-group-b-elapsed.csv), [Power record and binary receipts](second-round-1412-group-b-session.json.gz), [Raw samples](second-round-1412-group-b-samples.jsonl.gz).

## Decimal casts on Apple Silicon, native macOS

The first observer groups both decimal-input casts. The [separate protocol](../second_round_168/1412-decimal-casts.md) distinguishes the input column, the divisor, and the final result by their actual types. Each time and A/A floor is in ns per input row.

| ANSI | Cast input | Cost | A/A floor | Rows visited |
| --- | --- | ---: | ---: | ---: |
| off | DECIMAL(15,2) column | 0.025 | 0.009 | 1,000,000 |
| off | integer divisor | 0.682 | 0.021 | 1,000,000 |
| off | DECIMAL(21,2) result | 0.646 | 0.013 | 1,000,000 |
| off | other decimal precision | 0.000 | 0.000 | 0 |
| on | DECIMAL(15,2) column | 0.024 | 0.004 | 1,000,000 |
| on | integer divisor | 0.692 | 0.016 | 1,000,000 |
| on | DECIMAL(21,2) result | 0.649 | 0.010 | 1,000,000 |
| on | other decimal precision | 0.000 | 0.000 | 0 |

Both builds matched all six typed references. This separate session retained 972 samples from 108 processes. [Phases](second-round-1412-decimal-casts-phases.csv), [Ordinary and observed costs](second-round-1412-decimal-casts-elapsed.csv), [Paired gaps](second-round-1412-decimal-casts-gaps.csv), [Typed proof](second-round-1412-decimal-casts-proof.json.gz), [Power and receipts](second-round-1412-decimal-casts-session.json.gz), [Raw samples](second-round-1412-decimal-casts-samples.jsonl.gz).

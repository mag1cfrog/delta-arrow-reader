# Group B costs for eleven remaining functions

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The ordinary and observed releases matched 66 of 66 full references. The two grouping-set statements produced 4,097 rows and the other statements produced one million. Each query read one million input rows. [Typed output checks and physical plans](second-round-1413-group-b-proof.json.gz).

## Apple Silicon, native macOS

The ordinary release determines the gap to native. Each time is in ns per input row above projection. The gap is paired within a block. TRY_TO_BINARY with ANSI on is a control.

| Function | ANSI | Spark | Native | Paired gap | Native A/A floor | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| UNBASE64 | off | 20.551 | 15.770 | 4.837 | 1.427 | slower |
| UNBASE64 | on | 20.560 | 15.770 | 4.794 | 1.427 | slower |
| GROUPING_ID | off | 17.363 | 14.981 | 2.389 | 1.604 | slower |
| GROUPING_ID | on | 17.358 | 14.981 | 2.391 | 1.604 | slower |
| GROUPING | off | 17.360 | 14.974 | 2.398 | 1.391 | slower |
| GROUPING | on | 17.361 | 14.974 | 2.387 | 1.391 | slower |
| SPLIT | off | 25.789 | 24.292 | 1.561 | 0.702 | slower |
| SPLIT | on | 25.735 | 24.292 | 1.457 | 0.702 | slower |
| TRY_TO_BINARY | off | 17.649 | 17.150 | 0.506 | 1.511 | within floor |
| TRY_TO_BINARY | on | 17.631 | 17.150 | 0.531 | 1.511 | within floor |
| ILIKE | off | 3.904 | 3.610 | 0.281 | 0.094 | slower |
| ILIKE | on | 3.910 | 3.610 | 0.295 | 0.094 | slower |
| LOG2 | off | 3.715 | 3.422 | 0.297 | 0.074 | slower |
| LOG2 | on | 3.720 | 3.422 | 0.302 | 0.074 | slower |
| LN | off | 3.674 | 3.403 | 0.277 | 0.029 | slower |
| LN | on | 3.681 | 3.403 | 0.279 | 0.029 | slower |
| LOG | off | 3.851 | 3.582 | 0.264 | 0.043 | slower |
| LOG | on | 3.856 | 3.582 | 0.270 | 0.043 | slower |
| LOG10 | off | 3.950 | 3.680 | 0.266 | 0.034 | slower |
| LOG10 | on | 3.958 | 3.680 | 0.274 | 0.034 | slower |
| LOG1P | off | 6.154 | 5.924 | 0.230 | 0.018 | slower |
| LOG1P | on | 6.172 | 5.924 | 0.252 | 0.018 | slower |

## Attribution

### UNBASE64

The ordinary gap is 4.837 / 4.794 ns per input row (ANSI off / on), with a native floor of 1.427. The observed Spark array loop took 20.046 / 20.240, including the observer. The native decode loop took 10.957. Both paths cast their input, with different physical types. The Spark decoder reuses a row buffer, then appends its bytes to the final Arrow buffer. The [first round](functions-1413-unbase64-buffer.md) already eliminated allocating a new row buffer for each value.

The direct decode succeeded for every sampled non-NULL row; the filtered retry was never called. Each execution sampled 7,813 successes. After subtracting the empty bracket and weighting by the valid fraction, decode accounted for an estimated 3.230 / 3.224 and append for 1.794 / 2.044. Their respective A/A floors were 0.706 / 0.446 and 0.477 / 0.432. Append includes offset and validity bookkeeping as well as copying. The empty bracket took about 17 ns per sampled call. Its subtraction and the fixed sampling position limit the precision of these estimates. Try decoding successful Utf8 rows straight into the final values buffer, keeping the current decoder for unsupported inputs and any failed attempt. Only the ordinary candidate comparison can establish a saving.

### GROUPING_ID

The hidden COUNT(1) update took 2.276 / 2.275 ns per input row, with floors of 0.263 / 0.238. It visited two million positions, once in each grouping set. Native performed no count update. The post-aggregate filter took 0.006 / 0.006. Group interning took 14.808 / 14.813 on Spark and 14.776 on native. Its large inclusive time is shared. Both queries produced 4,097 identical typed rows.

The [earlier trial](functions-1413-grouping-presence.md) simplified the post-aggregate filter. The new cause is accumulating a count per input when the grouping-set guard only needs evidence that a group received a real row. Compare a Spark-private presence accumulator for this hidden aggregate, shared by GROUPING and GROUPING_ID. It must distinguish a synthetic empty group from genuine rows with NULL keys and merge partial states without losing a real group. Keep the original visible aggregates and HAVING evaluation order. A grouping id alone cannot distinguish the two cases.

### GROUPING

The hidden COUNT(1) update took 2.272 / 2.276 ns per input row, with floors of 0.204 / 0.207. It visited two million positions, once in each grouping set. Native performed no count update. The post-aggregate filter took 0.006 / 0.006. Group interning took 14.803 / 14.813 on Spark and 14.765 on native. Its large inclusive time is shared. Both queries produced 4,097 identical typed rows.

The [earlier trial](functions-1413-grouping-presence.md) simplified the post-aggregate filter. The new cause is accumulating a count per input when the grouping-set guard only needs evidence that a group received a real row. Compare a Spark-private presence accumulator for this hidden aggregate, shared by GROUPING and GROUPING_ID. It must distinguish a synthetic empty group from genuine rows with NULL keys and merge partial states without losing a real group. Keep the original visible aggregates and HAVING evaluation order. A grouping id alone cannot distinguish the two cases.

### SPLIT

The Spark split loop took 25.761 / 25.820 ns per input row, compared with 23.951 in the native scalar-delimiter loop. Spark spent 0.067 / 0.067 outside the loop. The [existing specialization](functions-1413-split.md) already splits on the literal ASCII delimiter without evaluating a regular expression. The Spark builder starts with capacity for 1,024 child offsets and 1,024 data bytes. Each full batch needs 15,360 child entries and 61,440 bytes. Even the final 576-row batch needs 1,080 entries and 4,320 bytes. All 123 batches necessarily grow both buffers. The loop measurement includes search, copying and output bookkeeping; it does not isolate allocation time. Try reserving the child builder from the visible input in the literal-delimiter path. Preserve empty strings, limits, NULLs, regular expressions and column delimiters.

### TRY_TO_BINARY

Spark's hex row loop took 17.604 / 17.517 ns per input row. The TRY wrapper outside TO_BINARY took 0.008 / 0.008. Both ordinary gaps, 0.506 / 0.531, fall inside the native A/A floor of 1.511. The historical difference is not resolvable on Apple Silicon in this session. ANSI off is the inventory row. ANSI on is a control. No candidate is supported by this session.

### ILIKE

The literal-prefix adapter scans all string bytes to establish ASCII before invoking the comparison. The scan took 0.333 / 0.334 ns per input row, floors 0.009 / 0.007. The comparison took 3.535 / 3.528 on Spark and 3.560 on native. The [first ILIKE change](functions-1413-ilike-prefix.md) removed construction of lowercased ASCII strings; it kept the scan. Try a single-pass match for the existing ASCII literal prefix with one trailing percent. An ASCII prefix of an input string determines the match even with a non-ASCII suffix. Use the original Unicode path whenever the bytes needed for that decision include a non-ASCII character. Preserve NULLs, short inputs, sliced strings and result fields.

### LOG2

The Spark positive-domain adapter took 0.306 / 0.305 ns per input row. The comparison with zero took 0.268 / 0.267, with floors of 0.009 / 0.004. The [earlier change](functions-1413-log-domain.md) already shares the value buffer after constructing the domain mask. Native has no corresponding check on this fixture. For the five logarithms, try one shared guard that returns the original Float64 array when all valid values are proved positive, without first allocating the comparison bitmap. Use the original mask for every unproved batch. Include NULL payloads, slices, signed zero, NaNs and infinities in the differential.

### LN

The Spark positive-domain adapter took 0.304 / 0.305 ns per input row. The comparison with zero took 0.266 / 0.267, with floors of 0.002 / 0.007. The [earlier change](functions-1413-log-domain.md) already shares the value buffer after constructing the domain mask. Native has no corresponding check on this fixture. For the five logarithms, try one shared guard that returns the original Float64 array when all valid values are proved positive, without first allocating the comparison bitmap. Use the original mask for every unproved batch. Include NULL payloads, slices, signed zero, NaNs and infinities in the differential.

### LOG

The Spark positive-domain adapter took 0.304 / 0.305 ns per input row. The comparison with zero took 0.266 / 0.268, with floors of 0.003 / 0.005. The [earlier change](functions-1413-log-domain.md) already shares the value buffer after constructing the domain mask. Native has no corresponding check on this fixture. For the five logarithms, try one shared guard that returns the original Float64 array when all valid values are proved positive, without first allocating the comparison bitmap. Use the original mask for every unproved batch. Include NULL payloads, slices, signed zero, NaNs and infinities in the differential.

### LOG10

The Spark positive-domain adapter took 0.307 / 0.305 ns per input row. The comparison with zero took 0.269 / 0.267, with floors of 0.004 / 0.002. The [earlier change](functions-1413-log-domain.md) already shares the value buffer after constructing the domain mask. Native has no corresponding check on this fixture. For the five logarithms, try one shared guard that returns the original Float64 array when all valid values are proved positive, without first allocating the comparison bitmap. Use the original mask for every unproved batch. Include NULL payloads, slices, signed zero, NaNs and infinities in the differential.

### LOG1P

The Spark positive-domain adapter took 0.271 / 0.272 ns per input row. The comparison with zero took 0.252 / 0.252, with floors of 0.002 / 0.003. The [earlier change](functions-1413-log-domain.md) already shares the value buffer after constructing the domain mask. Native has no corresponding check on this fixture. For the five logarithms, try one shared guard that returns the original Float64 array when all valid values are proved positive, without first allocating the comparison bitmap. Use the original mask for every unproved batch. Include NULL payloads, slices, signed zero, NaNs and infinities in the differential. The decision is made after adding one, matching the physical plan.

## Session

Nine blocks completed from 2026-12-03T07:55:02.265101+00:00 to 2026-12-03T08:19:49.285843+00:00. The Mac stayed on mains power with its lid open. The session retained 10,692 samples from 1,188 processes.

The [protocol](../second_round_168/1413-group-b.md) preceded the first block. [Observed phase costs, floors and counts](second-round-1413-group-b-phases.csv), [Paired gaps](second-round-1413-group-b-gaps.csv), [Elapsed costs](second-round-1413-group-b-elapsed.csv), [Power record and binary receipts](second-round-1413-group-b-session.json.gz), [Raw samples](second-round-1413-group-b-samples.jsonl.gz).

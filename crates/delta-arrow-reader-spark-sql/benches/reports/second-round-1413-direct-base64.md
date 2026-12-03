# UNBASE64 writes decoded Utf8 values directly

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

On the successful Utf8 path, the same Spark decoder now writes into the final Binary values buffer. The array shares the input validity and records one offset per row.

The two release binaries matched 24 of 24 full row and executed-type references. Each check read one million input rows. Review checked the offset bound, zero-length and NULL rows, sliced validity and the first failing decode. A failed direct attempt drops its partial output before invoking the original decoder on the whole batch. The direct differential compares bytes, offsets, null counts and the exact first error, including a valid row following a filtered input. Existing tests also cover permissive decoding, LargeUtf8 and Utf8View.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| string.to_binary.base64_valid | native | control | 15.889 | 15.925 | 0.035 | 0.173 | within floor |
| string.to_binary.base64_valid | off | target | 20.561 | 15.192 | -5.374 | 0.120 | faster |
| string.to_binary.base64_valid | on | target | 20.569 | 15.233 | -5.328 | 0.305 | faster |
| string.try_to_binary.base64_valid | native | control | 15.807 | 15.930 | 0.121 | 0.204 | within floor |
| string.try_to_binary.base64_valid | off | target | 20.574 | 15.214 | -5.360 | 0.372 | faster |
| string.try_to_binary.base64_valid | on | target | 20.606 | 15.203 | -5.421 | 0.090 | faster |
| string.try_to_binary | native | control | 17.057 | 17.158 | 0.041 | 0.221 | within floor |
| string.try_to_binary | off | control | 17.835 | 17.759 | -0.124 | 0.416 | within floor |
| string.try_to_binary | on | control | 17.850 | 17.885 | 0.062 | 0.409 | within floor |
| string.unbase64 | native | control | 15.870 | 15.885 | 0.028 | 0.576 | within floor |
| string.unbase64 | off | target | 20.613 | 15.164 | -5.411 | 0.670 | faster |
| string.unbase64 | on | target | 20.573 | 15.181 | -5.395 | 0.104 | faster |

## Decision

The candidate meets the merge rule.

Baseline `ae8af0f4867ce19b093ddf13c37f50a5539d39a1`. Candidate `5ac37b0def2eaade3451084c78f397f7d86033d0`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 3,888 samples from 432 processes.

See the [preregistered protocol](../second_round_168/1413-direct-base64.md), [cell medians and native gaps](second-round-1413-direct-base64-cells.csv), [typed results](second-round-1413-direct-base64-proof.json.gz), [power record](second-round-1413-direct-base64-session.json.gz), [raw samples](second-round-1413-direct-base64-samples.jsonl.gz).

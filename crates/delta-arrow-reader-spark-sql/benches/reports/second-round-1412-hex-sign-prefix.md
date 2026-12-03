# Format leading sign bytes together in numeric HEX

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

For a signed BIGINT starting with one or more FF bytes, the integer formatter writes the leading F digits together and encodes the remaining bytes in big-endian order using the existing uppercase table. The original formatter handles every other integer.

The two release binaries matched 12 of 12 full row and executed-type references. Each check read one million input rows. The read-only source review checked zero, i64::MIN, each prefix length from zero to eight, byte order, dictionary values and the separate string and binary routines. The source retains its Apache header and carries the DAR modification notice. The differential uses the original numeric formatter as its oracle. The dependency is not a workspace test target. The committed pure Rust formatter test ran in isolation, and the Spark workspace integration test checks the public array results against uppercase formatting.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| hash.sha2 | native | control | 186.102 | 185.310 | -0.027 | 2.963 | within floor |
| hash.sha2 | off | control | 62.525 | 62.889 | 0.555 | 1.160 | within floor |
| hash.sha2 | on | control | 62.984 | 63.119 | 0.202 | 1.363 | within floor |
| math.hex | native | control | 8.690 | 8.421 | -0.144 | 0.332 | within floor |
| math.hex | off | target | 10.776 | 13.261 | 2.422 | 0.461 | slower |
| math.hex | on | target | 10.898 | 13.347 | 2.517 | 0.710 | slower |

## Decision

Hold the candidate on `perf/1412-hex-sign-prefix`. The comparison misses the merge rule.

Baseline `65ba431b857ea36bd5da0a23788d52d98f72e4f9`. Candidate `3df07d05decca9980cc3d9790f99d4f96ca51f4c`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 1,944 samples from 216 processes.

See the [preregistered protocol](../second_round_168/1412-hex-sign-prefix.md), [cell medians and native gaps](second-round-1412-hex-sign-prefix-cells.csv), [typed results](second-round-1412-hex-sign-prefix-proof.json.gz), [power record](second-round-1412-hex-sign-prefix-session.json.gz), [raw samples](second-round-1412-hex-sign-prefix-samples.jsonl.gz).

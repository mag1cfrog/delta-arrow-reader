# ILIKE checks only the input bytes that determine an ASCII prefix match

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The Utf8 array path compares a literal ASCII prefix, stops at a decisive mismatch and returns to the original whole-batch path for a relevant Unicode byte.

The two release binaries matched 12 of 12 full row and executed-type references. Each check read one million input rows. The guard accepts the same one-to-32-byte ASCII alphanumeric prefix and single trailing percent as the resolver. The loop checks UTF-8 bytes without slicing inside a character. The existing SQL differential checks both ANSI modes, explicit escape, Unicode lowercasing, NULLs, empty and sliced arrays, short strings, newlines and the executed Boolean field.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| predicate.ilike.explicit_escape | native | control | 3.635 | 3.629 | -0.004 | 0.086 | within floor |
| predicate.ilike.explicit_escape | off | control | 8.504 | 8.490 | -0.017 | 0.037 | within floor |
| predicate.ilike.explicit_escape | on | control | 8.490 | 8.491 | 0.000 | 0.675 | within floor |
| predicate.ilike | native | control | 3.609 | 3.621 | 0.005 | 0.094 | within floor |
| predicate.ilike | off | target | 3.885 | 5.023 | 1.116 | 0.088 | slower |
| predicate.ilike | on | target | 3.884 | 5.019 | 1.164 | 0.091 | slower |

## Decision

Hold the candidate on `perf/1413-ilike-visible-prefix`. The comparison misses the merge rule.

Baseline `8defadaa2608637c791d9a04fbed4b8fbb72de56`. Candidate `c9db0d073933bcce4afa239ecc4e1138861ec1db`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 1,944 samples from 216 processes.

See the [preregistered protocol](../second_round_168/1413-ilike-visible-prefix.md), [cell medians and native gaps](second-round-1413-ilike-visible-prefix-cells.csv), [typed results](second-round-1413-ilike-visible-prefix-proof.json.gz), [power record](second-round-1413-ilike-visible-prefix-session.json.gz), [raw samples](second-round-1413-ilike-visible-prefix-samples.jsonl.gz).

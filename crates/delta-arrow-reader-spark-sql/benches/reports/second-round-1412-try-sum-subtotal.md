# Combine the TRY_SUM range proof and subtotal

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The Sail BIGINT accumulator reads each live input once to prove the Int32 bound and compute its subtotal. The existing headroom check bounds every prefix. A failed proof sends the original batch to the unchanged accumulator before any subtotal is committed.

The two release binaries matched 12 of 12 full row and executed-type references. Each check read one million input rows. Review traced first-batch and terminal overflow, masked wide integers, empty and all-NULL arrays, and merge state. The new differential compares states after each update and merge, including an overflowed partial state. The original checked accumulator remains the oracle.

## Apple Silicon, native macOS

Times are ns per input row above projection. The change is the median of the nine within-block differences. Each row has its own staging A/A floor.

| Statement | ANSI | Role | Before | After | Paired change | Floor | Timing |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| aggregate.aggregate.try_sum | native | control | 0.400 | 0.385 | -0.010 | 0.017 | within floor |
| aggregate.aggregate.try_sum | off | target | 0.777 | 0.804 | 0.023 | 0.048 | within floor |
| aggregate.aggregate.try_sum | on | target | 0.777 | 0.797 | 0.019 | 0.030 | within floor |
| window.window.try_sum | native | control | 325.212 | 320.720 | -1.212 | 13.494 | within floor |
| window.window.try_sum | off | control | 281.079 | 283.602 | 0.984 | 9.110 | within floor |
| window.window.try_sum | on | control | 284.247 | 281.129 | 1.503 | 6.615 | within floor |

## Decision

Hold the candidate on `perf/1412-try-sum-subtotal`. The comparison misses the merge rule.

Baseline `65ba431b857ea36bd5da0a23788d52d98f72e4f9`. Candidate `c5bdff1e3960a440c242cc8f55c1c4e08d117011`.

The lid stayed open and the Mac stayed on mains for all nine blocks. The session retained 1,944 samples from 216 processes.

See the [preregistered protocol](../second_round_168/1412-try-sum-subtotal.md), [cell medians and native gaps](second-round-1412-try-sum-subtotal-cells.csv), [typed results](second-round-1412-try-sum-subtotal-proof.json.gz), [power record](second-round-1412-try-sum-subtotal-session.json.gz), [raw samples](second-round-1412-try-sum-subtotal-samples.jsonl.gz).

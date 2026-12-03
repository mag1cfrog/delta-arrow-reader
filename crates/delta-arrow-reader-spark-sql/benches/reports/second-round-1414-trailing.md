# Direct BIGINT column access in trailing extrema windows

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Both functions passed the merge rule in both ANSI modes. The candidate reads the entering key and value from the input arrays and expires queue positions using the frame length. That removes the short-lived argument arrays identified in the [attribution](second-round-1414-group-b.md). The expressions still inspect the actual keys, retain the earliest candidate on a tie and allow a NULL value to win.

## Apple Silicon, native macOS

All times are ns per input row above the projection. The paired change is the median of the nine within-block differences. Each floor comes from the two staging A/A arms of this session. Neither target has an equivalent native reference.

| Window | ANSI | Staging | Candidate | Paired change | Floor | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| MAX_BY | off | 353.519 | 145.628 | -207.798 | 16.294 | faster |
| MAX_BY | on | 352.341 | 143.360 | -206.862 | 9.891 | faster |
| MIN_BY | off | 351.438 | 145.150 | -205.951 | 12.287 | faster |
| MIN_BY | on | 349.350 | 143.687 | -205.663 | 14.613 | faster |

All 14 controls were within the regression gate (14 within their own floors and 0 faster). They cover the two functions with a filter and with a finite RANGE frame, plus independent MIN and MAX windows in native DataFusion and both Spark ANSI modes. [All 18 comparisons](second-round-1414-trailing-cells.csv).

## Results and scope

All 36 full-output checks passed. Each compared one million rows, their NULLs, the input row count and both executed BIGINT columns. The targets and the four fallback statements match the committed Spark 4.2.0 value captures. The two scale statements match their complete closing-run row digests in each execution mode. The focused differential also matched the output schemas and every value on committed inputs with tied keys, NULLs and multiple batches. It checked the direct window evaluator and the general accumulator in both ANSI modes, including descending order and frames wider than a partition. The existing staging fixture passed.

The planner selects the new evaluator only for two BIGINT columns with an ordered, unfiltered ROWS frame from a finite PRECEDING bound to CURRENT ROW. DISTINCT and explicit NULL treatment use the aggregate path. Review checked that each admitted frame includes the current row, queue positions advance once per partition row, and expiry uses frame length after the executor prunes earlier batches. The general accumulator and the new evaluator share the queue insertion and expiry logic.

The [protocol](../second_round_168/1414-trailing.md) was committed at `2b86aeee2435` before the run. Source `e02de7dc7f1fe73d0270f97be577645bdc6ae47c` and candidate `9ff36131049c94a2a09d5e441b93da1e86cb7c93` ran in alternating order with two staging A/A arms. From 2026-12-03T02:14:43.027051+00:00 to 2026-12-03T03:14:02.241678+00:00, the Mac remained on mains power with its lid open. The nine complete blocks produced 648 processes and 5,832 retained samples. [Raw samples](second-round-1414-trailing-samples.jsonl.gz), [power and build receipt](second-round-1414-trailing-session.json.gz), [result comparisons](second-round-1414-trailing-proof.json.gz).

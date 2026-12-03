# Moving-window MAX_BY and MIN_BY on BIGINT inputs

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Both release executables matched Spark 4.2.0 on every value, NULL and executed BIGINT column in all four configurations. Each comparison covered one million input and output rows. The frozen statements partition by group and order by unique id. The frame contains the current row and up to four preceding rows. FIRST_VALUE and LAST_VALUE give different answers on some tied and NULL keys in the [Spark captures](ordered-window-extrema-1408-round3.md), so the comparison below uses each statement's input projection.

## Apple Silicon, native macOS

All times are ns per input row. Each entry gives the median and its A/A floor. The first numeric column comes from the ordinary build. The remaining columns come from the instrumented build, where nested clocks and counters also contribute to elapsed time.

| Function | ANSI | Above projection | Prepare incoming slices | Prepare departing slices | Retract inside accumulator | Operand setup above empty probe |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| MAX_BY | off | 359.039 / 7.979 | 85.571 / 1.540 | 83.519 / 1.449 | 17.347 / 0.259 | 7.871 / 0.296 |
| MAX_BY | on | 352.975 / 17.289 | 85.529 / 1.519 | 83.531 / 1.514 | 17.353 / 0.258 | 7.874 / 0.220 |
| MIN_BY | off | 353.476 / 25.868 | 85.545 / 3.000 | 83.653 / 2.843 | 17.668 / 0.426 | 7.802 / 0.324 |
| MIN_BY | on | 360.268 / 14.781 | 85.648 / 1.538 | 83.682 / 1.445 | 17.683 / 0.314 | 7.822 / 0.326 |

The [elapsed table](second-round-1414-group-b-elapsed.csv) includes projection and execution times for each release. The [phase table](second-round-1414-group-b-phases.csv) gives the call counts, rows visited and floors for each span. The calibrated operand span covers the two dynamic BIGINT argument checks and the direction selection together. Its clock cannot distinguish the cost of one check or of direction alone.

## What to try

The sliding executor prepares two Arrow slices and collects them into an argument vector on each update and retraction. Every query makes 1,000,000 updates and 979,520 retractions. Preparing the entering arguments costs 85.529 to 85.648 ns per input row in the observed release. Preparing the departing arguments costs 83.519 to 83.682 ns per row. All eight spans exceed their floors. The typed accumulator reads the entering key and value, but uses the departing arrays only to count rows. It never reads their values. The source therefore identifies one repeated cost at the executor boundary: constructing short-lived argument arrays for frame moves. These spans include clock overhead and do not predict the saving in an ordinary release.

Try a Spark window evaluator for two BIGINT columns in an unfiltered trailing ROWS frame. It can read the entering values from the original arrays and retire positions by frame length, retaining the existing queue's tie and NULL rules. Keep the aggregate path for other inputs. Check against the general sliding accumulator in both ANSI modes, including multi-batch, tied-key and empty cases. Decide the candidate in a separate ordinary-release comparison.

Queue insertion, expiry and selection depend on the data in the frame. The four cases made zero replay, merge and state calls. Creating the 4,096 partition accumulators took at most 0.148 ns per input row. Neither creation nor the calibrated operand measurement identifies another independently removable operation at this stage.

## Session evidence

The [recovery protocol](../second_round_168/1414-extrema-recovery-01.md) was committed at `cab2434d` before block 1. All 144 processes completed the nine blocks and retained 1,296 samples. The Mac stayed on mains power with its lid open from 2026-12-03T01:31:51.339315+00:00 to 2026-12-03T01:48:14.513820+00:00. The seven processes and 63 samples from the [interrupted session](second-round-1414-interrupted-01.md) remain in their own archive.

[Raw samples](second-round-1414-group-b-samples.jsonl.gz), [session and power receipt](second-round-1414-group-b-session.json.gz), [typed result checks](second-round-1414-group-b-proof.json.gz), [Spark 4.2.0 reference](second-round-1414-spark42.json).

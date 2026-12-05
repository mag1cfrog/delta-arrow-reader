# Check BIGINT list alignment in offset blocks

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Both generators spend about 0.37 to 0.39 ns per input row testing each unit step before expansion. Accumulate comparisons inside a fixed block and stop after the first non-unit block.

Time native aligned BIGINT UNNEST, general STACK, EXPLODE, EXPLODE_OUTER, POSEXPLODE and POSEXPLODE_OUTER. The last three have Spark-only references. List shapes that fail the existing guard still use the general implementation.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `580b2edaa2c26e0807de7a60010f82c85ac3dc10` and `9f081631003dec366f2ade4fdb34158a8cc28ef7`. The first has the same product files as staging `b8a56736e4d0b8d0dded40501ba23b274e6469cd`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1411-aligned-offset-blocks-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1411-aligned-offset-blocks-statements.json) and [schedule](1411-aligned-offset-blocks.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 21 cells admitted, the session has 756 processes and 6,804 retained samples. Limit each process to four minutes and the session to 6 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `generator.generator.inline` (spark-off, spark-on), `generator.generator.inline_outer` (spark-off, spark-on). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

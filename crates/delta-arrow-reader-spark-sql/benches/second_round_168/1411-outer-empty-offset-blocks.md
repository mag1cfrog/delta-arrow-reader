# Check outer list emptiness in offset blocks

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

INLINE_OUTER spends about 0.34 ns per input row looking for an empty list before projection. Compare adjacent offsets in blocks and use the original mask builder to combine empty-list and parent validity.

Both generator references, both ANSI modes of INLINE and all three STACK cells are controls. The change applies to List and LargeList outer field projection.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `580b2edaa2c26e0807de7a60010f82c85ac3dc10` and `67a5870b2070cb6f85760b3023618d498d55bbd3`. The first has the same product files as staging `835a84b519ac269a26d184e9908721670d842df2`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1411-outer-empty-offset-blocks-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1411-outer-empty-offset-blocks-statements.json) and [schedule](1411-outer-empty-offset-blocks.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 9 cells admitted, the session has 324 processes and 2,916 retained samples. Limit each process to four minutes and the session to 6 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `generator.generator.inline_outer` (spark-off, spark-on). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

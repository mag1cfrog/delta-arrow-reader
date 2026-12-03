# Batch factor for Spark decimal ROUND

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The Spark decimal ROUND wrapper delegates 8.186 / 8.220 ns per input row to the shared rounding kernel. The native ROUND takes 6.207 ns. Decimal128 rounding recomputes the power of ten from the same scalar argument for successive values. The candidate prepares this factor and its HALF_UP threshold once in the Spark wrapper when the output scale equals the nonnegative scalar target.

The frozen division and ROUND statement exercises the changed array path. Include ordinary floating-point ROUND and RINT, integer-to-decimal conversion, a decimal ROUND at the input scale and one at a lower scale. The two extra statements return exactly the committed integer-to-decimal rows. Test signed ties and their neighbours, both limits of precision 38, NULLs, slices, empty arrays and fallback scales against the original kernel.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `1603578ef853fafb0ba5932532c25751febe1a4d` and `65ba431b857ea36bd5da0a23788d52d98f72e4f9`. The first has the same product files as staging `9c0801bcf61c53d64a0be88e544fd86df6de0ccc`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1412-decimal-round-factor-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1412-decimal-round-factor-statements.json) and [schedule](1412-decimal-round-factor.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 18 cells admitted, the session has 648 processes and 5,832 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `shape.decimal_division_round` (spark-off, spark-on). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

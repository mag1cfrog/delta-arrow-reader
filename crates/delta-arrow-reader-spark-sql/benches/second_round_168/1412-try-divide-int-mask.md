# Test Int32 divisors before Float64 widening in TRY_DIVIDE

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

For TRY_DIVIDE the floating zero test costs 0.136 ns per input row and applying its mask costs 0.038. A plain Int32 divisor can be masked before its exact Float64 widening. The trial keeps the same quotient operation, null policy and executed Float64 result.

Include TRY_DIVIDE, ordinary division and all three remainder statements with their native references. A second TRY_DIVIDE statement takes the absolute value of the positive divisor column before conversion, exercising the original computed-divisor route with the same complete reference. The bitwise differential compares an Int32 column widened to Float64 with stored Float64 divisor values for extremes, NULLs, signed zero, infinity and a NaN payload.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `65ba431b857ea36bd5da0a23788d52d98f72e4f9` and `6fd2b76a9284ed31264474a7eb505ba996f6d1f3`. The first has the same product files as staging `31196214ef549fb9d72dee810feb9ee7f8d6161d`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1412-try-divide-int-mask-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1412-try-divide-int-mask-statements.json) and [schedule](1412-try-divide-int-mask.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 18 cells admitted, the session has 648 processes and 5,832 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `scalar.math.try_divide` (spark-off, spark-on). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

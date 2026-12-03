# Build integer divisor validity once

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The profiled integer NULLIF call costs 0.201 to 0.214 ns per input row in the five legacy and TRY configurations. The nullable equality result and NULLIF carry the same input validity. The candidate combines integer nonzero bits with the source mask once and shares the values buffer on eligible divisor columns.

Time all three remainder entry points, ordinary division and the floating TRY_DIVIDE adapter in all three configurations. Include SQL NULLIFZERO, integer DIV and PMOD as separate-path controls. The differential compares the original NULLIF call with the dedicated validity mask on Int32 and Int64 arrays, hidden zeros and nonzeros, signed limits, offset slices and empty arrays.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `65ba431b857ea36bd5da0a23788d52d98f72e4f9` and `a7dcbb8fd8f9125d14faa71b785c11c1ab85d026`. The first has the same product files as staging `69364dac255d932f631359356f4604b82282e210`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1412-integer-divisor-mask-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1412-integer-divisor-mask-statements.json) and [schedule](1412-integer-divisor-mask.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 24 cells admitted, the session has 864 processes and 7,776 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `scalar.math.op_25` (spark-off), `scalar.math.try_mod` (spark-off, spark-on), `scalar.math.mod` (spark-off), `scalar.math.op_2f` (spark-off). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

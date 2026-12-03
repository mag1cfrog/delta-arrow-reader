# One bounded subtotal pass for TRY_SUM

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The Spark range proof and Arrow reduction read each input batch twice. They cost 0.402 / 0.401 and 0.343 / 0.343 ns per input row, respectively. Trial one pass that computes the subtotal while proving the same ordered-prefix bound, and delegates the original batch on a failed proof before changing accumulator state.

Include the frozen aggregate and its native SUM. Include window TRY_SUM and its native window SUM with the same frozen frame. At each update and merge, differential tests compare the original checked state with the candidate, including terminal overflow, empty or all-NULL input, a wide live value and wide values hidden in a sliced validity mask.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `65ba431b857ea36bd5da0a23788d52d98f72e4f9` and `c5bdff1e3960a440c242cc8f55c1c4e08d117011`. The first has the same product files as staging `90a154ccd7e10c3962fdb2bb31c602fb815b03aa`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1412-try-sum-subtotal-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1412-try-sum-subtotal-statements.json) and [schedule](1412-try-sum-subtotal.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 6 cells admitted, the session has 216 processes and 1,944 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `aggregate.aggregate.try_sum` (spark-off, spark-on). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

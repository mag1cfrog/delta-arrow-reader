# Visible bytes for ILIKE literal prefixes

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The full input ASCII check took 0.333 / 0.334 ns per row before the prefix comparison. For a literal ASCII prefix followed by percent, an ASCII match or mismatch can be decided without reading the suffix. A non-ASCII byte needed for a decision sends the original batch to the existing comparison.

Time the frozen prefix and the same SQL with an explicit default escape. The explicit escape takes the existing general path. Each has a native control and references for both ANSI settings. The existing SQL differential compares both paths on required and nullable columns, sliced inputs, other Arrow representations, empty and short strings, Unicode and escaped patterns.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `8defadaa2608637c791d9a04fbed4b8fbb72de56` and `c9db0d073933bcce4afa239ecc4e1138861ec1db`. The first has the same product files as staging `8d229ba6fcbac7c24bcdf2cf13fef6cf5ef8fdd1`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1413-ilike-visible-prefix-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1413-ilike-visible-prefix-statements.json) and [schedule](1413-ilike-visible-prefix.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 6 cells admitted, the session has 216 processes and 1,944 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `scalar.predicate.ilike`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

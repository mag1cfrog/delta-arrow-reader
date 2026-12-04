# Skip the repeated UTC session parse for timestamp arrays

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The validated UTC session name is parsed once per array before its exact UTC fast path. The attribution measured 0.0028 to 0.0051 ns per row in that parse.

Run the full time conversion harness, all three native counterparts of the literal UTC queries, the plain projection, a direct timestamp-to-NTZ cast, and the frozen timestamp constructor and parser controls. Only an array in the exact UTC session can skip a parse.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `580b2edaa2c26e0807de7a60010f82c85ac3dc10` and `011b49e13bff890690a54849572c9b8fa8e6eb68`. The first has the same product files as staging `75c4e94552de5af69fe16fb8b9157e4a8541faf1`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1409-utc-array-session-parse-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1409-utc-array-session-parse-statements.json) and [schedule](1409-utc-array-session-parse.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 63 cells admitted, the session has 2268 processes and 20,412 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `scalar.datetime.convert_timezone.los_angeles`, `scalar.datetime.convert_timezone.offset`, `scalar.datetime.convert_timezone`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

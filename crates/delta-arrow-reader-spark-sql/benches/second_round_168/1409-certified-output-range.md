# Reuse a proven output range when tagging UTC shifts

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The ordinary UTC output range scan costs 0.3595 to 0.3619 ns per input row. Fixed-offset shifts already prove the stored range. A successful Los Angeles span covers the valid values. The candidate separately checks masked payloads before trusting that span.

All nine time-zone statements run in both Spark modes. Keep the three available native references and the shared projection in three configurations. Include the seven other statements in the time conversion harness. Equal-UTC shifts establish no prior bound and retain the full output scan.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `f613df55fc9db91a5268f5b8b5659c3853c2c331` and `580b2edaa2c26e0807de7a60010f82c85ac3dc10`. The first has the same product files as staging `87b88f6a3a0078a1ad343dff0333bccc365c7d9e`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1409-certified-output-range-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1409-certified-output-range-statements.json) and [schedule](1409-certified-output-range.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 45 cells admitted, the session has 1620 processes and 14,580 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `scalar.datetime.to_utc_timestamp.los_angeles`, `scalar.datetime.from_utc_timestamp.los_angeles`, `scalar.datetime.to_utc_timestamp.offset`, `scalar.datetime.from_utc_timestamp.offset`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

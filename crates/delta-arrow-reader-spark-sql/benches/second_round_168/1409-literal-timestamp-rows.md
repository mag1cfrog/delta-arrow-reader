# Preserve timestamp rows for valid literal zones

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The completed attribution measured 10.169 to 10.413 ns per input row gathering compacted values and 4.682 to 4.715 scattering results for the two nonidentity literal CONVERT_TIMEZONE statements.

Keep all nine time-zone statements, their three available native references, and a direct reference for the plain projection. Only CONVERT_TIMEZONE with different valid literal zones uses the new path. The UTC identity and all six shift shapes are controls.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `9fb95ba8fb1dc2048b1197cec9420a28ea98b022` and `f613df55fc9db91a5268f5b8b5659c3853c2c331`. The first has the same product files as staging `16bc1fe493cefc574ed0503c5c9eea5f292ccb64`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1409-literal-timestamp-rows-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1409-literal-timestamp-rows-statements.json) and [schedule](1409-literal-timestamp-rows.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 24 cells admitted, the session has 864 processes and 7,776 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `scalar.datetime.convert_timezone.los_angeles`, `scalar.datetime.convert_timezone.offset`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

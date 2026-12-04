# Use the input microsecond buffer directly in time-zone conversion

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The input microsecond conversion costs 0.0218 to 0.0260 ns per input row in the attribution. Its general Arrow cast returns the same values and validity for an untagged microsecond timestamp.

Measure all sixteen statements in the time conversion harness and the shared plain projection. For each available native equivalent use its own native statement. The UTC identity CONVERT_TIMEZONE short-circuits before the input kernel.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `580b2edaa2c26e0807de7a60010f82c85ac3dc10` and `9cb6623b4e85f26783882c95f49fb535e39e904c`. The first has the same product files as staging `b5e8f22b916467eddd546f49a39e331e96a5fd76`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1409-microsecond-input-buffer-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1409-microsecond-input-buffer-statements.json) and [schedule](1409-microsecond-input-buffer.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 45 cells admitted, the session has 1620 processes and 14,580 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `scalar.datetime.convert_timezone.los_angeles`, `scalar.datetime.convert_timezone.offset`, `scalar.datetime.to_utc_timestamp.los_angeles`, `scalar.datetime.from_utc_timestamp.los_angeles`, `scalar.datetime.to_utc_timestamp.offset`, `scalar.datetime.from_utc_timestamp.offset`, `scalar.datetime.from_utc_timestamp`, `scalar.datetime.to_utc_timestamp`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

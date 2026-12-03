# Checked clock fields for TIME strings

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The Spark adapter checks the shape of HH:MM:SS before calling the general Arrow time parser, which validates the fields again. The sampled shape check cost 0.530 / 0.544 ns per input row. The Spark and Arrow parser replays included different caller overhead. The candidate decodes the checked hour, minute and second directly and leaves other input to the existing parser.

Include TIME, TO_TIME and TRY_TO_TIME with their respective native queries. Also compare their fractional-second fallbacks by adding .000000 to the non-NULL row values. The resulting time, NULL and executed type match each original reference. The differential compares exact errors and values for the direct and original parsers. The existing tests compare all 86,400 ordinary clock seconds with Chrono and cover string storage widths, NULLs and empty inputs.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `8defadaa2608637c791d9a04fbed4b8fbb72de56` and `1603578ef853fafb0ba5932532c25751febe1a4d`. The first has the same product files as staging `93ed7fd579b3e50e886bea7c6e35124e9d0bd692`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1409-clock-fields-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1409-clock-fields-statements.json) and [schedule](1409-clock-fields.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 18 cells admitted, the session has 648 processes and 5,832 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `scalar.conversion.time`, `scalar.datetime.to_time`, `scalar.datetime.try_to_time`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

# Checked month reuse for unformatted Utf8 dates

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Across the three Spark date statements, the corrected calendar conversion replay cost 7.456 to 7.466 ns per input row. Each valid frozen row supplied the same year and month. The candidate reuses one validated calendar month of the batch. Text outside its exact padded prefix or valid day range keeps the original parser.

Compare DATE, TO_DATE and TRY_TO_DATE in both ANSI settings, each with its own native statement. An unpadded month forces the previous parser on each Spark shape. A second DATE control alternates the original January with December of the prior year, adding 31 days back on the December rows so the closed reference still applies. Existing #1389 statement inputs are Utf8View. The change is limited to unformatted Utf8 arrays. Direct differentials compare exact rows and first errors on sliced batches with changing months, alternate forms, century boundaries, invalid days and NULLs.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `1603578ef853fafb0ba5932532c25751febe1a4d` and `a0904f767b493d9931500e0ab6e95929315e544e`. The first has the same product files as staging `1fe3c39dd7072a17e1eb6d5028cf981a61705a4f`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1409-date-month-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1409-date-month-statements.json) and [schedule](1409-date-month.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 21 cells admitted, the session has 756 processes and 6,804 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `scalar.conversion.date`, `scalar.datetime.to_date`, `scalar.datetime.try_to_date`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

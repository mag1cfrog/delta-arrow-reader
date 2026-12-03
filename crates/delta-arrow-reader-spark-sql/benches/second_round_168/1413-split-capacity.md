# Child buffer capacity for literal SPLIT

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Every one of the 123 input batches exceeded the existing child buffer capacity. A full batch produced 15,360 strings and 61,440 data bytes. The measured loop also searches and copies, so its total time does not measure allocation alone. The candidate sizes the child buffers from the visible slice for a scalar ASCII delimiter and bounds the initial reservation.

Compare the frozen literal SPLIT with a regular-expression control using the equivalent character class. Both have the same closed results and native control. Include the frozen STR_TO_MAP Spark statements, which use SPLIT internally and have no native reference. A direct test compares the literal and regex results over a sliced input with NULLs, Unicode, empty fields and six limits.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `8defadaa2608637c791d9a04fbed4b8fbb72de56` and `8769fb0b29e31ef5ccf546d9fde40e8882a45a13`. The first has the same product files as staging `f1de5f8df8cf8fee1c9e13740cfaab4bf45dede4`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1413-split-capacity-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1413-split-capacity-statements.json) and [schedule](1413-split-capacity.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 8 cells admitted, the session has 288 processes and 2,592 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `scalar.string.split`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

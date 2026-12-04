# Check sparse NULL byte offsets from validity words

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

In #1750 the shared NULL check cost 0.1980 and 0.2024 ns per input row. Its run traversal and offset checks took 0.1741 and 0.1789 on the frozen DECODE input. This candidate checks the adjacent offsets of sparse NULL positions directly in each validity word.

The frozen ENCODE expression uses the same guard. Binary TO_CHAR and TO_VARCHAR call DECODE. Include all three as Spark controls and compare each of the four statements against its native control. Full result and executed-type proofs use the original frozen DECODE reference for both aliases. Also check the committed 24-row entry-point outputs and complete malformed UTF-8 failures. Differential tests cover logical bitmap slices at aligned and unaligned offsets, tail padding, hidden NULL payloads and both Arrow offset widths. The [boundary check](decode_boundaries.py) compares both builds with the recorded 24-row outputs and malformed failures before timing.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `65e169ac85a6c7bb5043b4b8d8082b9b4acdfb3b` and `9fb95ba8fb1dc2048b1197cec9420a28ea98b022`. The first has the same product files as staging `41a9ea252e4196c37b48fc05d68d0708ebfa9979`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1411-sparse-null-offsets-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1411-sparse-null-offsets-statements.json) and [schedule](1411-sparse-null-offsets.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 12 cells admitted, the session has 432 processes and 3,888 retained samples. Limit each process to four minutes and the session to 2 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `scalar.string.decode` (spark-off, spark-on). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

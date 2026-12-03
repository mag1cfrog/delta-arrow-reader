# One subtraction for a BIGINT column complement

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Spark evaluates unary negation at 0.193 / 0.190 ns per input row and subtraction at 0.196 / 0.196. Native uses just one subtraction. For a plain BIGINT column the expression -1 - value produces its bitwise complement in one operation over the entire signed domain. The projection rewrite requires a table-scan origin so a column alias for a scalar retains its previous negation.

Time the frozen column and a second expression using COALESCE(i,i), which returns the same values and enters the original resolver branch. Include the native subtraction and both Spark ANSI modes of each statement. Also compare NEGATIVE and its native control. Differential tests check values, NULLs and the executed field at both BIGINT limits and at -1, zero and one. Verify the frozen physical plan changes from unary negation and subtraction to one subtraction before timing.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `65ba431b857ea36bd5da0a23788d52d98f72e4f9` and `65e169ac85a6c7bb5043b4b8d8082b9b4acdfb3b`. The first has the same product files as staging `834e32aa23af7d0d0c6382cfb00ca6d16e0d62bd`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1412-bigint-complement-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1412-bigint-complement-statements.json) and [schedule](1412-bigint-complement.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 9 cells admitted, the session has 324 processes and 2,916 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `scalar.bitwise.op_7e` (spark-off, spark-on). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

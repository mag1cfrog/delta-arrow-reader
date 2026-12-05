# Clear sparse BIGINT NULL slots by word

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

After collection, the checked kernel spent 0.2542 to 0.2545 ns per input row clearing hidden values and 0.0079 to 0.0082 inverting validity. Both operands have one NULL in sixteen rows on the frozen inputs.

Run native and both Spark ANSI modes for all six arithmetic statements. The nine inventory modes are the targets. The other nine direct measurements are controls. Also run the frozen sequence, transform, aggregate, reduce, map and map_from_arrays controls with every committed successful configuration. Their plans exercise related checked expressions with other argument shapes. Compare one million input rows per process. Include the complete row/type preflight and the focused boundary differential.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `580b2edaa2c26e0807de7a60010f82c85ac3dc10` and `02a135764692e634a73969cdc27c72f9f88413af`. The first has the same product files as staging `33cb334785248d146b90a48fea8593ed01d839b0`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1412-sparse-null-slots-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1412-sparse-null-slots-statements.json) and [schedule](1412-sparse-null-slots.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 33 cells admitted, the session has 1188 processes and 10,692 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `scalar.math.op_2a` (spark-on), `scalar.math.try_multiply` (spark-off, spark-on), `scalar.math.try_add` (spark-off, spark-on), `scalar.math.op_2b` (spark-on), `scalar.math.try_subtract` (spark-off, spark-on), `scalar.math.op_2d` (spark-on). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

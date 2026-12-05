# Remove a redundant operand annotation in checked BIGINT arithmetic

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The frozen checked plans evaluate a Spark result annotation around the widened INT column. Its UDF body took 0.0038 ns per row. Argument-field construction for the two scalar calls together took 0.0146 to 0.0152 ns. The native plan evaluates the widening directly.

Run native and both Spark ANSI modes for all six arithmetic statements. The nine inventory modes are the targets. The other nine direct measurements are controls. Also run the frozen sequence, transform, aggregate, reduce, map and map_from_arrays controls with every committed successful configuration. Their plans exercise related checked expressions with other argument shapes. Compare one million input rows per process. Include the complete row/type preflight and the focused boundary differential. For each of the six direct queries, compare a computed CAST over COALESCE(p,p) with the same frozen result. Check the physical plans to establish which queries enter the change before measuring.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `580b2edaa2c26e0807de7a60010f82c85ac3dc10` and `6addb5271e79f3ac0380601799c9088825d9d561`. The first has the same product files as staging `b7d5a233e2649746cc7820d0ea94efaff6bbd4ac`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1412-checked-widening-annotation-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1412-checked-widening-annotation-statements.json) and [schedule](1412-checked-widening-annotation.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 51 cells admitted, the session has 1836 processes and 16,524 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `scalar.math.op_2a` (spark-on), `scalar.math.try_multiply` (spark-off, spark-on), `scalar.math.try_add` (spark-off, spark-on), `scalar.math.op_2b` (spark-on), `scalar.math.try_subtract` (spark-off, spark-on), `scalar.math.op_2d` (spark-on). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

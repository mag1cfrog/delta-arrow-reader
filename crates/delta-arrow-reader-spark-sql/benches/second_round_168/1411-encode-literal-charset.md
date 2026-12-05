# Bind the UTF-8 charset in ENCODE on Utf8 columns

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The measured ENCODE prepares two argument fields on each batch even when the charset is a UTF-8 literal. Bind that literal in the optimized function and retain the existing buffer and fallback implementations.

The frozen string column and a mixed-case UTF-8 literal are targets. A row-dependent charset exercises the original two-argument UDF. Include DECODE and native casts because the guarded buffer check is shared by the original and specialized ENCODE. The folding rule admits only an unadorned UTF-8 string literal and an already resolved Utf8 column.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `67a5870b2070cb6f85760b3023618d498d55bbd3` and `d556edf19d7bd206b7bc89bbbcebe68601c0af1f`. The first has the same product files as staging `88908c675d4acc8c0322e5abd0156b1284807427`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1411-encode-literal-charset-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1411-encode-literal-charset-statements.json) and [schedule](1411-encode-literal-charset.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 12 cells admitted, the session has 432 processes and 3,888 retained samples. Limit each process to four minutes and the session to 6 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `scalar.string.encode` (spark-off, spark-on), `second_round.encode_mixed_literal` (spark-off, spark-on). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

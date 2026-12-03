# Leading sign bytes in integer HEX

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The frozen numeric HEX loop costs 10.332 / 10.322 ns per input row. A separate formatting replay costs 3.208 / 3.199 after the traversal bracket. Negative BIGINT values carry full leading FF bytes that the original integer formatter rewrites one pair at a time. Trial a single leading fill and the existing uppercase table for the remaining bytes.

Include numeric HEX and its native UPPER(TO_HEX) reference. SHA2 and its native digest reference exercise the neighboring byte-string encoding route. The committed differential compares every byte in every possible sign-prefix position with the previous numeric formatter, on four suffixes per position. The existing SQL tests cover integer, string, binary, NULL and fixed binary results. The public array entry point also checks the sign-prefix corpus, slices, empty input, NULLs and the Utf8 result type.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `65ba431b857ea36bd5da0a23788d52d98f72e4f9` and `3df07d05decca9980cc3d9790f99d4f96ca51f4c`. The first has the same product files as staging `e54afad52e7153e97839687c97859fb65d52c4e9`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1412-hex-sign-prefix-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1412-hex-sign-prefix-statements.json) and [schedule](1412-hex-sign-prefix.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 6 cells admitted, the session has 216 processes and 1,944 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The target configurations are `scalar.math.hex` (spark-off, spark-on). Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

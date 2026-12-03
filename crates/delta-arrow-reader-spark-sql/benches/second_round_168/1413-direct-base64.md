# Direct output values for UNBASE64

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The successful Spark decoder writes each row to a reusable scratch buffer and then copies it into Arrow. The measured append includes offsets, validity and copying. After subtracting the empty bracket its estimated cost was 1.794 / 2.044 ns per input row, with floors of 0.477 / 0.432. The candidate appends successful Utf8 decodes directly to the final values. On any failure it drops the partial output and runs the original path on the unchanged batch.

The frozen UNBASE64 statement is the primary target. TO_BINARY and TRY_TO_BINARY with an explicit base64 format delegate to the same decoder. The added valid-input statements use the same input as UNBASE64 and its references in each mode. Include the frozen hex TRY_TO_BINARY fallback and all native controls. The direct unit differential separately covers filtered success, first failure, a longer valid string, slices, empty values, NULLs and a valid row following a filtered row. The existing decoder differential covers the other Arrow string types.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `ae8af0f4867ce19b093ddf13c37f50a5539d39a1` and `5ac37b0def2eaade3451084c78f397f7d86033d0`. The first has the same product files as staging `1c88fe7a91b8b9f7c23d08079d9b3ba12a84320a`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1413-direct-base64-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1413-direct-base64-statements.json) and [schedule](1413-direct-base64.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 12 cells admitted, the session has 432 processes and 3,888 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `scalar.string.unbase64`, `scalar.string.to_binary.base64_valid`, `scalar.string.try_to_binary.base64_valid`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

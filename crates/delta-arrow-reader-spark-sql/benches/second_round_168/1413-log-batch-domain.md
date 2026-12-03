# Positive Float64 batches in logarithm arguments

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The shared positive-domain adapter spent 0.252 to 0.269 ns per input row comparing with zero before constructing a bitmap. The candidate checks the Arrow minimum in the same total order as the original comparison. It shares the input if every valid value passes and evaluates the original mask for other batches.

The five frozen logarithms use the shared Float64 adapter. For each function, a mixed-domain Spark control fills each previously NULL input with -1. That value fails the original guard, including after the addition of 1 for LOG1P, so the old closed result and executed type still apply. The derived column reaches the same Float64 column adapter. Each control retains its original native query. The existing exact-bit SQL differential compares to the original CASE on NULLs, signed zeros, subnormals, NaNs, infinities, sliced inputs and both ANSI modes. Inspect the physical plans before timing to confirm the positive-domain adapter runs for every Spark statement. A direct array differential also checks arbitrary hidden NULL payloads, nonaligned slices and when the input can be shared.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `8defadaa2608637c791d9a04fbed4b8fbb72de56` and `6e7f40b2e9594dafdfb9d6a51ab24af9520615d8`. The first has the same product files as staging `a9f5ab854b228fa75a2f5911af3b9dedfb2360da`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1413-log-batch-domain-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1413-log-batch-domain-statements.json) and [schedule](1413-log-batch-domain.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 30 cells admitted, the session has 1080 processes and 9,720 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `scalar.math.log2`, `scalar.math.ln`, `scalar.math.log`, `scalar.math.log10`, `scalar.math.log1p`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.

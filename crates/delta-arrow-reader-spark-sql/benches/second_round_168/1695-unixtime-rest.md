# Locate the remaining FROM_UNIXTIME cost

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The [#1690 report](../reports/closing-168-macos-timestamp-suffix.md) found residual default FROM_UNIXTIME differences of +3.373 and +3.048 ns/input row against its original baseline. The [earlier date history](../reports/closing-168-macos-datetime-history.md) found an increase across #1632 to #1633 in both modes. Those historical builds predate the #1690 empty-suffix change. This session measures the original baseline with and without the suffix change, both endpoints of #1633 with the same suffix, the original #1690 before and after releases, and the current product. Only the two hunks defining and using EmptyTimestampSuffix are applied to the three diagnostic builds. The builder verifies the transformation against the complete #1690 source file. The [schedule](1695-unixtime-rest.json) pins every source, resulting formatter digest, driver and frozen reference.

## Apple Silicon, native macOS

For each release compare the complete native and Spark results with the original output receipts and the release-paired proofs. Require the same physical result types, 1,000,000 input rows, complete ordered row digests and projection outcomes. Exclude the function throughout if any release disagrees. Use separate row-export executables for proofs. The ordinary release executables all use the same measured driver. Verify source, toolchain, build recipe, overlay and binary hashes before the run. Historical timing data do not enter this decision.

Measure native, ANSI off and ANSI on in this session. Prevent idle sleep, run on mains in High Power mode with the lid open, and keep other builds and benchmarks off the Mac. Verify user-interactive QoS on main and worker threads. macOS selects cores. Omit Linux pinning, address-space limits and RSS collection. Record power and lid at the start and end and monitor transitions. Preserve interrupted samples separately. Restart at block one after a power transition.

Each of nine blocks runs the original baseline once and each of the six other releases in turn with a measured arm and two A/A arms. Reverse configurations and arms in even blocks. Each process retains nine observations after the frozen warmup. Bound the process to 120 seconds, preflight to two hours and the timing session to four hours. The complete schedule covers 513 processes and 4,617 retained samples.

## Decision

Use ns/input row after subtracting the same process's projection. For each listed source pair take the median of the nine within-block differences of process medians. Use the later release's A/A floor, the greatest of the absolute difference between the two A/A arm medians and the half-range of either arm. Strictly above the floor is slower and strictly below its negative is faster. All other differences are within the floor. A change within the floor is not resolvable on Apple Silicon.

First check the original baseline against #1690 after its change. Compare the suffix effect independently on the original graph and the later graph. For their interaction take the median of the nine within-block differences of those effects. Use the sum of the two suffix releases' A/A floors for this diagnostic. Then compare the two #1633 endpoints with the suffix fixed. An adjacent increase can identify a source only if the later graph retains the increase and the executed instruction or state comparison links it to work on the default formatter path. A timing step across a change to an unrelated operator alone cannot assign a cause. Report each ANSI mode and the native control.

If a same-suffix interval spanning multiple product changes still shows an unresolved increase in either ANSI mode, examine its intervening releases in a second bounded, preregistered session with the same suffix on both ends and each intervening product release. A change attributable to executed code gets its own reviewed trial and all controls under #1560. If neither session isolates an executed source responsible for the residual, keep the difference open and record the sessions and their raw observations on #1695 and #168.

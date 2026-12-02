# NULLIF attribution for six group B rows

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The [manifest](620-group-b.json) binds both releases to one staging commit and orders the five statements by their largest group B difference. Each statement reads 262,144 generated rows. Check both releases against the full closing-run Arrow IPC for native and both ANSI settings. Require equal values, executed schemas and types, batch counts, partition counts and the NULLIF formula. Exclude the statement from timing if any comparison differs. Record the input and both outcomes.

## Apple Silicon, native macOS

Build with Rust 1.96.0 in release mode. The ordinary executable uses the frozen macOS harness. The observed executable adds elapsed-time spans around dispatch, argument fields, the first argument, remaining arguments on the full batch, filtering and scatter, the kernel, Spark's type setup, native delegation, float normalization, equality and validity. Nested spans overlap. A missing call contributes zero. For a path with no measured child, report its inclusive time and call count. Observer cost is visible in the elapsed times of both releases.

Keep the Mac on mains power with the lid open in High Power mode. Prevent sleep and verify user-interactive QoS on the main thread and each worker. macOS chooses cores. Omit Linux CPU pinning, the address-space limit and peak RSS. Run without another build or benchmark. Check mains power and lid state at both ends and monitor throughout. Archive an interrupted run separately and restart at block one.

Each of nine blocks visits all eligible statements in native, Spark ANSI off and Spark ANSI on. Alternate ordinary A, observed A, ordinary B and observed B, reversing statement, configuration and arm order in even blocks. Each process has one warmup and nine retained executions, a 180-second limit and a session deadline of 90 minutes. All five eligible statements give 540 processes and 4,860 retained samples.

Use the median of each process's nine execution times in ns per statement. In each block, take the median of a release's A and B arms in each configuration. Subtract native from Spark in that block, then take the median of the nine differences. The A/A floor is the maximum of the absolute difference of the arm medians and the half-range of either arm. Compare the ordinary elapsed gap with the native floor. Above the floor is slower, below its negative is faster, and equality or a gap between those limits is within the floor.

For observed spans, take the same paired difference and use the sum of the native and Spark span floors. Read the implementation and name a cause only for an ordinary gap above the floor with an excess in its corresponding measured work above the span floor. Give the ns per statement and call counts. Report the reason for an unresolved row and keep its difference open. Any candidate requires its own review and paired release session under #1560.

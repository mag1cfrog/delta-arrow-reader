# NULLIF gap accounting and DOUBLE reference kernel

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

The manifest binds this session to the staging product after #1878. It takes all 90 #620 rows from the third-round inventory, covering 46 statements across the six operand shapes. Each statement reads the same 262,144 generated rows. The decision uses only the time to collect an already prepared SQL plan. Report ns per statement.

Build the ordinary, observed and reference releases on this Mac with Rust 1.96.0. Run on mains in High Power mode with the lid open and sleep prevented. The driver sets and verifies user-interactive QoS on the main thread and workers. macOS places the threads. CPU pinning, peak RSS and the address-space limit are omitted. Check for other builds and benchmarks. Record power and lid at both ends and monitor them during the session. If either changes, preserve the interrupted samples separately and start from block 1 with the same binaries.

### Qualification

Before timing, compare ordinary and observed executions with the committed reference receipt and retained Arrow IPC for every statement in native and both ANSI modes. Check values, NULLs, executed types, schemas, batches, partitions and the fixture formula. Exclude the entire statement on any mismatch and record both results on #168.

The bench-only DOUBLE reference uses the native projection and its existing physical operands. It returns a NULL where the left is NULL or Spark equality is true. The two zero signs compare equal, and every NaN compares equal to every other NaN. Keep the bits of every surviving left value. For array operands, write one validity bitmap and reuse the left values. A scalar left operand supplies the repeated output value. Compare the reference kernel with the two Spark modes on the entire generated fixture, and with the native results for those generated values. Its separate edge proof uses the committed DOUBLE bit-pattern corpus, including signed zeros, NaNs and slices, against Spark SQL in both ANSI modes. Compare executed schemas, full result values and NULLs before admitting a cell.

### Schedule and verdict

Use the per-cell counts fixed by the floor study. Each process warms up once and retains 9, 36 or 144 samples. In each block run each eligible statement in native, Spark ANSI off and Spark ANSI on. Each configuration has one ordinary reading, two ordinary A/A readings and two observed readings. Native also has one reference-kernel reading. Reverse statement, configuration and arm order on even blocks. Use nine blocks, a 180-second limit for each process and an eight-hour session limit. With all 46 statements admitted, the session runs 6,624 processes and retains 844,992 samples.

A block uses the median of the retained samples for each process. Use the median across blocks of the within-block difference. The floor for each configuration is the largest of the absolute difference of its ordinary A/A arm medians and the half-range of either arm. Decide Spark minus native and Spark minus the reference kernel with the sum of the Spark and native ordinary floors. Decide the reference kernel minus native with the native floor. Above the floor is slower, below the negative floor is faster, and all other results are within floor. Record all three times, paired differences and floors. Show the residual if the separately paired medians do not add up to the ordinary gap. A positive reference-minus-native difference counts toward Spark's semantic cost only if it exceeds its floor. Report unresolved differences and keep them open.

The observed release times the executed routines. The remaining-argument span covers ordinary evaluation, the direct nullable DOUBLE path and the selected input path. Report the inputs they receive using the plan, operand types, field widths, batch size and observed call and row counts. For a span use the median of the two observed process medians in each block and the sum of the Spark and native span floors. Resolve measured subspans before charging their parent span. Report dispatch and kernel remainders separately. Count a named part only with an above-floor difference, a matching executed route and a source explanation. Describe the combined coverage against the ordinary gap, including the part still unexplained when it falls below 90 percent. Observer clocks can shift elapsed timing, so the ordinary releases decide the gap. The reference-kernel differences bound the semantic and removable parts separately from the diagnostic spans.

This session attributes the residual and establishes the DOUBLE reference. A product candidate has its own paired protocol and controls.

# Checked integer arithmetic after the first macOS round

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Nine group A rows remain from the first round. Run all six [frozen integer statements](1412-group-a-statements.json) in native, Spark ANSI off and Spark ANSI on. The targets are the three ANSI-on operators and all six TRY cells. The three ANSI-off ordinary operators and the six native statements are controls. Each statement widens an INT column to BIGINT. The frozen data has no visible arithmetic overflow. Native results serve as a reference on this input. Spark's committed failure and TRY results govern overflow cases.

The [driver](checked_integer_attribution.py) compares the complete output and executed types of both releases in each mode against the closing proof before timing. Exclude a statement whose rows or types disagree, and report the difference. All six queries return one million rows. Their frozen projection reads id and both operands. The time denominator includes rows with NULL operands.

## Apple Silicon, native macOS

The ordinary macOS release comes from `580b2edaa2c26e0807de7a60010f82c85ac3dc10`. The [scratch observer](checked_integer_profile.py) uses staging `9092e8e841f29e1763972b4be6b6451a43fbb2fd`. Verify the ordinary binary receipt and compare its product and harness sources with staging. Keep the Mac on mains power with High Power mode active and the lid open. Prevent sleep and run no competing build or benchmark. The main and worker threads verify user-interactive QoS. macOS chooses cores. Omit Linux affinity, RSS and address-space controls. Check power and lid at both ends and monitor them during timing. If either changes, retain the interrupted samples separately and start again at block one.

The [schedule](1412-group-a.json) has nine blocks. For each cell alternate ordinary A, observed A, ordinary B and observed B. Reverse arms and cells in even blocks. Each process warms up once and retains nine executions. With 18 admitted cells this yields 648 processes and 5,832 samples. The bounds are four minutes per process and five hours for the session.

Subtract each query's projection and divide by one million input rows. For each block take the midpoint of the two ordinary process medians in each mode. Compare the nine paired Spark and native midpoints by their median difference. The native A/A floor is the maximum of the absolute separation of the two medians and either arm's half-range. A gap strictly above the floor is slower, a gap strictly below its negative is faster, and a tie is within the floor. Only ordinary timings decide the gap.

The observed release clocks physical projection, column reads, argument-field construction, scalar and binary evaluation, the widening cast, result metadata and the native wrapping kernel. Inside Spark it measures checked invocation, the batch and its value/overflow loop, combining validity, inverting the resulting bitmap, clearing hidden values, constructing the Arrow result and the original fallback. Report calls as well as ns per input row. The clear clock counts NULL slots. Measure an empty clock per projected batch. The outer clocks include the inner clocks. A shared widening cost or the whole collection loop alone cannot establish a Spark-specific overhead.

Register a cause only for an ordinary gap above its floor and work that can be identified in the executed routine beyond its observational floor. Show uncertainty and record why an additional cause cannot be named. The first round already tried the INT-range pre-scan, bypassed first-NULL selection for infallible operands, and added whole-batch overflow flags. Each new candidate has its own paired merge decision under #1560.

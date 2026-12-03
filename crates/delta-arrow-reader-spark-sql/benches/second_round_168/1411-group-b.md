# Attribute UTF-8 DECODE in the two group B configurations

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The [frozen statement](1411-group-b-statements.json) decodes a Binary column with a scalar UTF-8 charset. Its native control casts the same bytes to Utf8. The 1,000,000 rows contain eight ASCII bytes per visible value and one empty NULL span every 16 rows. Both Spark ANSI modes and native use the same projection. Before timing, compare both releases with the [committed full-row references](../reports/closing-168-macos-function-proof.jsonl.gz), including executed types. Exclude and report a statement if any comparison differs.

## Apple Silicon, native macOS

The ordinary release at `65e169ac85a6c7bb5043b4b8d8082b9b4acdfb3b` has the same product sources as staging `398064b3fa00bf26c0c78a79df8e3ed39d63c4a6`. The [observed release](decode_profile.py) uses that staging source. The ordinary binary decides whether the gap repeats. The observed binary measures calls, rows and batch intervals for the projection, scalar evaluator, DECODE, charset test, NULL storage check, temporary inverted validity bitmap, NULL-run endpoint comparisons, Spark and native casts, and the row-decoder fallback. One empty interval per Spark batch estimates clock overhead. Each cast interval includes its caller's conversion dispatch and Arrow's checked conversion. Overlapping intervals are inclusive.

Use Rust 1.96.0 release builds on mains power in High Power mode with the lid open. Prevent sleep and check user-interactive QoS on main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, RSS and address-space limits. Keep other builds and benchmarks idle. Record power and lid at both ends, watch for transitions, and archive an interrupted session separately before restarting at block one.

The [runner](decode_attribution.py) uses the [registered schedule](1411-group-b.json). All nine blocks visit native and both ANSI modes with four alternating arms in this order, ordinary A, observed A, ordinary B, observed B. Reverse mode and arm order on even blocks. Warm up once and retain nine executions per process. All three cells give 108 processes and 972 samples. Allow four minutes per process and one hour for the session.

For each block, average the ordinary A/B process medians for each mode, in ns per input row above projection. Subtract native in the same block. The median of the nine differences is the gap. Its floor is the greatest of the absolute separation of the native A/A arm medians and either arm's half-range. A tie is within the floor. For observed phases, report per-process medians and their own paired A/A floors. Report batch call counts and any fallback calls.

If both ordinary gaps are within the native floor or faster, record them and stop work on these two rows. Otherwise name a cause only when a repeated gap has measured work beyond the observer's floor and empty-clock overhead. Use one reviewed trial per named cause. Apply the paired merge rule of #1560 with a fresh preregistration and differential coverage for that trial.

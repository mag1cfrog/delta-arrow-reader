# Guarded FROM_CSV literal schema (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Compare staging product `482672e6` with candidate `8b48f16c`.

## Apple Silicon, native macOS

The staging profile measured schema expansion at 0.940/0.951 ns per input
row with ANSI off/on. This candidate supplies one schema entry per batch
when the original Utf8 broadcast fits. Option maps keep their original
expansion. The prior trial skipped the Arrow offset failure for a
262,144-byte schema in an 8,192-row batch. Check that the original and
candidate SQL executors both produce that failure in both ANSI modes.
Compare ordinary and invalid records, schemas, options, NULLs and empty
batches with the original kernel. Before timing, require an exact match
of the full million rows and executed Arrow types from both releases.

Run the original FROM_CSV query and projection in both ANSI modes. It
is the only statement in the function harness that calls this kernel.
Run both releases and two staging A/A arms in one session. Alternate
the order across nine blocks with nine retained samples per process.
Bound each process at 120 seconds and the whole session at 60 minutes.
Use mains power and High Power mode. Prevent sleep and verify
user-interactive QoS on the main thread and workers. The scheduler selects
the cores. Omit Linux CPU pinning, the address-space limit and peak RSS.
Start after all builds and other benchmarks have finished.

For each mode, subtract the staging process median from the candidate
median in each block and take the median of those differences. All
costs are ns per input row above projection. The floor is the greatest
of the absolute difference of the A/A medians and the two A/A half-ranges.
Merge only if at least one mode improves beyond its floor, neither mode
slows beyond its floor, and differential tests, formatting, strict Clippy,
full Spark workspace tests and review pass. Otherwise retain the candidate
branch. Exclude a mode with different results or types before timing.
An incomplete comparison retains the branch.

# Batch bound for SF1 CONCAT

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Apple Silicon, native macOS.** The first group B attribution measured 4.217 ms of cumulative worker time in the view-length capacity check for SF1 CONCAT with ANSI off. Candidate `d72e3c66` bounds the sum for two non-null string view columns and a constant UTF-8 separator using their largest backing buffers. If the bound cannot certify the existing limit, the exact encoded-length check runs. [Attribution](../reports/second-round-1388-group-b.md)

## Admission and controls

The target is `concat_only` in both ANSI modes. The other SF1 statement that calls CONCAT is `string_functions`. In the scalar sweep `scalar.collection.concat` and `scalar.string.find_in_set` call it. Compare the complete output of each build against the committed reference in each mode, including executed types and row order as defined by the harness. Compare SF1 partitions and source reads too. Exclude a shape if its Spark/native reference differs. The scalar CONCAT spelling already had such a difference in the closing proof. Keep that reason in the report if it recurs. The native configuration of every admitted shape is a control.

## Schedule and pass rule

Use the frozen SF1 and scalar drivers on the same Mac with mains power, an open lid, High Power mode and sleep prevention. Verify user-interactive QoS on the main and worker threads to prefer performance cores. Omit Linux pinning, address-space limits and peak RSS. Check conditions before each process, record both session endpoints and power transitions, and retain any interrupted run separately. Restart at block one after a power change. No build or other benchmark may run during timing.

Run nine blocks, nine retained iterations per process, one warmup. Alternate cell, mode and build order between blocks. Run the staging binary three times per cell (before and the two A/A controls) and the candidate once. At most 432 processes, 300 seconds each, four hours for the session. A missing block or eligibility failure cannot pass a target.

The change is the median of per-block candidate-minus-before differences. The floor is the largest of the staging A/A median separation and half the range of either A/A series. Below minus the floor is faster, above the floor is slower, and all other values are within the floor. Merge only if at least one target ANSI mode is faster, neither is slower and all other admitted cells pass. For a slower control outside the changed path, compare normalized executed instructions and state layouts as in #1560. Identical routines and layouts count as a build-layout shift; otherwise the timing stands. Preserve a held branch and its exact commit.

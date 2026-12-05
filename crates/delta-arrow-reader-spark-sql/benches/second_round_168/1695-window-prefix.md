# Window APPROX_COUNT_DISTINCT on 32,768 input rows

Apple M2 Max, Mac14,6, native macOS 26.7.3 (25G342).

The frozen native case retained two complete million-row executions before
its 120-second deadline. To see whether the three configurations finish
within that deadline at a smaller size, use the first four 8,192-row
batches. Change only the benchmark driver's row-count constant in the
two scratch builds. The window, physical source, seed, projection and
sample clocks stay the same. Verify the release and row-export receipts.
The source versions are the same as in the full Spark session.

The window looks back four rows within each group, ordered by unique id.
Keeping the first 32,768 ids preserves every predecessor of every kept
row. Check the full export against the committed million-row digest.
Filter those canonical rows by numeric id, preserving canonical order,
and verify the selected ids cover 0 through 32,767 exactly once. Compare
all six complete exports to the resulting digest in the schedule. Require
(Int64, Int64) from each query, 32,768 consumed rows, and the same typed
projection. Keep the physical plans.

## Apple Silicon, native macOS

Run native, ANSI off and ANSI on for both releases. Use nine blocks,
each with baseline, staging, staging A and staging B. Reverse modes and
arms in even blocks. Warm each process once then retain nine samples of
query and projection execution. The process bound is 120 seconds, typed
preflight has 300 seconds per release, and the session has 90 minutes.
Use the same host checks, open lid, mains, High Power and performance-core
QoS preference as the full session. Keep the power receipts and any
interrupted samples separately.

For each mode use the process median incremental ns per input row.
Compare the median of nine paired staging minus baseline differences to
the greatest of the absolute difference of the A/A medians and the two
A/A half-ranges. A difference below minus that floor is faster, above
that floor is slower, and the endpoints are within the floor. Compare each
current Spark mode to the paired current native arm by the same rule,
using the native A/A floor. A mismatch or an incomplete timing cell
gets its reason in the report.

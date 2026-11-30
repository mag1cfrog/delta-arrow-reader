# Guarded PARSE_URL and TRY_PARSE_URL literal parts (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Compare staging product `a0d2ebdd` with candidate `c7d30957`.

## Apple Silicon, native macOS

The Mac profile counted 123 broadcasts of the URL part per million rows.
Preparation cost 0.397/0.398 ns per row for PARSE_URL and 0.398/0.398 ns
for TRY_PARSE_URL, in ANSI-off/on order. Test the two-argument Utf8
call with the part borrowed once. A 262,144-byte part in an 8,192-row
batch keeps its original Arrow offset failure. Other input types and
the three-argument form keep their existing evaluator.

Compare the old and new paths across valid and invalid URLs, NULLs,
authority details, query strings, unknown parts and empty batches.
Check the oversized part in the public SQL executor for each spelling
and ANSI mode. Pair the frozen million-row statements and require
identical complete results and executed types in each mode before timing.

Use the ordinary release binaries and two staging A/A arms in a single
session. Alternate order over nine blocks, retaining nine samples per
process. Bound each process at 120 seconds and the complete run at
60 minutes. Keep mains, High Power and sleep prevention active, with
verified user-interactive QoS on main and worker threads. macOS
selects the cores. Omit Linux CPU pinning, the address-space limit and
peak RSS. No other build or benchmark runs during measurement.

For each cell, take the median of the nine block differences between
candidate and staging process medians. The A/A floor is the greatest
of the absolute difference of the two arm medians and the two arm
half-ranges. Report ns per input row above projection. Merge if at least
one affected mode improves beyond its floor and no affected mode slows
beyond its floor, with exact results, review, formatting, strict Clippy
and full Spark workspace tests. Exclude a differing case before timing.
An incomplete comparison or failed gate holds the candidate.

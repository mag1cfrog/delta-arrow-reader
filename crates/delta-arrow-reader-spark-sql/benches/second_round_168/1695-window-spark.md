# Window APPROX_COUNT_DISTINCT on the original input

Apple M2 Max, Mac14,6, native macOS 26.7.3 (25G342). Tables use
"Apple Silicon, native macOS". This session covers step 6 of #1695.

Compare the release at 70a77d2d with the product at staging 9209ca85.
Its most recent product change was 5edfc7e1. Both releases and their
row-export counterparts already exist on this Mac. Verify the receipts,
binary hashes and the common benchmark overlay before collecting samples.

Use the original million rows. Before timing, export every Spark row in
each ANSI mode from both builds. Match sorted row hashes, executed types
and projection records against the committed closing proof. The export
manifest omits the native window query. The measured manifest is the
original. Exclude any mode that disagrees and record the discrepancy.

Alternate both cell and arm order across nine blocks. Each cell visits
baseline, staging, staging A and staging B in odd blocks and the reverse
in even blocks. Each process warms up once, then retains nine execution
and projection pairs. Use the process median of the signed difference
in ns per input row. Compare the median of nine paired block differences
with the largest of the difference in A/A medians (absolute value) and
the half-range of each A/A arm. Strictly below the negative floor is
faster, strictly above the floor is slower, and both endpoints are within
the floor. Report an incomplete cell without a speed judgment. Each
process has 1,200 seconds and the session has 24 hours.

Keep the lid open, on mains in High Power mode, with no concurrent build
or benchmark. Check host settings before each process. Request and verify
user-interactive QoS to prefer performance cores. macOS supplies no hard
core pinning here. Record power at both ends and monitor transitions.
Archive any interrupted session separately. No native window timing or
numbers from other machines enter this comparison.

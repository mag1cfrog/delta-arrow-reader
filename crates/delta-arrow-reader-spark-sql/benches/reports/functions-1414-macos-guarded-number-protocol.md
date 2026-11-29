# Guarded TO_NUMBER and TRY_TO_NUMBER literal formats (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Compare staging product `482672e6` with candidate
`a0d2ebdd`.

## Apple Silicon, native macOS

The staging profile measured literal format expansion at 0.457/0.456
ns per input row for TO_NUMBER and 0.465/0.463 for TRY_TO_NUMBER in
ANSI-off/on order. Both parsers read format entry zero. The candidate
supplies one entry when the original Utf8 broadcast fits and uses the
old path for other arguments.

The differential exercises valid and invalid formats and numbers, strict
and tolerant handling, NULLs and empty batches. Check the SQL boundary
in each mode and spelling with 8,192 rows and a 262,144-byte format.
The fixture repeats 9G 250 times and pads the remainder with nines.
Staging raises `offset overflow` during execution. Require the same
failure on the candidate. For both ordinary million-row statements,
compare every decoded row and executed Arrow type before timing.

Run staging, candidate and two staging A/A arms in the same session.
The original function manifest has two statements that use this code.
Run both ANSI modes for each statement and alternate order over nine
blocks. Retain nine samples per process. Each process has a 120-second
bound and the complete session has a 60-minute bound. Use mains and
High Power, prevent sleep and verify user-interactive QoS on main
and worker threads. macOS chooses the cores. Omit Linux CPU pinning,
the address-space limit and peak RSS. Start after other builds finish.

Report ns per input row above projection. The paired change is the
median of the nine candidate-minus-staging block differences between
process medians. The A/A floor is the greatest of the absolute difference
between arm medians and the two half-ranges. Merge the shared adapter
with exact results, passing formatting, strict Clippy, full Spark
workspace tests and review if at least one affected mode improves
beyond its floor and none slows beyond its floor. Exclude any differing
case before timing. An incomplete comparison or a failed gate retains
the branch.

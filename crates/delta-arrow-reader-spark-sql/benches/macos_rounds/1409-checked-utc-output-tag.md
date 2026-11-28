# Direct UTC output tagging for checked shifts (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [literal UTC profile](../reports/time-conversions-1409-macos-literal-profile.md)
measured 19.338 to 19.473 ns per input row in the strict UTC output
cast. That is about 99% of the checked shift function. The candidate
checks that each stored microsecond value is in Chrono's inclusive
range and shares the values and nulls with a UTC-tagged timestamp
array. Batches outside the guard use the existing checked route.

The [session manifest](1409-checked-utc-output-tag.json) pins both
Rust 1.96.0 native release sources. The sealed staging binary has the
same product and test inputs as the staging report head. Both builds
use the same [function overlay](restricted_1516.py) and the committed
[time conversion statements](../time_conversions_1409/manifest.json).

Require the existing #1513 calendar capture (2,318 inputs per ANSI
mode) and 56 public observations to pass unchanged. A focused
differential checks both Chrono limits, out-of-range values, NULLs
and sliced and empty arrays. Before timing, compare complete decoded
rows and executed types across both builds for all nine million-row
statements. The three literal cases must also agree with their native
references. The six Los Angeles and fixed-offset cases use the
corrected staging release as their reference. Allow five minutes
per preflight process and one hour overall. Exclude a case if its
results or types differ or its preflight cannot finish, and hold the
candidate.

Run on mains power in High Power mode with sleep prevented by
`caffeinate`. Set and verify user-interactive QoS on the main thread
and every benchmark worker so macOS favors performance cores. Omit
Linux CPU pinning, the address-space limit and peak RSS. Check for
other builds and benchmarks before each process.

Run both builds in one session with staging, candidate and two
staging A/A arms for each of the 21 cells. Reverse the cell and arm
orders on alternate blocks. Use the frozen #1560 function schedule
of nine blocks, one warm-up and nine retained query and projection
pairs per process. Bound the schedule to 756 processes, 130 seconds
per process and three hours overall. Commit all emitted raw samples.

Report query cost above projection in ns per input row. The paired
change is the median of candidate minus staging process medians
across blocks. The floor is the largest of the absolute difference
of the two A/A arm medians and the half-range of either arm. A change
below minus the floor is faster. A change above the floor is slower.
A change within the floor is not resolvable on Apple Silicon.

Both literal shift aliases must improve beyond the floor in at
least one ANSI mode. No affected cell may be slower. The four
Los Angeles and fixed-offset shift cases share the strict output
cast and count as affected cells. The three native cells and all
classic `CONVERT_TIMEZONE` cells are untouched controls. For an
untouched cell above its floor, compare the normalized instructions
and state layouts of the routines it executes in both releases.
Matching instructions and layouts qualify as a build-layout shift.
Hold for any remaining slowdown, incomplete comparison, mismatch
or failed workspace gate.

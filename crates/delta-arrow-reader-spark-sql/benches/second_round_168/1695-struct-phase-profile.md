# Recheck the physical planning cost of Spark struct access

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The original closing comparison flagged physical and total planning for the same ANSI-off statement. Each total is the sum of that repetition's logical and physical times. The four-release history did not reproduce either flag. Its ordinary binaries recorded no nested events. This session adds the existing #1390 observer to each exact endpoint to find out whether an increase in the ordinary release can be attributed to one stage of physical planning.

Use the canonical closing releases named in the [manifest](1695-struct-phase-profile.json). For each source, build a disposable release with the same native macOS profile observer. Record the canonical and observed executable digests and observer source digest. Independently compare full rows, types, schemas, extra scan I/O and traces with the frozen planning reference for each source. Exclude a differing statement before timing.

## Apple Silicon, native macOS

For struct access in Spark ANSI-off and native-configured modes run nine blocks with the same order on all four releases. For each mode and driver visit original, final and two A/A arms of the final release, reversing visits on even blocks. Keep the existing warmup and nine retained plans per process. At full admission this is 144 processes and 1,296 plans. Bound each process to 120 seconds and the timing session to one hour. Use user-interactive QoS on the main and worker threads, mains power, High Power mode and the open lid. macOS chooses the cores. Check both endpoints and monitor throughout. Preserve incomplete samples on a power change and restart at block one.

## Decision

For each cell use the median of nine differences between within-block process medians. The final release's A/A floor is the largest of its absolute A/A median difference and the half-range of either A/A arm. Above the floor is slower, below minus the floor is faster, and a tie is within the floor. Use separate floors for ordinary and observed drivers.

A physical or total regression reproduces only if its ordinary Spark cell is slower. A physical event can support attribution when both the ordinary physical time and the observed physical time are slower, and the event itself exceeds its A/A floor and the measured empty-event overhead. Aggregate repeated occurrences within a plan before taking the process median. Keep inclusive event times separate. Check the exact called route before naming a source edit. If these conditions do not identify a source cause, preserve the original difference. A separate analysis of existing SF1 parser samples reports which timed phases carried their initial differences.

Each observed plan takes one pair of adjacent monotonic clock readings after both wall timers stop and records the interval as `clock/empty`. Use the larger of the two products' median clock costs times the event count for the overhead test. This additional observation is outside both timed planning phases.

Both observers use the same event sites and return a complete event list or an error. Where a plan has no call to an event, include zero for that plan. Report event presence separately on the original and final arms so a change in the number of visits can be checked against its call path.

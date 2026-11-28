# Boundary validation after calendar projection (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [profile](../reports/time-conversions-1409-macos-calendar-profile.md)
found a fallible projection result in the ordinary named-zone route.
The checked addition can return a local datetime or a tick outside
Chrono's calendar. Only the boundary branch checks the destination
zone for an execution error. Move that check into the two callers'
boundary branches and keep destination validation before source
validation. Ordinary projection returns its optional value directly.

The [session pins](1409-calendar-projection.json) identify two native
Rust 1.96.0 release sources. The sealed #1610 candidate matches every
product and test input on staging. Both builds read the same nine
committed statements with the same function overlay.

Require the #1513 Spark 4.2.0 calendar captures for 2,318 inputs per
ANSI mode, the 56 public observations and the full workspace tests.
Before timing, compare one million complete decoded results and
executed types across releases in both ANSI modes. The three paired
literal statements must also agree with their native references.
Exclude a failed preflight case and hold the candidate.

Follow the [first paired protocol](1409-checked-utc-output-tag.md) for
power, QoS, preflight bounds, 21 cells, nine reversed blocks, paired
medians and A/A floors. Bound timing to 756 processes, 130 seconds
per process and three hours overall. Commit every retained sample.
Timing shifts within the floor are not resolvable on Apple Silicon.

The three Los Angeles statements are targets. Each must improve in at
least one ANSI mode, and no affected cell may slow beyond its floor.
The ordinary literal UTC and fixed-offset statements skip calendar
projection. Their Spark cells and the native references are untouched
controls. Compare the normalized instructions and state layouts of
the routines executed by any slower untouched control. Matching
routines and layouts qualify as a build-layout shift. Hold for any
remaining slowdown, incomplete comparison, mismatch or failed
workspace gate.

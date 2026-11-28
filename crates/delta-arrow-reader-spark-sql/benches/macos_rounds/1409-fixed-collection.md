# Infallible fixed-offset array addition (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [calendar profile](../reports/time-conversions-1409-macos-calendar-profile.md)
measured 3.182 to 5.162 ns per input row in the singleton fixed-offset
collection. The ordinary loop checks a calendar margin and wraps
each addition in a fallible result. When the stored microseconds
all fit that same margin, this candidate adds the fixed offset
directly to the array and shares its null bitmap. The checked
iterator handles batches outside the guard.

The [session pins](1409-fixed-collection.json) identify two native
Rust 1.96.0 releases. The sealed #1614 candidate matches all staging
product and test inputs. Both executables use the same function
overlay and committed time conversion statements.

Require the existing fixed-zone differential at both Chrono and
BIGINT limits, the #1513 Spark 4.2.0 captures and the full workspace
tests. Preflight compares the complete one-million-row results
and executed types across both builds in each ANSI mode. The three
literal statements must also agree with native. Exclude any case
whose preflight fails and hold the candidate.

Follow the [first paired protocol](1409-checked-utc-output-tag.md)
for power, QoS, preflight bounds, 21 cells, nine reversed blocks,
paired medians and A/A floors. Bound timing to 756 processes,
130 seconds per process and three hours overall. Keep every raw
sample. Changes within their floor are not resolvable on Apple Silicon.

The three fixed-offset statements are targets. Each must improve in
at least one ANSI mode and no affected cell may slow beyond its
floor. Los Angeles, literal UTC and native cells are untouched
controls. Verify matching normalized instructions and state layouts
for any slower untouched control before counting it as a build-layout
shift. Hold for a remaining slowdown, incomplete comparison,
mismatch or failed workspace gate.

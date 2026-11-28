# Los Angeles offset reuse within a batch (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [calendar profile](../reports/time-conversions-1409-macos-calendar-profile.md)
found a Los Angeles offset lookup for every live timestamp. Reuse one
offset when a literal UTC and Los Angeles batch fits between two
certified transitions. For input wall clocks, the interval excludes
the ranges where the two possible offsets can skip or repeat. Mixed
batches, the range margins and other zones use the checked resolver.

The [session pins](1409-los-angeles-span.json) bind both native Rust
1.96.0 releases. The sealed #1610 candidate has exactly the staging
product and test inputs. Both releases use the same function overlay
and read the committed #1409 time conversion statements.

Require a differential against the original classic and nonclassic
calendar conversion for both directions across all 310 transition
boundaries and every certified span. Include unsorted rows, limits,
NULLs, gaps and overlaps. Require the existing #1513 Spark 4.2.0
captures and full workspace tests. Preflight compares all one million
complete decoded results and executed types across both releases.
The three literal cases also have a native reference. Exclude any
case whose preflight fails and hold the candidate.

Follow the [first paired protocol](1409-checked-utc-output-tag.md) for
power, QoS, preflight bounds, 21 cells, nine reversed blocks, paired
medians and A/A floors. The session is bounded to 756 processes,
130 seconds per process and three hours overall. Commit every
retained sample. Changes within the floor are not resolvable on
Apple Silicon.

The three Los Angeles statements are targets. Each must improve in at
least one ANSI mode. No affected cell may slow beyond its floor.
The literal UTC and fixed-offset cases and native references are
untouched controls. Compare normalized instructions and state layouts
for any slower untouched control. Matching routines and layouts
qualify as a build-layout shift. Hold for a remaining slowdown,
incomplete comparison, mismatch or failed workspace gate.

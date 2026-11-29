# Archived FROM_XML settings replay on macOS (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `482672e6`, archived
source `b6d9f8f34`, replay product `114d1e5b`.

## Apple Silicon, native macOS

Replay the archived XML code and tests on staging. Check the full
million-row results and executed types in both ANSI modes before
timing the frozen `scalar.xml.from_xml` statement. Check the retained
archive differential tests and the full Spark workspace. Run an
untimed capacity case on each build using the existing 8,192-row fixture
batch and a 262,144-byte literal schema. Its schema is `x BIGINT`
right-padded with spaces to that byte length. Compare success, failure,
rows and types. A changed outcome holds the candidate before timing.

For an eligible case, compare both release builds with two staging
A/A arms, nine alternating blocks and nine retained observations
per process. Use the original statement and projection, and report
ns per input row above the plain projection. Bound the session at
80 minutes and each process at 150 seconds. Run on mains in High
Power with sleep prevented. The adapter checks user-interactive
QoS on driver and worker threads to favor the performance cores.
The session omits Linux-only CPU pinning, address-space limits
and peak RSS readings. Schedule timing after local builds finish.

Use the median of per-block candidate-minus-staging process medians.
The floor is the maximum of the A/A median gap in absolute value and
either arm's half-range. Merge only with exact correctness, successful
formatting, Clippy and workspace tests, a faster Spark mode beyond
its floor, and every affected mode free of slowdown beyond its floor.
Hold a candidate with incomplete evidence. If a mode is slower,
profile the executed settings and parser phases in a separate pinned
diagnostic session before assigning the cause.

# Archived numeric output format replay on macOS (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `482672e6`, archive
`39277deb`, replay product `6e213e64`.

## Apple Silicon, native macOS

Replay the archived numeric `TO_CHAR` and `TO_VARCHAR` formatter with
its Utf8 capacity guard. Compare the frozen SQL and plain projection
for both names and both ANSI modes. Check one million decoded rows
and executed types per mode before timing. The archived differential
covers decimal and floating input, empty batches, NULL, invalid
formats and the original broadcast failure at 262,144 format bytes
with 8,192 rows.

Run both builds in one session with two staging A/A arms, nine
alternating blocks and nine retained samples per process. Use the
original expressions and report ns per input row above the plain
projection. Bound the session at 60 minutes and each process at
120 seconds. Run on mains in High Power with sleep prevented.
The driver sets and verifies user-interactive QoS on the main and
worker threads to favor performance cores. The session omits Linux-only
CPU pinning, address-space limits and peak RSS readings. Start after
other builds finish.

Use the median of the paired candidate-minus-staging process medians.
The floor is the maximum of the absolute A/A median gap and either
A/A half-range. Merge the shared change only with exact results and
types, passing formatting, strict Clippy and workspace tests, at
least one affected Spark mode faster beyond its floor and every
affected mode free of slowdown above its floor. An incomplete run
holds the candidate. If a mode is slower, profile the argument
preparation and formatter phases in a separate pinned session.

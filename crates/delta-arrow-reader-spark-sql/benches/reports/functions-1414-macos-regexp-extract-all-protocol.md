# Archived REGEXP_EXTRACT_ALL capture group replay on macOS (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `482672e6`, archive
`7c38659a`, replay product `9472af9e`.

## Apple Silicon, native macOS

Compare the original `scalar.string.regexp_extract_all` SQL and plain
projection from the frozen function sweep. Check one million complete
rows and executed types in both ANSI modes before timing. The archived
differential test covers NULL, empty, optional captures, Unicode and
invalid pattern and index cases.

Run both builds in one session with two staging A/A arms, nine
alternating blocks and nine retained observations per process.
Report ns per input row above the plain projection. Bound the
session at 40 minutes and each process at 120 seconds. Run on mains
in High Power with sleep prevented. The adapter sets and verifies
user-interactive QoS on the driver and workers to favor performance
cores. The session omits Linux-only CPU pinning, address-space
limits and peak RSS readings. Start after all other builds end.

Use the median per-block candidate-minus-staging timing change.
The floor is the largest of the absolute difference between the
A/A medians and either A/A half-range. Merge only with full correctness,
formatting, strict Clippy and workspace tests, at least one Spark
mode faster beyond its floor, and every affected cell free of slowdown
above its floor. Hold for incomplete evidence. If a mode is slower,
measure the capture, list construction and preparation phases under
a separate committed diagnostic protocol before assigning the cause.

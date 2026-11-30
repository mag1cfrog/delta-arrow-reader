# Guarded FROM_JSON literal schema (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Compare staging product `a0d2ebdd` with candidate `8232cabe`.

## Apple Silicon, native macOS

The staging argument profile measured 0.852/0.840 ns per row expanding
the literal schema with ANSI off/on, against floors of 0.080/0.102.
FROM_JSON reads schema entry zero. Supply one entry when the original
Utf8 broadcast fits. Options keep their original padding. Reproduce
the withdrawn trial's 8,192-row, 262,144-byte padded schema on the SQL
executor and require the original offset failure in both ANSI modes.
Cover valid and invalid input, schemas, NULL, empty batches and option
maps in the differential. Before timing, compare both releases on all
one million decoded rows and the executed types in each ANSI mode.

The frozen function manifest has one FROM_JSON statement. Run both
releases and two staging A/A arms for each mode in the same session.
Alternate ordering over nine blocks. Retain nine samples per process,
with a 120-second process bound and a 60-minute session bound.
Require mains, High Power, sleep prevention and verified user-interactive
QoS on main and worker threads. macOS selects the cores. Omit Linux CPU
pinning, the address-space limit and peak RSS. No other build or
benchmark may run during the session.

Use ns per input row above projection. The paired change is the median
of the nine candidate-minus-staging differences of process medians. The
floor is the greatest of the absolute A/A median difference and either
A/A half-range. Merge when at least one mode improves beyond its floor,
neither slows beyond its floor, and the differential, preflight,
formatting, strict Clippy, full Spark workspace tests and review pass.
Exclude a differing case before timing. An incomplete comparison or a
failed gate retains the candidate branch.

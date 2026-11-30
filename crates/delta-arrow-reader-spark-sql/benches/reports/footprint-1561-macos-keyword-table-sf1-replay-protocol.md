# Restored SF1 execution session for the SQL keyword table (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. The original run lost its temporary Delta snapshot.

## Apple Silicon, native macOS

Retain all 192 process records from the interrupted session, including
the 612 observations from 68 successful invocations. All 31 cells are
untimable in that session. Its observations do not enter the replay.

Restore SF1 outside the system temporary directory. Verify the six
Parquet files, base and derived Delta logs against the committed #1560
hashes, then repeat the paired SQL result, executed type and I/O
preflight. Record the restoration and the preflight. Run all 31 cells
from block one, with the same original and candidate binaries, two
staging A/A arms, nine alternating blocks, and the original per-cell
sample counts. Keep all replay observations. The wall-time bound
remains four hours. Check the fixture again after the session.

The paired median of block differences decides each cell. The floor is
the greatest of the absolute difference of A/A medians and the two A/A
half-ranges. A delta above the floor is slower, a delta below the
negative floor is faster and other deltas are within the floor. Apply
the original control comparison rule. The Spark planning gate has
already decided the candidate. Complete the scalar session separately.

[Original timing protocol](footprint-1561-macos-keyword-table-hot-protocol.md),
[replay manifest](../macos_footprint/keyword-table-execution-replay.json).

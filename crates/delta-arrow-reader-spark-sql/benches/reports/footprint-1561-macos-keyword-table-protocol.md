# SQL keyword table version trial (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release.

## Apple Silicon, native macOS

The linked CLI selected phf 0.13.1 for Sail's SQL keyword map and
0.12.1 for chrono-tz. The candidate rebuilds Sail's map with the
version already selected by chrono-tz. The macro still takes its
inputs from the same committed keyword list. Both Spark and linked
lockfiles lose one phf and one phf_shared version.

Compare the generated keyword lookup, each keyword's alias and ANSI
reservation flags, and complete lexer outputs and errors in both
products. Use the committed keywords with upper, lower, mixed-case and
near-miss spellings. Include Unicode case conversions. Compare all
1,131 distinct SQL strings from the 30 frozen benchmark manifests under
all eight combinations of lexer options. The [lexer check](../macos_footprint/keyword_proof.py)
compares the output streams byte for byte and records matching counts.

Use the unchanged #1561 release profile and native strip procedure.
The linked CLI must pass the Spark planning probe, the version
comparison and the native typed BIGINT query. Keep the change only if
the candidate has fewer stripped bytes, the differential and complete
workspace pass, and the applicable timing gates pass. A tie or increase
holds the candidate at the size gate. If it is smaller, commit a paired
startup and SQL planning schedule before timing. The prior trial's
samples do not enter its decision.

[Product and proof revisions](../macos_footprint/keyword-table.json),
[initial dependency attribution](footprint-1561-macos-attribution.md).

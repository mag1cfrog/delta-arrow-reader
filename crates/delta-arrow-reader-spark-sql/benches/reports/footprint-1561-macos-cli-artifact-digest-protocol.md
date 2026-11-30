# CLI result manifest digest trial (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release.

## Apple Silicon, native macOS

The linked CLI builds sha2 0.10.9 for native result manifests and
0.11.1 for SQL functions. The trial changes the CLI dependency to
0.11. Both uses then select 0.11.1 in the linked release. The first
attribution assigned 7,776 bytes of linked code to the 0.10 object.
Measure the complete stripped binary to determine the saving.

The manifest-only draft did not compile because the new digest type
does not implement Rust's LowerHex formatting trait. The two manifest
writers now use hex 0.4.3, already present in both release graphs.
Existing tests continue to compute their expected values with the
original sha2 0.10 dev-dependency. No size or timing observation was
taken from the unbuildable draft.

Use the original release profile, target, deployment target and strip
command. Compare the two ordinary linked executables. Check the
proof-only Spark planning command, CLI version and typed native query.
Write JSON and Arrow results with manifests for zero, three and 65,536
rows. Compare result bytes, manifests, CLI receipts and the digest of
the SQL input. Independently compute the expected SHA-256 of each
result file and SQL input. Run the CLI artifact tests and the full
Spark workspace.

A candidate whose stripped linked size equals or exceeds the original
stays on its branch. If it is smaller and its outputs agree, commit
the native timing protocol before running it. Compare stock with stock
and linked with linked for startup, result publication with manifests,
and controls without manifests. A slower affected cell beyond its
paired A/A floor holds the candidate. Apply the existing control rule
to an above-floor change on an untouched path. Only a smaller candidate
with passing correctness and timing gates can merge.

[Product and proof revisions](../macos_footprint/cli-artifact-digest.json),
[initial size attribution](footprint-1561-macos-attribution.md).

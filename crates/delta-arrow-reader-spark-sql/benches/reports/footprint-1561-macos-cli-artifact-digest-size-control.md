# CLI artifact digest size comparison at a common source path (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release.

## Apple Silicon, native macOS

The first linked candidate occupied 161,352,624 stripped bytes against
161,352,688 for the original. The builds used different source checkout
paths. Confirm the 64-byte difference at the original linked proof's
source path. This comparison uses the same two proof revisions and the
existing size rule.

At a single clean checkout path, build the original ordinary linked
proof and then the candidate. Use the same compiler, target directory,
release profile, flags, local dependency paths and native strip tool.
Preserve each ordinary and stripped executable before switching
revisions, verify the version and planning probe and compare the
typed native query. Record both size receipts and whether the original
binary reproduced its historical size and checksum. The common-path
comparison decides the size gate. An equal or larger candidate is held.
A smaller one proceeds to the already specified correctness and timing
gates. No elapsed time from this build comparison enters a decision.

[First size receipt](footprint-1561-macos-cli-artifact-digest-initial-size.json),
[ordinary output checks](footprint-1561-macos-cli-artifact-digest-ordinary-artifacts.json),
[original size rule](footprint-1561-macos-cli-artifact-digest-protocol.md).

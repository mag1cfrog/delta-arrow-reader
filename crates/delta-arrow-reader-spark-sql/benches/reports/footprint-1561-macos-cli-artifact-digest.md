# Native CLI result manifest digest trial (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Stock product revisions are `2f8e6fd4` and `4b960e46`.

## Apple Silicon, native macOS

The common-path linked build shrank from 161,352,688 to 161,352,624
stripped bytes, a saving of 64 bytes. The earlier build at a separate
candidate path yielded the same sizes. The freshly rebuilt baseline
matched the historical stripped size but had different ordinary and
stripped executable hashes. The paired comparison uses the fresh
builds from the common checkout. Both returned the same typed BIGINT
result and version and passed the linked planning probe.

The initial ordinary releases agreed on six JSON and Arrow artifacts:
zero, three and 65,536 rows, with and without result manifests. The
complete output bytes matched. Both CLI receipts and the optional
manifests matched between releases, including the independently checked
SHA-256 values for result bytes and SQL inputs. Existing tests still use
the original sha2 version as their reference. The linked release graph
uses the single 0.11.1 version and its selected hex 0.4.3 encoder.
The fresh four-build native timing session is pending.

[Common-path size receipt](footprint-1561-macos-cli-artifact-digest-common-size.json),
[initial size receipt](footprint-1561-macos-cli-artifact-digest-initial-size.json),
[native artifact checks](footprint-1561-macos-cli-artifact-digest-ordinary-artifacts.json),
[preregistered timing schedule](footprint-1561-macos-cli-artifact-digest-timing.md).

# Native CLI result manifest digest trial (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Stock product revisions are `2f8e6fd4` and `4b960e46`.

## Apple Silicon, native macOS

The candidate meets the size and timing gates. It saves 64 stripped
bytes in the linked CLI. All 12 stock and linked timing cells stayed
within their own A/A floors. The ordinary stock executable grew by
16,336 bytes. The [PR](https://github.com/mag1cfrog/delta-arrow-reader/pull/1683)
records the pre-merge Spark workspace check.

The common-path linked build shrank from 161,352,688 to 161,352,624
stripped bytes, a saving of 64 bytes. The earlier build at a separate
candidate path yielded the same sizes. The freshly rebuilt baseline
matched the historical stripped size but had different ordinary and
stripped executable hashes. The paired comparison uses the fresh
builds from the common checkout. Both returned the same typed BIGINT
result and version and passed the linked planning probe.

The initial ordinary releases agreed on six JSON and Arrow artifacts:
zero, three and 65,536 rows, with and without result manifests. The
complete output bytes matched. The CLI receipts and optional
manifests matched between releases, including the independently checked
SHA-256 values for result bytes and SQL inputs. Existing tests still use
the original sha2 version as their reference. The linked release graph
uses the single 0.11.1 version and its selected hex 0.4.3 encoder.
The common-path timing results appear below.

[Common-path size receipt](footprint-1561-macos-cli-artifact-digest-common-size.json),
[initial size receipt](footprint-1561-macos-cli-artifact-digest-initial-size.json),
[native artifact checks](footprint-1561-macos-cli-artifact-digest-ordinary-artifacts.json),
[preregistered timing schedule](footprint-1561-macos-cli-artifact-digest-timing.md).

The ordinary stock CLI measured 115,983,200 stripped bytes before and 115,999,536 after (+16,336 bytes). The linked CLI saved 64 bytes. Both size pairs used a common source path within their graph.


## Native process timing on Apple Silicon, native macOS

The native CLI passed strict Clippy and 12 artifact tests, with 0 failures and 0 ignored. Within each graph, all four ordinary and QoS releases agreed byte for byte on all six outputs, both publication modes and their receipts. Across graphs, all three complete JSON documents decoded identically and the three Arrow streams matched byte for byte. The table gives fresh-process wall time in ms. Each paired change uses nine blocks and the larger of the two builds' A/A floors.

| Graph | Command | Staging ms | Candidate ms | Paired ms | Floor ms | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| linked | version | 207.982 | 207.429 | -0.872 | 1.898 | within floor |
| linked | trivial | 214.504 | 213.681 | -1.062 | 8.756 | within floor |
| linked | json-manifest | 239.343 | 239.194 | +0.290 | 4.481 | within floor |
| linked | json-plain | 232.086 | 231.362 | -0.723 | 4.421 | within floor |
| linked | arrow-manifest | 235.053 | 230.882 | -2.298 | 7.271 | within floor |
| linked | arrow-plain | 225.433 | 225.951 | -0.056 | 3.938 | within floor |
| stock | version | 142.751 | 142.470 | +0.078 | 1.507 | within floor |
| stock | trivial | 149.329 | 148.566 | -1.074 | 4.017 | within floor |
| stock | json-manifest | 175.178 | 172.570 | -4.676 | 5.552 | within floor |
| stock | json-plain | 166.253 | 165.450 | -0.803 | 8.038 | within floor |
| stock | arrow-manifest | 168.415 | 167.295 | -2.567 | 13.502 | within floor |
| stock | arrow-plain | 160.902 | 159.059 | -1.884 | 6.199 | within floor |

Every one of the 1,944 timed processes exited successfully.
[Raw observations](footprint-1561-macos-cli-artifact-digest-samples.jsonl.gz), [cell table](footprint-1561-macos-cli-artifact-digest-cells.csv), [all decisions](footprint-1561-macos-cli-artifact-digest-decisions.json),
[native artifact equality](footprint-1561-macos-cli-artifact-digest-all-artifact-checks.json), [startup equivalence](footprint-1561-macos-cli-artifact-digest-startup-preflight.json),
[CLI test outcomes](footprint-1561-macos-cli-artifact-digest-cli-tests.json), [bound releases](footprint-1561-macos-cli-artifact-digest-releases.json).

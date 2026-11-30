# Native linked CLI footprint and startup (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0. The release profile and native archive settings are fixed in the [protocol](footprint-1561-macos-baseline-protocol.md).

## Apple Silicon, native macOS

Clean build time is one observed wall time per empty target directory. The native archives contain the ordinary executable, LICENSE and NOTICE.

| Build | Clean release (s) | Original bytes | Stripped bytes | Stripped MiB | Archive bytes | Selected packages |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| stock | 923.802 | 136,846,848 | 115,983,200 | 110.610 | 46,114,380 | 307 |
| forks-only | 905.136 | 137,120,288 | 116,202,320 | 110.819 | 46,324,877 | 307 |
| linked | 1271.366 | 206,093,632 | 161,352,688 | 153.878 | 64,774,277 | 454 |

Linking added 45,150,368 stripped bytes (43.059 MiB), 18,449,400 archive bytes and 147 selected packages over forks-only. The forks-only build selected 16 of the 18 local overrides in its CLI graph. The linked proof selected all 18. All four root workspace members were retained. The scratch branch alone adds a reachable call to configure the Spark session, plan a query and create its physical plan.

## Fresh-process startup

Apple Silicon, native macOS

All times are ms. Each arm median within a block uses three fresh processes. Each comparison uses nine paired block differences and the larger of the two builds' A/A floors.

| Command | Reference | Trial | Reference ms | Trial ms | Paired change ms | A/A floor ms | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| version | stock | forks-only | 143.168 | 143.762 | +0.775 | 5.649 | not resolvable on Apple Silicon |
| version | stock | linked | 143.168 | 208.785 | +65.296 | 7.962 | slower |
| version | forks-only | linked | 143.762 | 208.785 | +65.390 | 7.962 | slower |
| trivial | stock | forks-only | 148.784 | 149.605 | -0.202 | 5.572 | not resolvable on Apple Silicon |
| trivial | stock | linked | 148.784 | 214.169 | +66.284 | 8.921 | slower |
| trivial | forks-only | linked | 149.605 | 214.169 | +64.939 | 8.921 | slower |

The three ordinary and three QoS-instrumented executables agreed on the version output and the complete result and executed type of the trivial BIGINT query. Both linked executables also passed the isolated Spark planning check. The session retained all 486 fresh-process observations.

[Clean build samples](footprint-1561-macos-baseline-clean-samples.jsonl.gz) | [Selected package graphs](footprint-1561-macos-baseline-graphs.json.gz) | [Archive receipts](footprint-1561-macos-baseline-archives.json) | [Binary receipts](footprint-1561-macos-baseline-binaries.json) | [Result checks](footprint-1561-macos-baseline-preflight.json) | [Startup decisions](footprint-1561-macos-baseline-startup-decisions.json) | [Compressed startup samples](footprint-1561-macos-baseline-startup-samples.jsonl.gz).

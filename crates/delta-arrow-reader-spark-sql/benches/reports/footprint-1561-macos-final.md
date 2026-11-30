# Final linked CLI footprint and startup (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release on aarch64-apple-darwin. The [protocol](footprint-1561-macos-final-protocol.md) fixes the source, profile, strip and archive steps.

## Apple Silicon, native macOS

The final linked build adds 45,183,312 stripped bytes, 18,464,078 archive bytes and 141 selected packages over forks-only. Each clean time is one observation from a new target directory. The strip and archive steps used the three ordinary release binaries. The [initial report](footprint-1561-macos-baseline.md) contains the original receipts.

| Build | Stage | Clean build s | Original bytes | Stripped bytes | Archive bytes | Packages |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| stock | Before | 923.802 | 136,846,848 | 115,983,200 | 46,114,380 | 307 |
| stock | After | 906.365 | 136,868,960 | 115,999,536 | 46,129,638 | 312 |
| forks-only | Before | 905.136 | 137,120,288 | 116,202,320 | 46,324,877 | 307 |
| forks-only | After | 913.352 | 137,087,120 | 116,169,312 | 46,299,889 | 312 |
| linked | Before | 1271.366 | 206,093,632 | 161,352,688 | 64,774,277 | 454 |
| linked | After | 1245.553 | 206,099,840 | 161,352,624 | 64,763,967 | 453 |

## Startup on Apple Silicon, native macOS

Every arm used three fresh processes per block. The paired change is the median of the nine block differences. The floor is the larger A/A floor for the two paired builds. Each decision uses only its own session.

| Stage | CLI command | Builds | Reference ms | Trial ms | Paired ms | Floor ms | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| Before | version | stock to forks-only | 143.168 | 143.762 | +0.775 | 5.649 | within floor |
| After | version | stock to forks-only | 142.416 | 143.980 | +0.556 | 8.486 | within floor |
| Before | version | stock to linked | 143.168 | 208.785 | +65.296 | 7.962 | slower |
| After | version | stock to linked | 142.416 | 208.688 | +65.784 | 8.486 | slower |
| Before | version | forks-only to linked | 143.762 | 208.785 | +65.390 | 7.962 | slower |
| After | version | forks-only to linked | 143.980 | 208.688 | +65.573 | 8.464 | slower |
| Before | trivial | stock to forks-only | 148.784 | 149.605 | -0.202 | 5.572 | within floor |
| After | trivial | stock to forks-only | 148.666 | 149.976 | +1.563 | 5.911 | within floor |
| Before | trivial | stock to linked | 148.784 | 214.169 | +66.284 | 8.921 | slower |
| After | trivial | stock to linked | 148.666 | 214.162 | +66.633 | 8.900 | slower |
| Before | trivial | forks-only to linked | 149.605 | 214.169 | +64.939 | 8.921 | slower |
| After | trivial | forks-only to linked | 149.976 | 214.162 | +65.511 | 8.900 | slower |

The final session kept all 486 fresh-process observations. The ordinary and QoS executables agreed on the version and typed native query, and both linked binaries passed the planning probe.

## Remaining linked size on Apple Silicon, native macOS

The final stripped difference consists of 33,428,108 code bytes, 3,320,706 read-only data bytes and 8,434,498 other bytes. The other sections include 4,737,312 bytes of exception frames, 2,171,732 bytes of exception tables and 777,752 bytes of unwind information. File headers, inter-section gaps and link-edit data account for another 732,006 bytes. The map attributes named symbols to their supplying objects and keeps padding and linker-owned bytes separate. The checked section hashes matched the ordinary releases.

The [complete file reconciliation](footprint-1561-macos-final-all-file-by-owner.csv) covers all 45,183,312 added bytes across 244 owner rows, including decreases. The ten largest increases are shown below. [On-disk sections](footprint-1561-macos-final-file-sections.csv).

| Crate or owner | Code change | Read-only change | Other change | Total added bytes |
| --- | ---: | ---: | ---: | ---: |
| sail-plan 0.7.1 | +11,759,912 | +609,493 | +2,622,044 | +14,991,449 |
| sail-function 0.7.1 | +6,521,784 | +368,584 | +1,231,228 | +8,121,596 |
| sail-sql-analyzer 0.7.1 | +4,521,352 | +83,662 | +744,428 | +5,349,442 |
| xee-interpreter 0.2.0 | +1,523,560 | +199,130 | +287,384 | +2,010,074 |
| sail-logical-plan 0.7.1 | +1,351,516 | +175,282 | +423,836 | +1,950,634 |
| datafusion-functions-nested 54.1.0 | +1,541,452 | +88,095 | +233,944 | +1,863,491 |
| datafusion-spark 54.1.0 | +1,007,576 | +83,517 | +233,244 | +1,324,337 |
| icu_collator 1.5.0 | +63,004 | +1,115,714 | +6,564 | +1,185,282 |
| delta-arrow-reader-cli | +670,472 | +44,733 | +142,524 | +857,729 |
| sail-common-datafusion 0.7.1 | +656,632 | +22,527 | +171,180 | +850,339 |

[Full per-crate difference](footprint-1561-macos-final-crate-sizes.csv), [section hashes](footprint-1561-macos-final-section-hashes.json), [generic families](footprint-1561-macos-final-generic-families.json), [function-family dependencies](footprint-1561-macos-final-family-dependencies.json).

## Reduction decisions

| Candidate | Stripped linked trial | Result |
| --- | ---: | --- |
| [Parser error finalization](footprint-1561-macos-parser-finalization.md) | -115,408 bytes | Held on Spark planning and scalar timing. |
| [SQL keyword table](footprint-1561-macos-keyword-table.md) | -66,048 bytes | Held on two Spark filter-planning cells. |
| [CLI artifact digest](footprint-1561-macos-cli-artifact-digest.md) | -64 bytes | Merged in #1683. All 12 timing cells were within their floors. The stock CLI grew 16,336 bytes in the common-path trial. |

[Clean build receipts and samples](footprint-1561-macos-final-clean-samples.jsonl.gz), [package graphs](footprint-1561-macos-final-graphs.json.gz), [archive receipts](footprint-1561-macos-final-archives.json), [binary receipts](footprint-1561-macos-final-binaries.json), [result preflight](footprint-1561-macos-final-preflight.json), [all startup decisions](footprint-1561-macos-final-startup-decisions.json), [compressed startup observations](footprint-1561-macos-final-startup-samples.jsonl.gz).

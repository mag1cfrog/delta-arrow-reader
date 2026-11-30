# Spark SQL keyword table version trial (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release, staging product `2f8e6fd4`, candidate `9948ab93`.

## Apple Silicon, native macOS

The linked CLI shrank from 161,352,688 to 161,286,640 stripped bytes,
a saving of 66,048. The ordinary binaries returned the same version
and typed BIGINT result. Both passed the linked Spark planning check.
The Spark and linked dependency graphs lost the separate phf and
phf_shared 0.13.1 versions. [Size receipt](footprint-1561-macos-keyword-table-size.json).

Both SQL lexers agreed on 2,195 keyword spellings and reservation
checks. They also produced identical tokens, spans and errors in
9,048 comparisons, covering 1,131 distinct statements from 30
committed manifests under eight lexer option sets.
[Complete lexer comparison](footprint-1561-macos-keyword-table-differential.json).

The two releases passed all 120 planning result and type checks and
agreed on 678 trace records. All 31 SF1 cells matched across builds.
FROM_CSV, FROM_JSON, GET_JSON_OBJECT and FLOOR matched on one million
rows in all nine scheduled function cells.
[Planning checks](footprint-1561-macos-keyword-table-plan-preflight.json),
[SF1 checks](footprint-1561-macos-keyword-table-execution-preflight.json),
[function checks](footprint-1561-macos-keyword-table-functions-preflight.json),
[timing protocol](footprint-1561-macos-keyword-table-hot-protocol.md).

Formatting, strict Clippy and the full Spark workspace passed on this Mac.
The run covered 252 test binaries, with 3,352 passing tests and three ignored.

## Startup on Apple Silicon, native macOS

The two linked executables ran in alternating order in each of nine blocks.
The floor is the larger of the two builds' A/A floors.

| Command | Staging ms | Candidate ms | Paired change ms | Floor ms | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| dar --version | 209.459 | 209.085 | -0.492 | 3.188 | within floor |
| Trivial BIGINT query | 214.377 | 214.775 | +0.558 | 4.217 | within floor |

All 324 fresh processes exited successfully.
[Startup results](footprint-1561-macos-keyword-table-startup-decisions.json), [preflight](footprint-1561-macos-keyword-table-startup-preflight.json),
[raw samples](footprint-1561-macos-keyword-table-startup-samples.jsonl.gz).

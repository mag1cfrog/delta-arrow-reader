# Archived numeric output formats on macOS (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `482672e6`,
archive `39277deb`, replay product `6e213e64`.

## Apple Silicon, native macOS

Hold `perf/1414-macos-to-char-literal-format`. The archive avoids
repeating a literal numeric format when the original broadcast fits
the Utf8 offset range. All four changes are not resolvable on
Apple Silicon at their A/A floors. The merge rule requires a
measured improvement beyond the floor in at least one mode.

| Function | ANSI | Staging | Replay | Paired change | A/A floor |
| --- | --- | ---: | ---: | ---: | ---: |
| TO_CHAR | Off | 188.897 | 188.048 | -0.241 | 13.528 |
| TO_CHAR | On | 188.966 | 188.295 | -0.595 | 7.572 |
| TO_VARCHAR | Off | 188.318 | 188.150 | -0.245 | 3.967 |
| TO_VARCHAR | On | 189.078 | 187.865 | -0.245 | 12.955 |

Values are ns per input row above the plain projection. Both
releases returned the same one million decoded rows and executed
types for each function and mode. The archived differential test
covers decimal, floating input, invalid formats, NULL and empty
batches. It exercises the original offset failure for an
8,192-row input and a 262,144-byte literal. Formatting, strict
Clippy and the full Spark workspace passed, with 3,348 tests and
three skipped across 249 test binaries.

The [protocol](functions-1414-macos-to-char-protocol.md),
[preflight](functions-1414-macos-to-char-preflight.json) and
[comparison](functions-1414-macos-to-char-comparisons.json)
bind the releases and result. The [compressed samples](functions-1414-macos-to-char-samples.jsonl.gz)
retain 144 processes and 1,296 observations.

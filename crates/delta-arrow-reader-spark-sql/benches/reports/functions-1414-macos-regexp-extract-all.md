# Archived REGEXP_EXTRACT_ALL replay on macOS (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `482672e6`, archive
`7c38659a`, replay product `9472af9e`.

## Apple Silicon, native macOS

Hold `perf/1414-macos-regexp-extract-all-group`. The archive checks
a valid constant capture group once per batch. Both paired changes
are not resolvable on Apple Silicon at this session's floors. The
merge rule requires a measured improvement beyond the floor in at
least one ANSI mode. Staging keeps the original row checks.

| ANSI | Staging | Replay | Paired change | A/A floor |
| --- | ---: | ---: | ---: | ---: |
| Off | 173.916 | 171.398 | -2.188 | 6.798 |
| On | 173.213 | 169.631 | -0.828 | 5.153 |

Values are ns per input row above plain projection. The pair used
the original million-row statement and both ANSI modes. Decoded
rows and executed types match across releases. The differential
test covers NULL, empty input, optional captures, Unicode and
invalid patterns and indices. Formatting, strict Clippy and the
full Spark workspace passed, with 3,348 tests and three skipped
across 249 test binaries.

The [protocol](functions-1414-macos-regexp-extract-all-protocol.md)
was committed before timing. The [compressed samples](functions-1414-macos-regexp-extract-all-samples.jsonl.gz)
retain 72 processes and 648 observations. The
[preflight](functions-1414-macos-regexp-extract-all-preflight.json)
and [comparison](functions-1414-macos-regexp-extract-all-comparisons.json)
bind the exact releases and the result.

# Guarded TO_NUMBER and TRY_TO_NUMBER literal settings (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Staging product `482672e6` and candidate `a0d2ebdd`.

## Apple Silicon, native macOS

All times are ns per input row above projection. Paired changes use the median of block differences.

| Function | ANSI | Staging | Candidate | Paired change | A/A floor | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `try_to_number` | off | 551.873 | 539.827 | -13.399 | 12.297 | faster |
| `try_to_number` | on | 549.072 | 545.993 | -1.982 | 6.761 | not resolvable on Apple Silicon |
| `to_number` | off | 547.685 | 538.688 | -10.575 | 8.996 | faster |
| `to_number` | on | 545.521 | 539.758 | -7.351 | 6.455 | faster |

The shared adapter passes the paired timing rule.

The parser reads entry zero of the format array. The candidate keeps a non-NULL Utf8 format singular when its full broadcast fits. The original expansion handles empty values, oversized formats and other argument shapes.

The SQL boundary test ran TO_NUMBER and TRY_TO_NUMBER in both ANSI modes. The original and candidate executors raise `offset overflow` for 8,192 rows and a 262,144-byte format. The unit differential also covers NULL, empty batches, bad format syntax and numbers that fail the format.

Both releases returned identical complete million-row results and executed types in both ANSI modes. Formatting, strict Clippy and the full Spark workspace passed, with 3,349 tests passing and 3 ignored in 250 binaries.

The session retained 1,296 observations in 144 processes.

[Protocol](functions-1414-macos-guarded-number-protocol.md) | [Result comparison](functions-1414-macos-guarded-number-preflight.json) | [Paired decisions](functions-1414-macos-guarded-number-comparisons.json) | [Compressed samples](functions-1414-macos-guarded-number-samples.jsonl.gz).

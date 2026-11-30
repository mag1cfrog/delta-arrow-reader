# Guarded FROM_JSON literal settings (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Staging product `a0d2ebdd` and candidate `8232cabe`.

## Apple Silicon, native macOS

All times are ns per input row above projection. Paired changes use the median of block differences.

| Function | ANSI | Staging | Candidate | Paired change | A/A floor | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `from_json` | off | 283.202 | 283.353 | +0.343 | 4.620 | not resolvable on Apple Silicon |
| `from_json` | on | 282.736 | 281.207 | -1.559 | 1.582 | not resolvable on Apple Silicon |

Hold `perf/1414-macos-guarded-json-schema`. The paired result falls short of the merge rule.

The parser reads the first schema entry. The candidate keeps this entry singular when its Utf8 broadcast fits. Option maps keep their original expansion.

The SQL test checks the original offset overflow with a valid schema padded to 262,144 bytes and 8,192 input rows in both ANSI modes. The unit differential also covers invalid and NULL JSON, invalid schemas, empty batches, and whole, NULL and sliced option maps.

Both releases returned identical complete million-row results and executed types in both ANSI modes. Formatting, strict Clippy and the full Spark workspace passed, with 3,351 tests passing and 3 ignored in 251 binaries.

The session retained 648 observations in 72 processes.

[Protocol](functions-1414-macos-guarded-json-protocol.md) | [Result comparison](functions-1414-macos-guarded-json-preflight.json) | [Paired decisions](functions-1414-macos-guarded-json-comparisons.json) | [Compressed samples](functions-1414-macos-guarded-json-samples.jsonl.gz).

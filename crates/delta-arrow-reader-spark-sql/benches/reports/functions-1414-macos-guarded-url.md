# Guarded PARSE_URL and TRY_PARSE_URL literal settings (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Staging product `a0d2ebdd` and candidate `c7d30957`.

## Apple Silicon, native macOS

All times are ns per input row above projection. Paired changes use the median of block differences.

| Function | ANSI | Staging | Candidate | Paired change | A/A floor | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `try_parse_url` | off | 187.504 | 182.016 | -5.483 | 1.429 | faster |
| `try_parse_url` | on | 188.044 | 182.090 | -6.015 | 0.902 | faster |
| `parse_url` | off | 186.527 | 181.479 | -5.095 | 5.721 | not resolvable on Apple Silicon |
| `parse_url` | on | 186.686 | 181.348 | -5.215 | 0.800 | faster |

The shared adapter passes the paired timing rule.

The parser borrows the literal URL part once for a nonempty Utf8 array and avoids constructing the absent query parameter for each row.

The SQL test checks the original offset overflow on an 8,192-row batch and a part padded to 262,144 bytes in both ANSI modes for both spellings. The unit differential exercises valid and invalid URLs, NULLs, authority and user information, components and unknown parts.

Both releases returned identical complete million-row results and executed types in both ANSI modes. Formatting, strict Clippy and the full Spark workspace passed, with 3,351 tests passing and 3 ignored in 251 binaries.

The session retained 1,296 observations in 144 processes.

[Protocol](functions-1414-macos-guarded-url-protocol.md) | [Result comparison](functions-1414-macos-guarded-url-preflight.json) | [Paired decisions](functions-1414-macos-guarded-url-comparisons.json) | [Compressed samples](functions-1414-macos-guarded-url-samples.jsonl.gz).

# Guarded FROM_CSV literal schema (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Staging product `482672e6` and candidate `8b48f16c`.

## Apple Silicon, native macOS

Values are ns per input row above the plain projection. Each paired change is the median of nine block differences.

| ANSI | Staging | Candidate | Paired change | A/A floor | Decision |
| --- | ---: | ---: | ---: | ---: | --- |
| off | 568.979 | 569.790 | +0.758 | 9.340 | not resolvable on Apple Silicon |
| on | 568.379 | 568.968 | -0.268 | 14.157 | not resolvable on Apple Silicon |

Hold `perf/1414-macos-guarded-csv-schema`. The pair does not meet the timing rule.

The profile counted 123 schema expansions per million input rows. The candidate gives the CSV parser one copy per nonempty batch when the padded schema fits in Utf8 offsets. The parser reads entry zero. Options retain their original padding.

Both releases returned identical complete values and executed types for one million rows in each ANSI mode. The unit differential covers valid CSV, invalid records and schemas, NULLs, options and empty batches. The original and candidate SQL executors both raise `offset overflow` on a valid 262,144-byte padded schema and an 8,192-row batch in each mode. The boundary is 2,147,483,648 bytes.

Formatting, strict Clippy and the full Spark workspace passed, with 3,349 tests passing and three ignored in 249 binaries. The paired comparison retained 648 samples in 72 processes.

[Protocol](functions-1414-macos-guarded-csv-protocol.md) | [Full result comparison](functions-1414-macos-guarded-csv-preflight.json) | [Paired decisions](functions-1414-macos-guarded-csv-comparisons.json) | [Compressed samples](functions-1414-macos-guarded-csv-samples.jsonl.gz).

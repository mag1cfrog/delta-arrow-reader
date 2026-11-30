# Fixed Float64 WIDTH_BUCKET bounds and count (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Staging product `c7d30957` and candidate `692ef38c`.

## Apple Silicon, native macOS

Times are ns per input row above projection. Each paired change is the median of nine block differences.

| Function | Mode | Staging | Candidate | Paired change | A/A floor | Result |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| WIDTH_BUCKET | spark-off | 4.906 | 3.991 | -0.918 | 0.060 | faster |
| WIDTH_BUCKET | spark-on | 4.889 | 3.983 | -0.915 | 0.062 | faster |
| FLOOR | native | 1.127 | 1.122 | -0.004 | 0.039 | not resolvable on Apple Silicon |
| FLOOR | spark-off | 0.920 | 0.922 | +0.004 | 0.018 | not resolvable on Apple Silicon |
| FLOOR | spark-on | 0.920 | 0.923 | +0.004 | 0.014 | not resolvable on Apple Silicon |

WIDTH_BUCKET passed the merge rule in both ANSI modes. All three FLOOR controls stayed within their session floors.

Both release executables returned the same million rows and executed types in all five cells. The native FLOOR control also agreed with both Spark modes. Differential tests compared scalar arguments with the original four-array calculation for empty and nullable batches, nonfinite values, reversed and subnormal ranges, boundary values and counts inside and outside the guard.

Formatting, strict Clippy and the full Spark workspace passed. The workspace ran 3,352 passing tests in 252 binaries, with 3 ignored. The paired session retained 1,620 observations in 180 processes.

[Protocol](functions-1414-macos-width-bucket-bounds-protocol.md) | [Result comparison](functions-1414-macos-width-bucket-bounds-preflight.json) | [Paired decisions](functions-1414-macos-width-bucket-bounds-comparisons.json) | [Compressed samples](functions-1414-macos-width-bucket-bounds-samples.jsonl.gz).

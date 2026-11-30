# Spark-only functions on macOS (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release.

## Apple Silicon, native macOS

The [baseline CSV](functions-1414-macos-baseline-costs.csv) records both ANSI modes of all 113 functions. None has a native reference. Of 30 functions previously identified as repeating constant work, 18 had that work removed before this round. The other 83 functions had no named constant work to remove. This round tested the remaining 12.

Values are ns per input row above projection. Each entry gives ANSI off/on. The paired change is the median of block differences, so it can differ from subtracting the two column medians. The candidate column includes measured trials held off staging. A change within the floor is not resolvable on Apple Silicon.

| Function | Staging | Candidate | Paired change | A/A floor | Disposition and evidence |
| --- | ---: | ---: | ---: | ---: | --- |
| FROM_XML | 1685.720/1690.955 (baseline) | untimed | n/a | n/a | [Held, oversized schema changes failure](functions-1414-macos-from-xml.md) |
| REGEXP_EXTRACT_ALL | 173.916/173.213 | 171.398/169.631 | -2.188/-0.828 | 6.798/5.153 | [Held, within floor](functions-1414-macos-regexp-extract-all.md) |
| TO_CHAR | 188.897/188.966 | 188.048/188.295 | -0.241/-0.595 | 13.528/7.572 | [Held, within floor](functions-1414-macos-to-char.md) |
| TO_VARCHAR | 188.318/189.078 | 188.150/187.865 | -0.245/-0.245 | 3.967/12.955 | [Held, within floor](functions-1414-macos-to-char.md) |
| TRY_TO_NUMBER | 551.873/549.072 | 539.827/545.993 | -13.399/-1.982 | 12.297/6.761 | [Merged, literal format](functions-1414-macos-guarded-number.md) |
| TO_NUMBER | 547.685/545.521 | 538.688/539.758 | -10.575/-7.351 | 8.996/6.455 | [Merged, literal format](functions-1414-macos-guarded-number.md) |
| FROM_CSV | 568.979/568.379 | 569.790/568.968 | +0.758/-0.268 | 9.340/14.157 | [Held, within floor](functions-1414-macos-guarded-csv.md) |
| FROM_JSON | 283.202/282.736 | 283.353/281.207 | +0.343/-1.559 | 4.620/1.582 | [Held, within floor](functions-1414-macos-guarded-json.md) |
| TRY_PARSE_URL | 187.504/188.044 | 182.016/182.090 | -5.483/-6.015 | 1.429/0.902 | [Merged, literal URL part](functions-1414-macos-guarded-url.md) |
| PARSE_URL | 186.527/186.686 | 181.479/181.348 | -5.095/-5.215 | 5.721/0.800 | [Merged, literal URL part](functions-1414-macos-guarded-url.md) |
| JSON_TUPLE | 342.002/341.993 (baseline) | untimed | n/a | n/a | [Held, oversized field differs from Spark 4.2.0](functions-1414-macos-json-tuple-fields.md) |
| WIDTH_BUCKET | 4.906/4.889 | 3.991/3.983 | -0.918/-0.915 | 0.060/0.062 | [Merged, fixed Float64 bounds](functions-1414-macos-width-bucket-bounds.md) |

The [literal preparation profile](functions-1414-macos-literal-settings-profile.md) covers the six withdrawn adapters. On the ordinary workload each adapter expanded one million literal slots in 123 batches. The [dependency profile](functions-1414-macos-dependency-settings.md) measured argument preparation inside the locked datafusion-spark 54.1.0 release. Preparation accounted for about 0.13% of JSON_TUPLE time and 8% of WIDTH_BUCKET time. Each timing report links its protocol, decisions and compressed raw observations.

The [oversized XML schema](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7259834943) and [oversized JSON field](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7265578357) were reported separately. Both functions were excluded from candidate timing. The remaining open work goes to Linux x86 confirmation.

The round retained 10,044 observations in 1,116 processes. The original baseline sweep is counted separately. The numeric adapter merged in [#1668](https://github.com/mag1cfrog/delta-arrow-reader/pull/1668) and the URL adapter merged in [#1674](https://github.com/mag1cfrog/delta-arrow-reader/pull/1674). The dependency change for WIDTH_BUCKET merged in [#1675](https://github.com/mag1cfrog/delta-arrow-reader/pull/1675). These three changes cover five functions. The other seven functions retain their staging paths.

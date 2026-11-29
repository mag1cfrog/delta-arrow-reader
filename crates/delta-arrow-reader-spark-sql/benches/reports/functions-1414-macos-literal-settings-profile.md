# Literal settings in six Spark SQL functions (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Apple Silicon, native macOS. Time is ns per input row. The share divides expansion time by the sum of expansion and inner-kernel time. Phase clocks sum work across batches.

| Function | ANSI | Scalar expansion | A/A floor | Inner kernel | Expansion share | Slots per query | Calls per query |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `from_csv` | off | 0.940 | 0.102 | 564.797 | 0.17% | 1,000,000 | 123 |
| `from_csv` | on | 0.951 | 0.099 | 563.496 | 0.17% | 1,000,000 | 123 |
| `try_to_number` | off | 0.465 | 0.015 | 547.983 | 0.08% | 1,000,000 | 123 |
| `try_to_number` | on | 0.463 | 0.017 | 547.981 | 0.08% | 1,000,000 | 123 |
| `to_number` | off | 0.457 | 0.030 | 542.090 | 0.08% | 1,000,000 | 123 |
| `to_number` | on | 0.456 | 0.019 | 540.684 | 0.08% | 1,000,000 | 123 |
| `from_json` | off | 0.852 | 0.080 | 284.556 | 0.30% | 1,000,000 | 123 |
| `from_json` | on | 0.840 | 0.102 | 284.337 | 0.29% | 1,000,000 | 123 |
| `try_parse_url` | off | 0.398 | 0.006 | 185.710 | 0.21% | 1,000,000 | 123 |
| `try_parse_url` | on | 0.398 | 0.005 | 185.744 | 0.21% | 1,000,000 | 123 |
| `parse_url` | off | 0.397 | 0.004 | 184.785 | 0.21% | 1,000,000 | 123 |
| `parse_url` | on | 0.398 | 0.004 | 184.957 | 0.21% | 1,000,000 | 123 |

The scratch release matched the ordinary release on complete million-row results and executed Arrow types for all six functions in both ANSI modes. The session retained 1,944 executions in 216 processes.

In every retained query, 123 calls copied the same schema, format or URL part into one million slots. Expansion time cleared the A/A floor for every function in both ANSI modes. CSV, JSON and numeric conversion read the schema or format from slot zero. URL parsing receives the part as a row array. A guarded candidate can keep ordinary settings singular and retain the existing broadcast when its length could overflow an Arrow offset.

[Protocol](functions-1414-macos-literal-settings-profile-protocol.md) | [Raw process samples](functions-1414-macos-literal-settings-profile-samples.jsonl.gz) | [Phase medians and floors](functions-1414-macos-literal-settings-profile-phases.json) | [Result comparison](functions-1414-macos-literal-settings-profile-preflight.json).

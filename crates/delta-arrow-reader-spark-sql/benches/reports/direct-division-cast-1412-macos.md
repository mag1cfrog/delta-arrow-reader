# Direct INT divisor conversion on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Merge the candidate. ANSI off saves 0.229 ns per input row against a 0.019 ns floor.
ANSI on saves 0.216 ns against a 0.068 ns floor. The native
control changes by +0.003 ns against a 0.008 ns floor.

The candidate removes the BIGINT conversion of a plain INT divisor
column in BIGINT / CAST(INT AS BIGINT). The ANSI-on plan applies
checked division directly to the converted DOUBLE. ANSI off applies
the same zero policy through INT NULLIF before converting to DOUBLE.
The native plan is byte-identical.

## Apple Silicon, native macOS

Times are ns per input row above projection. Paired changes and
native gaps are medians of within-block differences. The two
staging A/A arms determine each floor.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| DIVIDE (/) | Native | 1.718 | 1.721 | +0.003 | 0.008 | within floor |
| DIVIDE (/) | ANSI off | 2.101 | 1.867 | -0.229 | 0.019 | faster |
| DIVIDE (/) | ANSI on | 2.027 | 1.811 | -0.216 | 0.068 | faster |

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| DIVIDE (/) | ANSI off | +0.380 | +0.144 | 0.008 |
| DIVIDE (/) | ANSI on | +0.307 | +0.091 | 0.008 |

Both release executables matched all 1,000,000 decoded rows and
executed types with native in both modes. Nine frozen statements
matched exact results and errors, including signed zeros, masked
zeros, NaN, infinities, scalar positions, modulo and empty input.
The focused SQL test also compares the direct INT route against
the original BIGINT route with both signed limits, zero and NULL.
Formatting, strict Spark-package Clippy and the full workspace
passed with 3,345 passing tests, 3 skipped tests and 249 targets.

The [protocol](../macos_rounds/1412-direct-division-cast.md)
was committed at `29dd8aceb6163622a438c3dd18a4b75686dad3b0`
before clocks. The session completed 108 processes and retained
972 query/projection pairs.

- [Physical plans](direct-division-cast-1412-macos-plans.json)
- [Preflight and release receipts](direct-division-cast-1412-macos-preflight.json)
- [Exact paired estimates and native gaps](direct-division-cast-1412-macos-comparisons.json)
- [Compressed raw samples](direct-division-cast-1412-macos-samples.jsonl.gz)

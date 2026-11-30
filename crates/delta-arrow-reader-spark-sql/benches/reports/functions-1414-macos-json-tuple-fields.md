# JSON_TUPLE literal fields (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Staging product `a0d2ebdd`, candidate `9614820a`.
Apple Silicon, native macOS.

Hold `perf/1414-macos-json-tuple-literal-fields`. The ordinary million
rows and executed types match between the two releases. CHARACTER_LENGTH
also matches across releases in native DataFusion and both Spark modes.
The long-field check found a difference from Spark 4.2.0, so the paired
timing session never started. There is no candidate speed or native
timing decision.

The query is `SELECT id,json_tuple(json_s,'<field>') AS value FROM bench`.
Replace `<field>` with 262,144 lowercase ASCII x characters. Feed one batch
of 8,192 rows with ids 0 through 8191 and the JSON text `{}` in every row.
Spark 4.2.0 returned every id with a NULL string in both ANSI modes.
Both release executables failed with Arrow's `offset overflow` and exit
code 101 during the ANSI-off preflight. Each process exited before ANSI
on. The full field-name broadcast requires 2,147,483,648 bytes.

The candidate keeps that original failure. The proposed local dependency
was checked against the locked datafusion-spark 54.1.0 archive. Of 121
retained package files, only the JSON_TUPLE source differs. Formatting and strict Clippy passed. The full workspace passed 3,351
tests in 251 binaries, with three ignored. Staging keeps the registry
package.

[Finding on #168](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7265578357).
[Long-field outcomes](functions-1414-macos-json-tuple-fields-boundary.json).
[Ordinary and native preflight](functions-1414-macos-json-tuple-fields-preflight.json).
[Committed timing protocol](functions-1414-macos-json-tuple-fields-protocol.md).
[Staging attribution and raw samples](functions-1414-macos-dependency-settings.md).

# Archived FROM_XML replay on macOS (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `482672e6`,
archive `b6d9f8f34`, replay product `114d1e5b`.

## Apple Silicon, native macOS

Hold the archive on `perf/1414-macos-from-xml-scalar-settings`.
Both releases return the same million ordinary rows and executed
types in both ANSI modes. The long literal changes failure behavior
and makes the function ineligible for timing in this replay.

The boundary uses `SELECT id,xml_s FROM bench LIMIT 8192` from the
frozen fixture. It runs `SELECT id,from_xml(xml_s, '<schema>') AS value
FROM bench`, with `<schema>` replaced by `x BIGINT` right-padded with
spaces to 262,144 UTF-8 bytes. The first batch has 8,192 input rows.

| Release | Boundary outcome |
| --- | --- |
| Staging | Rust process exits 101 on Arrow `offset overflow` in ANSI off, before ANSI on starts |
| Archived replay | 8,192 rows in each ANSI mode with executed `(BIGINT, STRUCT<x: BIGINT>)` |

The staging adapter broadcasts the schema literal into an Arrow
Utf8 array before parsing it. The batch requires 2,147,483,648
bytes of value data, one byte beyond the signed 32-bit offset
range. The archived adapter supplies one copy, so it parses the
schema and returns rows. For example, the replay returns a NULL
struct for input ID 0 and `{x: 29}` for input ID 1.

The archived test, native macOS formatting and strict Clippy
passed. The full Spark workspace passed 3,348 tests with three
skipped across 249 test binaries. See the
[committed protocol](functions-1414-macos-from-xml-protocol.md),
[ordinary preflight](functions-1414-macos-from-xml-preflight.json)
and [boundary receipt](functions-1414-macos-from-xml-boundary.json).

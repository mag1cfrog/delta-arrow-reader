# Argument preparation in JSON_TUPLE and WIDTH_BUCKET (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. The profile uses the locked datafusion-spark 54.1.0 archive.

## Apple Silicon, native macOS

Times are ns per input row. Preparation is the enclosing adapter time minus inner-kernel time for each query.

| Function | ANSI | Adapter | Inner kernel | Preparation | Preparation A/A floor | Share of adapter | Calls per query |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `json_tuple` | off | 272.852 | 272.500 | 0.351 | 0.004 | 0.13% | 123 |
| `json_tuple` | on | 272.277 | 271.929 | 0.351 | 0.006 | 0.13% | 123 |
| `width_bucket` | off | 4.850 | 4.459 | 0.391 | 0.014 | 8.06% | 123 |
| `width_bucket` | on | 4.850 | 4.459 | 0.389 | 0.013 | 8.01% | 123 |

Each retained query sent one million input rows to the inner kernel. JSON_TUPLE expands its literal field name with `values_to_arrays` and indexes that array for every row of the JSON object lookup. WIDTH_BUCKET pads both bounds and the bucket count. The row loop reads all three and checks the same bound order and count again. The numerical measurement assigns the full per-row loop to the inner kernel.

The Spark workspace Cargo.lock selects the registry release. Cargo.toml can redirect that package with a workspace-local crates.io patch, as it does for datafusion-functions-nested. The package archive and both relevant upstream source files match the recorded checksums. UPSTREAM.md permits a local override with the original archive, a change notice on modified files, the package and file checksums in source-provenance.json, and the release notice. The stock root keeps its existing dependency graph. The new override must pass the Spark differential and full workspace tests as well as the paired native control checks. [Fork provenance](../../UPSTREAM.md#dependency-forks).

Both releases returned identical complete rows and executed Arrow types in all four cells. The A/A study retained 648 observations in 72 processes.

[Protocol](functions-1414-macos-dependency-settings-protocol.md) | [Upstream file checks](functions-1414-macos-dependency-settings-origin.json) | [Result comparison](functions-1414-macos-dependency-settings-preflight.json) | [Phase medians and floors](functions-1414-macos-dependency-settings-phases.json) | [Compressed samples](functions-1414-macos-dependency-settings-samples.jsonl.gz).

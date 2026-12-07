# Literal argument coverage for #1691

MacBook Pro Mac14,6, Apple M2 Max, native macOS 26.7.3. These are correctness checks against Spark 4.2.0.

The [registration inventory](registration-coverage.csv) includes all 632 active entries: 457 scalar, 84 aggregate, 81 window, nine generator and one table registration. It records the positions that have full row and executed-type checks on the corrected product. A blank entry means that this inventory provides no such check. It makes no claim about which argument types or overloads that function accepts.

## Verified positions

The [Spark capture](spark.json) covers 33 function, literal-type and argument-position combinations across 14 scalar spellings. Every comparison used a STRING or BINARY literal of 262,144 bytes, with both ANSI modes. Each expected result has one repeated value. The capture checked all 8,192 distinct IDs and every value before storing this compact representation.

The [Rust comparison](../../../tests/literal_scalar_results.rs) feeds the same 8,192 IDs in one record batch to the corrected product. It verifies each ID, each value, the two executed column types and the output batch count. The functions selected here return bounded-size scalar results. The physical plan must fold the long literal to a compact expression. Run the integration test with `cargo test --locked --test literal_scalar_results` from the Spark crate.

Across 66 configuration checks, the two engines agreed on all 540,672 result rows. The earlier [single-batch XML and JSON tuple checks](../../reports/fourth-1691-macos-cost.md) cover two more spellings and their second STRING argument. The published coverage therefore includes 16 registrations. The remaining 616 registrations still need an applicability determination or a recorded outcome for every applicable literal position. Additional overloads of the covered names can also require checks.

## Unobserved historical results

The archived [XML observation](../../reports/functions-1414-macos-from-xml-boundary.json) and [JSON tuple observation](../../reports/functions-1414-macos-json-tuple-fields-boundary.json) record the pre-fix ANSI-off outcomes. Neither contains an ANSI-on observation from the uncorrected executable. The four Spark captures and both corrected executions establish the post-fix rows and types. The two pre-fix ANSI-on exit codes and messages remain unobserved. #1691 remains open.

# Plain LIKE prefixes on nullable columns on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [LIKE attribution](../reports/like-1413-macos-attribution.md)
measured 2.839 to 2.853 ns per row in filtering and 1.125 to 1.132
ns in scattering. A plain default-escape ASCII prefix can use
Arrow LIKE with the existing source validity. The candidate
admits that route through the scalar evaluator's existing
argument-safety check. The Spark function and its mandatory
literal initialization and general conditional logic remain.

The [protocol manifest](1413-like-selection.json) pins both native
Rust 1.96.0 releases. Time the unchanged LIKE statement in
native and both ANSI modes, with both Spark modes as targets.
The [statement manifest](1413-like-selection-statements.json)
also carries the unchanged ILIKE statement and a row-dependent
valid LIKE pattern as Spark controls. All three native paths
are untouched controls.

Require exact decoded values and executed types across both
releases and native for all 1,000,000 rows per statement.
The focused SQL differential checks the physical admission for
the plain prefix, the fallback for a pattern column, the same
Boolean values and fields and an invalid pattern hidden by
a NULL source. Existing committed tests cover escaped patterns,
UTF-8 variants, empty inputs and the original local assertion
under LIMIT 0. Hold before timing if any outcome differs or the
full Spark workspace gate fails. Limit preflight to 180 seconds
per process and one hour overall.

Use mains power, High Power mode and caffeinate. The main
and worker threads verify user-interactive QoS. Omit CPU
pinning, the Linux address-space limit and peak RSS. Check for
other builds and benchmarks before each process.

Use two staging A/A arms for each cell. Run nine blocks,
reverse cell and arm order in alternate blocks and keep nine
query/projection pairs per process. Limit the run to 324
processes, 130 seconds per process and three hours overall.
Commit all compressed raw samples with the report.

Use the #1560 paired median and A/A floor. Merge if at least one
target ANSI cell improves beyond its floor and neither slows.
For a slower untouched control, compare normalized instructions
and state layouts of its executed routines. Waive only a
matching route as a build-layout shift. Hold for any remaining
slowdown, incomplete case, changed outcome or failed workspace
gate. Changes within their floors are not resolvable on Apple
Silicon.

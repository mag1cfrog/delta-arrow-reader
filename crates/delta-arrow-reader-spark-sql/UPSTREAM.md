# Source provenance

`vendor/sail/` contains eight crates extracted from Sail 0.7.1, upstream commit
`9544c9253e981a82c5f9e493c43ce98a4d9d41b7`. They retain parsing, resolution, SQL
functions and the execution extensions needed by registered DataFusion providers.
Sail services, Python execution, catalog backends and additional storage readers
are excluded from this selection.

The local Sail resolver casts the result of TO_NUMBER and TRY_TO_NUMBER
to DECIMAL(10,0) for a literal NULL format, including CAST(NULL AS STRING)
(#168). Keeping the call preserves input errors in ANSI mode. Other formats
still use the precision and scale from the existing number parser.
The [Spark 4.2.0 cases](tests/fixtures/real-delta-integration/release/null-number-format.sql.json) cover both ANSI modes.

The local Sail planner coerces two untyped NULL operands to DOUBLE for
addition, subtraction and multiplication (#168). Casting the operands
keeps their expressions in the plan. A typed operand still determines the
numeric type when the other operand is an untyped NULL.
The [Spark 4.2.0 cases](tests/fixtures/real-delta-integration/release/null-arithmetic.sql.json) cover both ANSI modes.

The local Sail VARIANT schema merger widens BIGINT and DOUBLE to DOUBLE
in either order (#168). Aggregate states, nested object fields and array
elements share this rule. Decimal handling and incompatible types retain
their previous rules.
The [Spark 4.2.0 cases](tests/fixtures/real-delta-integration/release/variant-numeric-merge.sql.json) cover both ANSI modes.

The local Sail TRY_PARSE_URL adapter treats the third argument as a
parameter name only for QUERY (#168). A missing value in that position
produces SQL NULL. Two-argument calls still extract the requested part,
and strict PARSE_URL keeps its existing behavior.
The [Spark 4.2.0 cases](tests/fixtures/real-delta-integration/release/url-query-argument.sql.json) cover both ANSI modes.

The local Sail CONV adapter shares prefix parsing and overflow checks
between fixed positive and negative destination bases (#168). A positive
destination prints the unsigned 64-bit value. A negative input at or above
the signed magnitude boundary saturates to the unsigned maximum when the
destination is positive. Signed formatting uses the unsigned magnitude
to handle the minimum signed value.
The [Spark 4.2.0 cases](tests/fixtures/real-delta-integration/release/conv-positive.sql.json) cover both ANSI modes.

The local Sail adapters preserve SQL NULL in IS_VALID_UTF8, REGEXP_SUBSTR
and TO_JSON (#168). UTF-8 validation distinguishes missing input from
malformed bytes. Pattern wrapping preserves a missing pattern. TO_JSON
distinguishes a top-level NullArray from a nested JSON null. DataFusion 56
already handles the empty REGEXP_INSTR pattern, so only tests changed for it.
The [Spark 4.2.0 cases](tests/fixtures/real-delta-integration/release/null-string-results.sql.json) cover both ANSI modes.

The local Sail resolver uses the same per-value conversion for CAST and
TRY_CAST from strings to an unqualified INTERVAL (#168). Invalid text
produces a NULL of type INTERVAL in either ANSI mode. The year-month and
day-time converters are unchanged. The [original literal](tests/fixtures/real-delta-integration/release/1899-cast.sql.json)
and [additional Spark 4.2.0 cases](tests/fixtures/real-delta-integration/release/calendar-cast.sql.json)
cover scalars, mixed columns, a partition field and rows read with a deletion vector.

The local Sail resolver preserves the arguments of GROUPING and GROUPING_ID
when matching them against the grouping list (#168). Other aggregates still
decode dictionary-encoded strings. The [Spark 4.2.0 cases](tests/fixtures/real-delta-integration/release/partition-grouping.sql.json)
distinguish a NULL region from a subtotal and check that an explicit cast or
a different column must match the grouping expression.

The local Sail SQL parser allows SAMPLE as a table alias (#1914).
TABLESAMPLE remains reserved for the sampling clause. The [Spark 4.2.0
cases](tests/fixtures/real-delta-integration/release/1914.sql.json)
keep the original unquoted VALUES query and cover aliases on registered
Delta tables, joins, derived tables and sampling clauses.

DataFusion 56 preserves output positions when it maps functional
dependencies through a projection (#1916). DAR uses that implementation.
The [Spark 4.2.0 cases](tests/fixtures/real-delta-integration/release/1916.sql.json)
include the [Mosha grouping suite](https://github.com/apache/spark/blob/v4.2.0/sql/core/src/test/resources/sql-tests/inputs/group-by-all-mosha.sql)
case 4, with its original rows supplied by a CTE.

The local Sail aggregate resolver uses the input name of a grouped column
when binding HAVING after GROUP BY ALL (#1915). Projection aliases remain
available when no grouped column matches. The [reference queries](tests/fixtures/real-delta-integration/release/1915.sql.json)
include cases 8, 29 and 35 of the [Spark 4.2.0 name precedence suite](https://github.com/apache/spark/blob/v4.2.0/sql/core/src/test/resources/sql-tests/inputs/name-precedence-in-order-by-and-having-with-conflicting-attributes.sql).
CTEs supply the original temporary view rows.

The local Sail resolver first used the per-value calendar interval converter
for TRY_CAST in #1899. The [Spark 4.2.0 cases](tests/fixtures/real-delta-integration/release/1899.sql.json)
cover that change on registered Delta tables in both ANSI modes.

The local Sail parser and analyzer allow either a parenthesized group or an
individual expression inside GROUPING SETS. A single expression becomes a
one-element group. The grammar snapshot records both choices. CUBE and ROLLUP keep
their previous grammar (#1902). The [Spark 4.2.0
cases](tests/fixtures/real-delta-integration/release/1902.sql.json) run against
registered Delta tables in both ANSI modes.

The local Sail join resolver evaluates each correlated EXISTS or IN on the input
that supplies its outer references. The boolean stays in ON. A final projection
removes the private columns. The existing projected-subquery support handles the
comparison without a dependency change (#1903). The [Spark 4.2.0
cases](tests/fixtures/real-delta-integration/release/1903.sql.json) run against
registered Delta tables in both ANSI modes.

The local Sail parser and analyzer place QUALIFY after SELECT and before DISTINCT.
The resolver binds output names first, carries the extra columns needed by the
predicate and removes them after the filter. The WHERE path stays unchanged
(#1900). The [Spark 4.2.0
cases](tests/fixtures/real-delta-integration/release/1900.sql.json) run against
registered Delta tables in both ANSI modes.

The local Sail aggregate resolver expands an unbound ALL into the nonaggregate
SELECT expressions. Local input columns and SELECT aliases take precedence. The
resolver expands wildcards first and preserves integer literals across ordinal
resolution (#1901). The [Spark 4.2.0
cases](tests/fixtures/real-delta-integration/release/1901.sql.json) run against
registered Delta tables in both ANSI modes.

The local Sail generator uses InlineOuter for VARIANT_EXPLODE_OUTER. The analyzer
keeps plain VARIANT_EXPLODE on the inner path for lateral table calls without a
join predicate. The [Spark 4.2.0
cases](tests/fixtures/real-delta-integration/release/variant.sql.json) run against
registered Delta tables in both ANSI modes.

The local Sail string adapter restores missing values for two-argument
REGEXP_COUNT. The native counter supplies the match counts. Neither argument is
evaluated twice. The [Spark 4.2.0
cases](tests/fixtures/real-delta-integration/release/regexp.sql.json) run against
registered Delta tables in both ANSI modes.

The local Sail regression accumulator checks the variance of x first for ordinary
REGR_R2(y, x), as it already did for windows. The update, merge and frame
algorithms stay unchanged (#1898). The [Spark 4.2.0
cases](tests/fixtures/real-delta-integration/release/1898.sql.json) run against
registered Delta tables in both ANSI modes.

The local Sail resolver checks the selected schema for an exact table name before
trying a unique ASCII case-insensitive match. A non-exact reference with two
matches fails as ambiguous. Bare CTE names use the same case folding so a local
definition still shadows a registered table. Catalog and schema selection remain
unchanged. The [Spark 4.2.0
cases](tests/fixtures/real-delta-integration/release/1904.sql.json) run against
registered Delta tables in both ANSI modes.

Dotted access to maps with numeric or DATE keys adapts
[Sail #2962](https://github.com/lakehq/sail/pull/2962) at
`3cc7777b5afa5311f9fa9ca056fa9e04764fd7f1`. For bound attributes
the local resolver uses the existing Spark cast for the lookup literal,
then the same extraction as a bracket lookup. ANSI errors stay in the
expression. String lookups keep the original spelling and whitespace.
The [Spark 4.2.0 queries](tests/fixtures/sail-regressions/2962.sql.json)
cover quoted names, nested maps, missing values, overflow and invalid
casts in both ANSI modes.

The local Sail window resolver in `sail-plan/src/function/window.rs`
casts a VOID argument to INT for BIT_AND, BIT_OR and BIT_XOR. This
matches Spark 4.2.0 even when the frame is empty. Explicit integer
types keep their width. The [window cases](tests/fixtures/real-delta-integration/release/bitnull.sql.json)
cover the [untyped NULL example on #168](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7663224133)
and registered Delta tables in both ANSI modes. The accumulators and
ordinary aggregate registrations are unchanged.

The Spark window for BIT_XOR adapts the non-null count from
[Sail #3134](https://github.com/lakehq/sail/pull/3134) at
`f01196c8a38dcb62604287549e4f934366cbcc7f`. The local sliding
accumulator delegates the XOR operation to DataFusion. It returns a
typed NULL when no value remains in the frame. The [Spark 4.2.0 queries](tests/fixtures/sail-regressions/3134.sql.json)
adapt upstream aggregate and window examples and exercise all four
signed integer widths with ROWS and RANGE frames.

The correlated aggregate tests adapt [Sail #3029](https://github.com/lakehq/sail/pull/3029)
at `d2f606767751cdc57f2ba92e99e1b9771a2415a9`. The local left join
already handles inequalities over joined inputs. Its per-row aggregation
uses FIRST_VALUE to carry outer columns. The local resolver restores
required outer fields after that step for global aggregates, since each
group contains a left row. The [Spark 4.2.0 queries](tests/fixtures/sail-regressions/3029.sql.json)
include nullable and repeated rows, empty inputs and multiple scalars.

The nested interval rules for CASE and IF adapt [Sail #2955](https://github.com/lakehq/sail/pull/2955)
at `5411f84330e8172acb22dd477044f42c07fcc2e5`. The local resolver tracks
qualifiers by field position through structs, arrays and map values.
It widens each known interval independently when combining branches.
Casts of extracted fields use the existing number conversion and
interval literal formatter. The [Spark 4.2.0 queries](tests/fixtures/sail-regressions/2955.sql.json)
adapt upstream examples and check nested types, values and NULLs.

The INTERVAL overloads of APPROX_PERCENTILE and PERCENTILE_APPROX adapt
[Sail 0.8.0](https://github.com/lakehq/sail/blob/v0.8.0/crates/sail-function/src/aggregate/approx_percentile.rs)
at `2880211d67f8e95eba23636080d06e23dcc3efb7`. The local implementation
feeds month or microsecond counts into the existing Spark 4.2.0 quantile
summary. It restores the interval storage type after selecting a rank.
The resolver keeps the SQL qualifier on scalar and array results for
aggregates and windows. It checks percentage and accuracy arguments
before execution for these overloads. The [Spark 4.2.0 queries](tests/fixtures/function-resolution/interval-percentiles.sql.json)
cover TYPEOF, numeric casts, fractional seconds, NULL inputs and errors.

FLOAT and DOUBLE casts to DECIMAL adapt [Sail #3024](https://github.com/lakehq/sail/pull/3024)
at `309b01a128232b1b39de6ab0376e1308deb7f298`. The local numeric cast widens
FLOAT to DOUBLE. It rounds small products directly when the rounding
boundary is outside the error margin. For ties and large products it uses
the local Spark floating-point formatter and the existing HALF_UP decimal
parser. Non-finite values give NULL in both modes. Finite overflow after
rounding raises an ANSI error or gives NULL in TRY_CAST and legacy mode.
Existing ANSI overflow errors keep their previous diagnostics. A value
that overflows only after rounding gets Spark's explicit condition.
The [Spark 4.2.0 cases](tests/fixtures/sail-regressions/3024.sql.json) include
literal and column inputs, a guarded expression and overflow in both modes.

The GROUP BY resolver adapts [Sail #2934](https://github.com/lakehq/sail/pull/2934)
at `48d23992510e710e3acbde958b92d22c52cc241e`. A grouped column keeps its
name when a cast would reuse it. The resolver names the computed output,
prefers the column in HAVING and binds a hidden ORDER BY cast before
substituting projection columns. Grouping sets keep the local bitmap logic.
The [SQL cases](tests/fixtures/sail-regressions/2934.sql.json) adapt the
upstream grouping, ordering and pivot examples to Spark 4.2.0 SQL.

The local ZIP_WITH and MAP_ZIP_WITH implementation adapts Sail 0.8.0
at `2880211d67f8e95eba23636080d06e23dcc3efb7`.
The upstream [array](https://github.com/lakehq/sail/blob/v0.8.0/crates/sail-function/src/scalar/array/array_zip_with.rs)
and [map](https://github.com/lakehq/sail/blob/v0.8.0/crates/sail-function/src/scalar/map/map_zip_with.rs)
functions use separate evaluators. Here both build pairs of input positions
for the local lambda evaluator. Arrays align by position. Maps match by key,
keeping left entries in order and appending keys unique to the right.
The [Spark 4.2.0 queries](tests/fixtures/function-resolution/zip-lambdas.sql.json)
check missing values, nested results, captures, NULL inputs and failures.

The Sail map lambda implementation adapts [MAP_FILTER](https://github.com/lakehq/sail/blob/v0.8.0/crates/sail-function/src/scalar/map/map_filter.rs),
[TRANSFORM_KEYS](https://github.com/lakehq/sail/blob/v0.8.0/crates/sail-function/src/scalar/map/transform_keys.rs)
and [TRANSFORM_VALUES](https://github.com/lakehq/sail/blob/v0.8.0/crates/sail-function/src/scalar/map/transform_values.rs)
from Sail 0.8.0 at `2880211d67f8e95eba23636080d06e23dcc3efb7`.
The local implementation shares one evaluator for the three functions.
It skips entries hidden by NULL maps, expands captured columns for visible
entries and reuses the local array filter and map duplicate policy.
The [Spark 4.2.0 queries](tests/fixtures/function-resolution/map-lambdas.sql.json)
cover typed results, captures, empty and NULL maps, invalid lambdas,
duplicate or NULL map keys and ANSI arithmetic errors.

The local Sail SQL analyzer and function resolver accept `collection` on
EXPLODE and POSEXPLODE and `input` on INLINE, including all three OUTER
forms. The resolver checks named arguments before passing their values
to the existing generators. For a single INLINE output it uses the struct
field name unless the caller supplies an alias. Named lateral table calls
preserve empty collections only with an explicit OUTER generator. LATERAL
VIEW retains its expression-only grammar. The [Spark 4.2.0 cases](tests/fixtures/function-resolution/generators.sql.json)
cover both ANSI modes, including errors, empty collections and NULLs.
Other signatures and positional calls keep the existing resolution path.

The local Sail BTRIM adapter casts binary sources and trim characters to
STRING with the same offset width, then calls the existing trim kernel in
source-first order. Nonbinary calls retain their original path. This is a
local adaptation of the behavior observed in Sail 0.8.0. No upstream function
crate was imported. The [Spark 4.2.0 examples](tests/fixtures/function-resolution/btrim.sql.json)
include mixed arguments, nullable columns and an unevaluated malformed row.
The [malformed inputs](tests/fixtures/function-resolution/btrim-malformed.sql.json)
record the existing UTF-8 boundary from #780 separately.

The aggregate resolver adapts [Sail #2925](https://github.com/lakehq/sail/pull/2925)
from commit `6f09e46213b06fed332b7b82d202f2ba039c1f3c`. DataFusion can give
different casts of the same input the same aggregate field name. Sail assigns
a private column ID to each colliding expression and resolves its references
by expression. DAR also checks aggregates added for ORDER BY against the
existing outputs. The [Spark 4.2.0 cases](tests/fixtures/function-resolution/aggregate-names.sql.json)
cover projections, HAVING, grouping sets, repeated expressions and sort keys
in both ANSI modes.

Sail casts a single untyped SUM argument to DOUBLE before aggregate or
window planning. A typed NULL keeps its declared input type. The
[Spark 4.2.0 capture](tests/fixtures/documented-replay/sum-null.json)
covers grouped sums, filters, DISTINCT, windows, empty inputs and a join
in both ANSI modes.

Sail's Spark REVERSE adapter reverses BINARY values byte by byte and preserves
their Arrow storage type. The [Spark 4.2.0 capture](tests/fixtures/documented-replay/reverse-binary.json)
includes the documented binary literal, a nullable binary column and STRING
and ARRAY controls in both ANSI modes.

Sail returns DATE for a literal NULL in MAKE_DATE. When the resolved
result of ARRAY_DISTINCT, SHUFFLE, SLICE, REVERSE or unary positive is
untyped, the planner supplies Spark's result type. The original
expression still evaluates its arguments. The [NULL result fixtures](tests/fixtures/ordinary-null-result-types/)
cover literals, inferred columns and typed neighbors in both ANSI modes.

The Spark REGEXP_COUNT and REGEXP_INSTR planners convert their native
BIGINT result to INT for the arities Spark accepts. The value evaluator
continues to handle the regex. The [Spark arity and result fixtures](tests/fixtures/ordinary-integer-types/regexp-integers/)
cover both ANSI modes.

The Sail planner widens narrow signed integers and untyped NULL to BIGINT
before computing a bitmap bucket or bit position. In particular, negating
TINYINT -128 now produces the bit position 128. The
[Spark capture](tests/fixtures/ordinary-integer-types/bitmap-integers/)
includes the lower and upper bound of every signed integer width.

The Sail REGR_COUNT accumulator emits signed BIGINT for grouped and window
results. Its internal count and merge state keep their unsigned representation.
The [Spark capture](tests/fixtures/ordinary-integer-types/regr-count/) includes
NULL pairs, empty groups, filters and sliding windows.

Spark PARSE_JSON and TRY_PARSE_JSON retain decimal VARIANT values when a
JSON number without an exponent fits Spark's decimal precision and scale.
The Sail adapter reads the number's original spelling from validated JSON.
An integer that fits BIGINT retains its integer encoding. The schema merger
combines the integer and fractional widths of compatible decimals, including
decimals nested in arrays and objects. Typed VARIANT_GET uses the stored
integer and scale for numeric targets. The [Spark captures](tests/fixtures/variant-number-schema/)
cover grouped schemas, numeric readers, NULLs and strict conversion failures.

TRY_PARSE_URL checks URI syntax before Sail's URL parser normalizes spaces
or treats malformed schemes as relative paths. The check covers the original
spelling of the scheme, escapes, bracketed authorities, path, query and
fragment. Valid references and strict PARSE_URL retain the existing component
extractor. The [Spark capture](tests/fixtures/try-parse-url-syntax/spark.json.gz)
includes accepted URI controls and every requested component.

Sail's BINARY OVERLAY evaluates each argument once. It joins the source
prefix, replacement bytes and source suffix using Spark's signed 32-bit
substring offsets. A negative removal length uses the replacement byte
length. The STRING overload keeps its existing planner and evaluator.
The [Spark capture](tests/fixtures/binary-string-signatures/spark.json.gz)
includes all four documented binary forms.

For BINARY input, the Sail LEFT planner calls Spark SUBSTRING with start 1
and the requested length. The existing substring kernel counts bytes and
accepts invalid UTF-8. LEFT on other input types keeps DataFusion's
implementation. The [Spark capture](tests/fixtures/binary-string-signatures/)
includes the string-function signatures resolved with binary operands.

Spark CONV accepts a constant negative destination base from -36 through -2.
The Sail adapter parses the input digits as an unsigned 64-bit magnitude,
formats the signed result and applies Spark's ANSI overflow rule.
Column-valued bases remain unsupported.
The [Spark capture](tests/fixtures/conv-signed-bases/spark.json.gz) covers
the signed destination range and the 64-bit boundaries.

For interval extraction, the Spark DATE_PART adapter reads HOUR and MINUTE
from the clock portion of a microsecond duration or calendar interval. Both
fields return TINYINT. MONTH returns the signed month remainder as TINYINT
for year-month and calendar intervals. For calendar intervals, DAY includes complete days
carried by the clock portion and SECOND retains six fractional digits.
The resolver passes the known qualifier so calls outside its field range keep
their previous execution path. EXTRACT and DATEPART use the same adapter.
The [interval field capture](tests/fixtures/interval-extract-fields/spark.json.gz)
covers every ANSI interval qualifier and the calendar interval.

Three-argument `max_by` and `min_by` share a bounded aggregate for grouped
queries and windows. The planner folds and checks the count. The accumulator
keeps the selected values and their encoded ordering keys, skips NULL keys,
and returns the values in rank order. The two-argument forms keep their
existing aggregate and sliding-window implementations. The
[Spark 4.2.0 capture](tests/fixtures/top-by-count/spark.json) covers both ANSI modes.

SELECT construction expands LATERAL VIEW clauses before applying WHERE, so
predicates can resolve every preceding generator's outputs. Existing generator
resolution and filtering build the resulting plan without changing native SQL.

Spark field access propagates a nullable parent's logical NULLs into the
selected child after native GetField validation and inference. Each field step
uses its already evaluated parent once, including nested, lambda, outer and
wildcard paths. Non-null constructed STRUCTs retain native GetField, and
ARRAY-of-STRUCT projection retains its existing parent masks. The adaptation
does not override native SQL's function registration or optimizer rules.
Union and run-encoded children reuse Arrow's null extension because those
layouts cannot carry a top-level NULL bitmap.

The extraction and accepted repairs come from the frozen DAR branch at commit
`c426ef86e4da43eb57f270f1a4945c9dcc6559fe`. The final accepted runtime change was
[PR #291](https://github.com/mag1cfrog/delta-arrow-reader/pull/291), merged as
`2a82385d1d420cbd88461d43ad6015801e3647ea`. PR #292 added the coverage index without
changing the runtime. The unreviewed #293 candidate is not included.

The final runtime's changed sources were reconstructed from the frozen
`empty-input-scalar-runs.json.gz` and `local-decimal-cast-runs.json.gz` archives.
Earlier accepted dependency additions that were absent from the final change
list are included as well. [source-provenance.json](source-provenance.json)
identifies their archived members or patches and source checksums. It separates
the accepted source hashes from the consolidated files and records subsequent
review fixes.

Later source moves retain their original inventory paths and hashes, with a
`renamed_to` path to the current file. Compatibility changes after consolidation
are recorded in Git rather than rewriting the accepted source checksums.

Spark expression preparation resolves CURRENT_DATE and CURRENT_TIMESTAMP from
the execution's query clock before evaluating parent casts and arithmetic.
All occurrences share that instant. Native DataFusion queries keep their own
clock simplification when no Spark query clock is supplied.
CURRENT_DATE and CURDATE derive their date from the session-zone-tagged timestamp,
so Spark SQL options need not change the host session's default time zone.

Function arguments reuse projection wildcard expansion before ordinary arity
checks and lambda-parameter binding. Qualified stars retain the projection
resolver's column order, including USING keys. COUNT(*) and COUNT(DISTINCT *)
keep their aggregate-specific handling. Nested struct stars reuse the existing
multi-expression lowering rather than reaching scalar evaluation as one value.

Spark physical planning aligns result metadata after logical optimization.
Copied result annotations on aliases are removed while retaining Arrow extension
metadata. UNION input fields retain compatible metadata from the resolved UNION
and their Arrow type extensions; only conflicting annotations need value-forwarding
metadata wrappers. The original provider fields and value buffers are unchanged.
Metadata UDFs and literals keep their own physically realized annotations. Native
DataFusion queries do not enter this Spark-specific rewrite.

MAP_VALUES uses DataFusion's existing implementation, which forwards the map's
value field and buffers into an array. It no longer casts the input and result
to restore array-element nullability; that restoration could reject valid STRUCT
values as an unsupported narrowing cast.

Unknown-column errors name the requested identifier and the visible input,
outer-query, aggregate, sort and lambda bindings using SQL-quoted names.
JOIN USING lists only the failing input's columns. Sort retries keep errors from
attempts that bound the earlier missing reference, preserving concrete type
failures and avoiding false missing-column reports.

## Dependency forks

The Spark workspace overrides 17 dependencies in [Cargo.toml](Cargo.toml).
The reader and CLI use their own workspace and lockfile. DataFusion 56
handles sliding MIN/MAX on empty frames, so the Spark workspace also uses
the registry build of `datafusion-functions-aggregate`.

| Source | Version | Retained changes |
| --- | --- | --- |
| DataFusion common | 56.0.0 | Preserve list element fields and check for decimal overflow before rewriting casts |
| DataFusion expression and execution crates | 56.0.0 | Keep Spark-specific coercion, row error order, subquery bindings, hidden sort columns and window frames |
| DataFusion nested functions | 56.0.0 | Preserve MAP_ENTRIES fields and support mixed offsets in MAP |
| DataFusion Spark | 56.1.0 | Reuse fixed WIDTH_BUCKET bounds and literal JSON_TUPLE keys within a batch |
| DataFusion datasource | 56.0.0 | Use the full table width when mapping filters through projections on custom file sources |
| DataFusion SQL | 56.0.0 | Distinguish explicit NULL RANGE bounds from UNBOUNDED when generating SQL |
| Arrow array | 60.2.0 | Format checked integer overflow errors outside the hot loop |
| Arrow arithmetic | 60.2.0 | Set the output length once for fallible operations on arrays without NULLs. See the [release comparison for #1990](benches/arrow_arith_1990/README.md). |
| Arrow cast | 60.2.0 | Handle binary slices and strict string parsing up to the first error |
| lexical-parse-float | 1.0.6 | Hexadecimal floating-point parsing used by Spark string casts |
| xot | 0.31.2 | Standard iterators for level order, namespace lookup and serialization |

The [source inventory](source-provenance.json) lists each package and the
checksum of its crates.io archive. Modified dependency files carry a DAR
notice. Cargo builds the checked-in source directly. Historical patch
files record earlier changes.

The release NOTICE records the upstream release commits for the local forks.

| Source | Upstream commit |
| --- | --- |
| Arrow Rust 60.2.0 | `5d46410e46b2f5c09fc5dbdef856efcc28541c85` |
| DataFusion 56.0.0 | `7e7ae72a820e2bf87da1205b96639fba334ed2f7` |
| DataFusion Spark 56.1.0 | `a803521da618c2bed74be4eae5a4c7330f15b5c7` |
| rust-lexical, lexical-parse-float 1.0.6 | `ddfc0f6bfcc0085ff982f567f41f24a5541a14ea` |

Sail's `jiter` dependency uses the upstream 0.16.0 release for the linked
workspace proof in #1557. Its optional Python dependency accepts PyO3 0.29,
which lets the root resolver keep the existing Python member. Sail enables
`num-bigint` and disables default features. The Python and new Serde features
are off.
[Upstream release](https://github.com/pydantic/jiter/releases/tag/v0.16.0)

The xot fork starts at upstream commit `4a44505f23844d6101a8da7397e434562b1ac513`.
Its three generator sites now use standard iterators, removing genawaiter and
both of its macro packages. The upstream crate's traversal and serialization
tests are retained.
[Upstream xot source](https://github.com/faassen/xot/tree/4a44505f23844d6101a8da7397e434562b1ac513)

In the DataFusion nested-functions fork, MAP_ENTRIES keeps the declared
`key` and `value` fields. When the input uses other entry names, it reuses
the child arrays under the declared fields.
The list keeps the original offsets and NULL bitmap. Invalid layouts return
an Arrow error through the checked constructors.

DataFusion 56 treats SIMILAR TO as a whole-string SQL pattern. Spark
REGEXP and RLIKE search for a match anywhere in the string. The Sail
resolver uses DataFusion's regex operator for these searches, including
patterns supplied by a column. A short literal word can use LIKE with
a wildcard on each side.
The [operand tests](tests/regex_operand_coercion.rs) cover string representations,
NULLs, dictionary behavior, flags, required errors and native SQL admission.

Before simplifying a comparison with a decimal cast, both optimizers check
that the target can hold the integral part of every input. Otherwise a
rewrite could hide a CAST overflow or change a TRY_CAST NULL into a boolean.
LPAD and RPAD also skip negative and out-of-range lengths when reserving
output space. Each row still goes through the length check.

Typed List and LargeList literals retain their complete element fields when
converted from Arrow rows or cast to a declared list type. For example, an
element named `kept_element` with `source=constant-coordinate-test` keeps that
metadata after a constant `SLICE(..., 1, 1)`, including nested and empty results.
The shared single-row list builder uses the supplied field and Arrow's existing
constructors, which still reject mismatched child types and required elements
containing logical NULLs. The [literal field tests](tests/array_functions/literal_list_fields.rs)
cover direct scalar construction, conversion, casts, folding and NULL parents.
SLICE retains required Struct elements through result declaration and literal
folding while allowing NULLs in optional Struct children. Its native result
adaptation uses checked Arrow casts after removing hidden NULL children from
NULL list parents with required elements.

Arrow cast also exposes `parse_string_rows_until_error` for callers that need
successful rows before a strict parse failure. It reuses the primitive parser
and strict loop for Utf8, LargeUtf8 and Utf8View, returning the exact preceding
rows, including NULLs, plus the first failing input index and original Arrow
error. Existing strict cast calls still return that error directly, and safe
casts still replace invalid values with NULL. The
[integration tests](tests/string_cast_rows.rs) cover the public API and existing
cast compatibility. This primitive does not change SQL error ordering.

Binary, LargeBinary and BinaryView casts to Utf8, LargeUtf8 and Utf8View preserve
valid visible values when retained bytes or NULL payloads contain malformed
UTF-8. Checked conversions remain the fast path. Their builder fallback copies
only visible non-NULL values; active malformed values retain the original
strict error or become NULL in safe casts. The
[binary slice tests](tests/binary_slice_casts.rs) cover these storage boundaries
and a guarded CASE cast.

Arrow 60 checks required List and LargeList elements for logical NULLs when child
storage reports conservative nullability. Unused dictionary NULL values,
inactive Union children and NULL runs outside a sliced child's logical range
therefore retain their original child arrays, buffers and declarations. Logical
NULLs in the child array still fail construction, including under NULL parents
or empty parent offsets. The existing offset, type and validity-length checks
remain in place.

Arrow also uses the actual type ID when gathering NULLs from a single-field dense Union. This
keeps a selected NULL visible when the field ID is nonzero, so the List check
cannot accept it as a required element. The
[constructor tests](tests/array_functions/list_constructor_logical_nulls.rs) cover both list
widths, preserved storage and nested fields, slices, empty arrays and rejected
inputs. Reusing child storage avoids rewriting it; the exact logical NULL
check can still scan values or build a temporary validity bitmap.

The DataFusion optimizer keeps complete window functions out of scalar
common-expression projections. Equivalent windows retain their execution nodes;
their scalar arguments and keys can still share a computed input. The
[window references](tests/fixtures/README.md#equivalent-window-offsets) check
folded offsets and predicates above partitioned windows.

The DataFusion optimizer's consecutive projection merge indexes unique input
field names when both projections have at least 64 columns. Repeated lookups
share that index and retain request-to-field qualifier matching. Duplicate names,
unmatched qualifiers and missing fields use the existing ordered schema lookup
and errors. This local adaptation addresses the `OptimizeProjections::rewrite`
cost attributed in [#1390's planning report](benches/reports/planning-1390.md).
The [projection tests](tests/projection_column_lookup.rs) compare the public rule
with the original lookup and check native values, NULLs and executed types with
and without Spark configuration.

After a projection merge, DataFusion's projection optimizer uses all scan
ordinals directly for wide, ordered renames of unique qualified columns.
Other expressions still use ordered schema lookup. The rewrite still
constructs the scan and projection through the original code. The
[wide attribution](benches/reports/planning-1390-round3-wide-attribution.md)
identified the repeated lookups in this rule.

DataFusion 56 handles projection dependencies and ORDER BY pruning in
`projection_schema`. An expression with no matching input column still
occupies an output position. This keeps later grouped columns in their
original slots (#1916).
The original dependency lookup appears in the
[wide planning report](benches/reports/planning-1390-round2-wide-metadata.md).
The [schema tests](tests/projection_columns/dependencies.rs) check both routes.

Two original overrides, `datafusion-expr-common` and `arrow-select`, were identical
to their pinned registry packages. They use those packages directly; the inventory
retains their accepted file hashes and registry mappings.

The extracted Sail crates share this crate's Cargo workspace, dependency
overrides and lockfile. Their internal module boundaries are retained, so updates
can still be compared with Sail and their unit tests run with the selected forks.

Cargo applies dependency overrides from the consuming workspace root. A future
CLI integration must select these same patches there; adding a path dependency
on this crate alone does not enable them.

## Source and dependency size

From this crate's directory, regenerate the inventory with Python 3 and Cargo:

```sh
mkdir -p target
cargo check --locked --workspace --message-format=json > target/build-messages.jsonl
python3 source_inventory.py --build-messages target/build-messages.jsonl --out target/source-inventory.json
```

The report separates Sail's production, test and build-script lines, records
generated Rust from that build, and counts the complete retained dependency
forks. Line counts include comments and blank lines; nonblank counts are also
reported. The dependency graph count excludes development dependencies unless
its field name says otherwise. These are source measurements, not release
binary size or runtime cost estimates.

## Consolidation fixes

- Rename the local expression-error analyzer to describe its scope beyond Decimal
  NULL propagation, and remove obsolete probe wording from public errors.
- Keep volatile functions out of discarded planning-time evaluations.
- Refresh subquery correlation metadata after expression simplification removes
  predicates. The old release captures did not exercise DataFusion's additional
  debug checks between optimizer rules; those checks remain enabled here.
- Remove unselectable precision-policy branches and a stale CAST comment.

These changes are distinct from the accepted frozen source selection. The replay
preserves values, types, nullability, names, errors and failure stages, with the
intentional analyzer-name substitution. Twenty captures also have explicitly
checked parallel-error alternatives because their frozen execution plans do not
guarantee which partition completes first. The [fixture notes](tests/fixtures/README.md)
describe those alternatives and the inherited Spark difference they retain.

Spark ORDER BY uses temporary Arrow row keys for nested values. Children are
encoded in ascending order with NULLs first; the sort consumer then applies its
direction and container NULL placement. The original projected fields and their
metadata remain available to downstream expressions. Floating key normalization
runs after temporary sort data is compacted and before encoding. Preparation
visits only selected dictionary values and live nested children, including sparse
list views and children hidden by NULL parents. Grouping normalization retains
its existing type and storage rules. Native DataFusion SQL
continues to use its own ordering. The [ordering and frame references](tests/fixtures/README.md#nested-ordering-and-window-frames)
cover the separate query and window consumers.

Spark FLOAT/DOUBLE MIN/MAX use a Sail adapter with typed scalar and
group state. Sliding windows keep candidate values and arrival numbers in
a deque. Expired candidates leave the front. The comparison uses a copy so
the selected input bits remain intact. Equal keys retain the left value during
updates and merges, and ordered windows retain the earliest eligible value in
the current frame. Spark can remove upstream aggregate sorts, so unordered
partition schedules can select different original zero/NaN representatives.
Other types and native DataFusion SQL retain their existing implementations.

The adapter does not advertise native `is_descending` TopK execution: that heap
uses a different floating order. Its statistics hook retains exact nonzero,
non-NaN minima: hidden NaNs compare above those values. It also substitutes
proven empty/all-NULL results and a single non-NULL, nonzero, non-NaN maximum.
Ordinary bounds do not establish NaN absence or an observed zero sign; the
DataFusion column-statistics contract has no NaN count. Other cases retain the
typed scan/aggregate path. These restrictions prevent incorrect shortcut
answers without changing native optimization rules. The accumulator counts
the deque's allocated capacity and its own inline state.
The [extrema references](tests/fixtures/README.md#floating-minmax)
cover returned bits, schemas, filters, DISTINCT and native controls.

### Interval expression names

The SQL analyzer keeps interval start and end fields with month or microsecond
literal values. In a SQL literal, unit presence decides the family even when a
unit-syntax literal is zero or cancels, and SQL literals that mix year-month and
day-time units are rejected as in Spark. Interval strings converted at run time,
by string casts and `window` durations, keep choosing the family by non-zero
values. Qualified and single-unit interval values, including run-time strings in
casts and `window` durations, apply their sign before narrowing to the stored
month or microsecond value, so each qualifier's minimum is accepted as in Spark.

The existing Spark formatter uses those fields for literal and CAST names, and
unqualified interval literals use its full-range form.
Resolved operand types choose Spark's display order for interval
multiplication and timestamp addition or subtraction, and `TIMESTAMP + NULL`
is planned as timestamp arithmetic. Execution keeps the existing Arrow interval
storage. The [interval references](tests/fixtures/interval-qualifiers/README.md)
record the checks and the separately owned differences.

### Interval scaling

A local Sail function follows Spark's `MultiplyYMInterval`, `DivideYMInterval`,
`MultiplyDTInterval` and `DivideDTInterval` in both ANSI modes. It multiplies a
year-month or day-time interval by a BYTE, SHORT, INT, BIGINT, FLOAT, DOUBLE,
DECIMAL or NULL number in either operand order, and divides it by such a number.
Integral numbers use Java `int` or `long` arithmetic, FLOAT numbers widen to
DOUBLE, and DECIMAL numbers scale exactly. Every result rounds HALF_UP to whole
months or microseconds. Overflow, zero divisors and NaN or infinite results fail
with Spark's error condition or, where Spark raises a plain
`java.lang.ArithmeticException`, with its message. A NULL interval skips the
number for its row, and a NULL operand discards errors in the other operand
before constants fold. Unlike CASE branches, both operands fold as constants, so
a failing constant operand fails while optimizing even beside a column operand
or under a false filter.

Spark names a different condition for the minimum interval divided by -1 when
its optimizer interprets the expression than when generated code evaluates it at
run time. The expression-error analyzer marks its own evaluation of constants
and local rows with the `SparkInterpretedEvaluation` configuration extension, so
the function reports the optimizer's condition there and the run-time condition
elsewhere. Its result range is typed as the interval, so enclosing sort keys
keep their ordering properties. Native DataFusion SQL is unchanged. The [interval
references](tests/fixtures/interval-qualifiers/README.md) record the checks.

### Interval negation

A second local function follows Spark's `UnaryMinus` and `negative` for
year-month and day-time intervals. It negates the stored count exactly, keeps the
input's nullability, and raises `INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION`
for the minimum in both ANSI modes, with the same condition while optimizing and
at run time. The expression-error analyzer folds a failing constant negation, so
it fails while optimizing except in unused columns, LIMIT 0 and untaken CASE
branches. Its result range is typed as the interval too. Other durations keep
their existing negation.

Spark folds IS NULL and IS NOT NULL of a required expression before it folds
constants, so a failing constant scaling or negation under either check returns
a value. The expression-error analyzer's NULL-inspection precheck in the
DataFusion simplifier fork now folds IS NOT NULL as well as IS NULL.

### CAST and TRY_CAST admission

Spark resolution checks casts delegated to DataFusion before returning a query,
so NULL propagation and branch pruning cannot discard an unsupported type pair.
Generic conversions and conversions after positional STRUCT field renaming use
this check. Unsupported pairs report `DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION`,
SQLSTATE `42K09`, and the original source and target types without including SQL,
values or Field metadata. Cast-error type strings retain nested NOT NULL and
Arrow storage constraints that can reject a conversion. Ordinary type/display
strings retain their existing contract. Spark kernels keep their existing
coercion and error phases; display names and metadata wrappers stay in place.

Ordinary CAST reuses DataFusion's native conversion predicate, which selects
name-based nested STRUCT validation or Arrow's type rules. TRY_CAST retains
Arrow's separate rules. Type-only identity casts keep their existing bypass;
explicit native target Fields still receive the previous compatibility checks.
No values are evaluated to decide type admission.

VARIANT uses separate conversion paths. Native capability
does not establish all Spark ARRAY/STRUCT or mode-specific cast rules; this
change does not add that broader validation.

### Interval addition and subtraction

`+` and `-` of two DAY TO SECOND or two YEAR TO MONTH intervals use another local
function, `SparkIntervalArithmetic`. It adds or subtracts the stored counts with Arrow's
checked kernels and fails with Spark's `INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION`, which
names `try_add` or `try_subtract`, in both ANSI modes. A constant overflow fails while
optimizing through [constant folding errors](#constant-folding-errors), unless it sits in a
CASE branch or COALESCE argument with a non-constant condition, which defers it to the rows
that reach it while collecting. As in Spark, a NULL
operand skips the other operand for its row and discards a constant overflow in it. Its
result range is typed as the interval, so enclosing sort keys keep their ordering. Arrow's
native operator failed only while collecting rows, with its own overflow error. TRY_ADD,
TRY_SUBTRACT and native DataFusion SQL are unchanged. The
[interval overflow references](tests/fixtures/interval-overflow/README.md) record the checks.

### Interval qualifier casts

A cast from a year-month or day-time interval to a qualifier of the same family
keeps only the target's units, as in Spark. When the target ends in YEAR, DAY,
HOUR or MINUTE, a third local function truncates the stored month or microsecond
count toward zero to whole units of that field; targets ending in MONTH or
SECOND keep the count. Interval leaves of nested ARRAY, STRUCT and MAP casts
still keep their count (#995). String casts to intervals and native DataFusion
SQL are unchanged; numeric casts follow below.

### Numeric interval casts

CAST and TRY_CAST of a TINYINT, SMALLINT, INT, BIGINT or DECIMAL to a year-month or day-time
qualifier use a local function, `SparkNumberToInterval`, as Spark reads the number as a count of
the qualifier's end field: `CAST(-7 AS INTERVAL YEAR)` is -84 months. Like Spark, which multiplies
a DECIMAL with Scala's DECIMAL128 context, the function keeps 34 significant digits of a DECIMAL
product, rounded HALF_EVEN, and then rounds HALF_UP to a whole month or microsecond; it computes
the product in 256 bits, so DECIMAL(38, s) values do not overflow on the way. A MONTH target is
not multiplied, so its DECIMAL rounds HALF_UP once. A result beyond INT months or BIGINT
microseconds fails with Spark's `CAST_OVERFLOW` message in both ANSI modes, while optimizing for
a constant, and TRY_CAST gives NULL. The message names a BIGINT that fits INT as an INT for a
year-month target, as Spark narrows it first. The result is nullable only for a nullable number
or TRY_CAST. FLOAT and DOUBLE sources fail during analysis with Spark's
`DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION` message. Year-month targets used to read every number
as months and rejected BIGINT, DECIMAL, TINYINT and SMALLINT sources. Day-time targets wrapped on
overflow, truncated DECIMAL fractions and accepted FLOAT and DOUBLE. Numbers nested in ARRAY,
STRUCT and MAP casts to intervals still use Arrow's cast, which reads an integer as months or
microseconds and rejects a DECIMAL (#995). NULL sources and native DataFusion SQL are unchanged. The
[numeric interval cast references](tests/fixtures/numeric-interval-casts/README.md) record the
checks.

### Interval qualifier tracking and integral casts

Spark gives each year-month and day-time interval value a qualifier, such as `DAY` or `HOUR TO
SECOND`, and Arrow keeps none: every year-month interval is a month interval and every day-time
interval a microsecond duration. The resolver keeps it beside each resolved expression and each
registered field (`resolver/interval_qualifier.rs`, #1152): from the SQL of a literal, including
`INTERVAL 3 DAYS 4 HOURS`, and of a CAST to a qualifier; from a DATE subtraction, which is a DAY
interval, and from TIMESTAMP and TIMESTAMP_NTZ subtraction, MAKE_DT_INTERVAL and
MAKE_YM_INTERVAL, an interval scaled by a number and AVG, which are `DAY TO SECOND` or `YEAR TO
MONTH`; from a negation, ABS, NULLIF and the aggregate and window functions that return their
argument's values, such as SUM, MIN, MAX, MAX_BY, FIRST, LAST, LAG and LEAD, which keep it; from a
sum or difference and from IF, CASE, COALESCE, NVL, IFNULL, NVL2, GREATEST and LEAST, which widen
it from the earliest start field to the latest end field; and from the columns of projections,
including `*`, aggregates, subqueries, common table expressions, scalar subqueries, VALUES rows
and chains of set operations, which widen it over their inputs. An untyped NULL takes no part.
The qualifier is not stored in any schema. A scanned Arrow interval column has the qualifier
Spark gives it, `DAY TO SECOND` or `YEAR TO MONTH`. The qualifier is unknown for an ARRAY
element, a struct field or a lambda variable, and a cast reads an unknown qualifier as that
type. Widened beside one, a known qualifier still bounds the result's end field from below,
which DATE arithmetic reads. A set operation whose left input reads a common table expression
directly, as `TABLE c`, also through the projection that type coercion adds, and UNION BY NAME
keep the left input's qualifier without widening it (#1236).

CAST and TRY_CAST of an interval to TINYINT, SMALLINT, INT, BIGINT or DECIMAL use a local function,
`SparkIntervalToNumber`, which counts the qualifier's end field as Spark does: whole years or
months, and whole days, hours, minutes or seconds truncated toward zero, so
`CAST(INTERVAL '1 2' DAY TO HOUR AS INT)` is 26 and a DATE difference counts its days. A DECIMAL
keeps a SECOND end field's microseconds and rounds HALF_UP to its scale. A count beyond an
integral target fails with Spark's `CAST_OVERFLOW` message, which prints the interval with its
qualifier, and one beyond a DECIMAL's precision with `NUMERIC_VALUE_OUT_OF_RANGE`, in both ANSI
modes; TRY_CAST gives NULL. A DECIMAL result is nullable, as in Spark, and an integral one only
for a nullable interval or TRY_CAST. FLOAT, DOUBLE and BOOLEAN targets fail during analysis with
`DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION`. DAR counted seconds for every day-time interval and
months for every year-month one, and cast to floating and BOOLEAN types. An ARRAY element or an
exploded value of a DAY interval still counts seconds (#1236). The [interval integral cast
references](tests/fixtures/interval-integral-casts/README.md) record the checks.

### Calendar interval ordering

Spark cannot order or compare calendar intervals and rejects them during analysis. Shared checks in
`function/common.rs` do the same for a calendar interval, also inside an ARRAY or STRUCT. As a sort
key of ORDER BY, SORT BY, a window ORDER BY or WITHIN GROUP, and as an operand of `=`, `<>`, `<`,
`<=`, `>`, `>=`, `<=>`, IS [NOT] DISTINCT FROM, EQUAL_NULL, NULLIF, a simple CASE, BETWEEN, IN, NOT
IN, IN subqueries, JOIN ON, USING and NATURAL JOIN, GREATEST and LEAST, it fails with
`DATATYPE_MISMATCH.INVALID_ORDERING_TYPE`. As in Spark, the type checks come first: where a non-NULL
type of another kind sits in the place of a calendar interval, a binary comparison or NULLIF fails
with `DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES`, IN, GREATEST and LEAST with
`DATATYPE_MISMATCH.DATA_DIFF_TYPES`, and an IN subquery with
`DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH`; NULL elements and empty ARRAYs match. Beside a
calendar interval, ARRAY elements, MAP entries and STRUCT fields are compared by position, and a
multi-column IN subquery is checked as one STRUCT. Each non-nested field must have a common type
under DataFusion's comparison coercion, the coercion that comparisons and IN use, or the same type
mismatch follows (#1163). That coercion accepts some field pairs Spark rejects, such as INT beside
DECIMAL, STRING or DATE in a comparison, and Spark also requires equal STRUCT field names where a
field widens; those pairs get the ordering error (#1176). GREATEST and LEAST also check their
argument count first and now reject a single argument with `WRONG_NUM_ARGS`, as Spark does for any
type. A PIVOT over a calendar interval fails with `INCOMPARABLE_PIVOT_COLUMN`, and a window
PARTITION BY with `EXPRESSION_TYPE_IS_NOT_ORDERABLE` after the window's ORDER BY is checked. DAR
sorted, compared, pivoted and partitioned them. The query sort resolver tries child plans without
the check and applies it once the sort node is built, so the type error is not taken for an
unresolved key. GROUP BY, ROLLUP and DISTINCT, which Spark allows, DAY TO SECOND and YEAR TO MONTH
intervals, and native DataFusion SQL are unchanged. Ordering aggregates and array functions still
accept calendar intervals (#1160). The [calendar interval ordering
references](tests/fixtures/calendar-interval-ordering/README.md) record the checks.

### Ordinary STRING-to-DATE rows

`SparkDate` uses Arrow's existing Date32 parser only for complete ten-byte ASCII
`YYYY-MM-DD` values. On that subset, both parsers use Chrono calendar validation
and the same epoch-day conversion. Other forms and unsuccessful native attempts
retain the existing Sail parser and CAST/TRY_CAST error policy. Formatted dates,
STRING-to-TIMESTAMP, shared analyzer parsing and dependency forks are unchanged.
The [differential inputs](vendor/sail/crates/sail-function/tests/fixtures/date-cast-1385-inputs.json)
compare the row path directly with the original parser; the
[caller tests](tests/date_cast_row_path.rs) cover ANSI modes, scalar/array inputs,
NULLs and ordinary, large, viewed and dictionary string storage. This repair is
recorded in Git without rewriting accepted source hashes.

## Licenses and maintenance

The Sail selection retains its Apache-2.0 LICENSE. The pinned Sail revision has no
root NOTICE file. Each vendored dependency retains the license and notice files
from its published crate archive, including the lexical license alternatives.
Existing copyright notices remain in their source files.

When updating a fork, compare it with its recorded upstream source and preserve
the local fixes and their regression tests. A new upstream version or a successful
compilation does not establish equivalent Spark semantics. Changes to shared
DataFusion or Arrow code require both Spark and native Reader checks before CLI
adoption.

Later semantic fixes are recorded in Git without rewriting the accepted source
hashes. SORT_ARRAY and ARRAY_JOIN reuse native array operations through Spark
adapters that preserve argument nullability. ARRAY_JOIN also propagates an
explicitly NULL replacement, unlike native array_to_string's omitted-value rule.
Untyped NULL arrays are given the list types required by Spark before native use.
The native SQL functions retain their original behavior.

STRING-to-FLOAT/DOUBLE casts retain Spark's nullable result declaration in both
ANSI and legacy modes. This keeps NULL predicates from discarding a required
conversion. Parsing and invalid-input behavior remain with the existing kernel;
constant folding can still narrow a physical field after evaluating the cast.
The [cast references](tests/fixtures/README.md#string-to-floating-cast-nullability)
compare analyzed nullability with Spark and check physical schemas against
returned NULLs.
Native IS DISTINCT FROM and IS NOT DISTINCT FROM schema inference declares
nonnullable results even for nullable operands. Both expression nullability and
field construction use that rule, as does the physical expression, preserving
NULL-safe comparison consumers.

Numeric-to-Decimal CAST, integer DIV and remainder retain their Spark nullable
declarations around the existing Arrow kernels. Numeric CAST modes share the
same overflow rule, including implicit integer-literal conversions. Legacy
Decimal arithmetic retains nullable results even when its declared bounds fit.
The expression-error analyzer recognizes these adapters so NULL propagation
and local-input pruning preserve required conversion and arithmetic errors.
Integer DIV uses Spark's `(left div right)` generated name for operator and
function syntax, including nested expressions. Explicit aliases retain their
chosen names. The [output-name references](tests/fixtures/README.md#integer-div-output-names)
check names, values, types, nullability and arithmetic errors separately from
the generated-alias metadata work in #710.

Spark unary negation derives its result nullability from the coerced operand.
The local wrapper delegates the remaining result field and type to the pinned
DataFusion Spark function; computed metadata stays empty. Required operands
therefore keep required results in direct, STRUCT and NULL-predicate consumers.
The existing kernel and captured ANSI configuration still control evaluation.
The [unary result-field references](tests/fixtures/unary-negate-fields/README.md)
retain overflow error conditions and constant-error stages under #896.

For Spark queries, deterministic correlated scalar projections and aliases over
a guaranteed one-row relation reuse the existing expression substitution even
without a CAST elsewhere in the query. This path does not evaluate rows during
planning or enable additional cast/predicate preparation. The real-inner path
pulls correlated predicates from scans and joins with independent inputs. It
uses a left join and counts scalar rows per outer row. An empty scalar result
returns a typed NULL. Multiple scalar rows raise during execution, including
when the consumer is an untaken CASE branch. Projections, aliases, filters,
grouping, DISTINCT, literal LIMIT and windows compose per outer row. Windows
retain their partition, order and frame, with the outer row identifier added to
each partition. Rows rejected by earlier steps use separate window partitions
so they cannot change the live rows' ranks or frames. Computed row arguments,
keys and filters skip rejected rows. Global aggregates
over correlated windows use these steps too; aggregates that DataFusion can
decorrelate on their join keys keep its native path. The
[correlated scalar references](tests/fixtures/README.md#correlated-scalars-over-inner-rows)
cover these cases and the existing one-row rewrite.

Nested live scalars run after their parent has bound its correlated rows, before
the parent groups the scalar result. Each level keeps its own row identifier and
runtime cardinality check. The parent's match marker prevents nonexistent rows
from evaluating a nested scalar, including null-safe matches. Scalars in row
projections and filters use the same order of evaluation. Scalar-free AND terms
stay at the source so they can prune reads and reject rows before a nested
scalar runs. OR predicates remain intact.

Correlated UNION ALL lowers branch projections, aliases and filters into one
join. Private source columns and a branch tag keep each branch's predicates and
output values separate. Local source filters remain below the union, and all
branches share the outer evaluation and row identifier. Grouping, DISTINCT and
LIMIT above the union use the same per-row steps and runtime scalar guard. The
rewrite leaves the scalar subquery in its original plan if a branch needs an
unsupported correlated operation or would substitute a computed volatile value
into another consumer.

Spark scalar results clear inherited user metadata in public fields. Their
private metadata boundary ends only after the existing guarded one-row
substitution, allowing executed fields to inherit the inner source metadata or
generated-alias marker. The output projection added for hidden ORDER BY columns
preserves its analyzed metadata declaration, including nested fields and the
returned Arrow array declarations. Metadata annotations retain their value
expression's placement, so removing hidden ORDER BY columns does not introduce
parallelism above the global sort. Captured field metadata is overlaid on the
current nested type, retaining valid nonnull refinements while requiring the
same field names, order and storage types. A guarded positional Arrow cast keeps
duplicate STRUCT child values in place. Arrow extension keys remain part
of the result type, including when the physical scalar expression omits them.
MAP, MAP_FROM_ARRAYS and MAP_FROM_ENTRIES record their resolved value
nullability in the existing MAP UDFs. One shared policy derives nested return
types from live arguments, then enforces the recorded value nullability on the
returned Arrow declaration after the existing duplicate-key and NULL handling.
Their inputs retain their own field declarations. Explicit SQL CAST keeps its
separate declared type.
The [metadata-stage references](tests/fixtures/correlated-scalar-metadata-stages/README.md)
retain independent public and executed fields, the original scalar guards and
the explicit Arrow type-contract difference from Spark. These annotations do
not change native DataFusion scalar-subquery construction.
VALUES column declarations use the coerced expressions' nullability. Projected
IN can reuse its nonnullable match result when both operands are nonnullable;
nullable operands retain the existing three-valued comparison.
The [expression references](tests/fixtures/README.md#numeric-decimal-and-arithmetic-nullability)
cover exact schemas, rows, required errors and separately recorded open gaps.

The VALUES resolver validates eligible constant cells before outer pruning can
erase their errors. Calls that are stable, volatile or opt out of constant folding
are excluded throughout each expression. It prepares the original types before
applying the shared rule for known NULL divisors to a discarded clone. Successful
expressions and Fields remain in the plan to preserve their declarations and later
execution behavior. `LiteralEvaluator::evaluate_physical` lets callers keep
preparation errors outside the inline-table context while retaining original
evaluation causes. The [inline references](tests/fixtures/README.md#inline-values-validation)
cover these boundaries.

ARRAY_CONTAINS now delegates to the already pinned DataFusion Spark
function, with local adaptations for constant-array simplification and all-NULL
batch results. The Spark analyzer exposes known NULLs through projection/alias
chains before native column pruning, preserving input preparation at aggregate
arguments/sort keys and keeping empty grouped input empty. Other expressions
stay in place to avoid duplicate evaluation. Native join predicate movement
exposes eligible one-sided filters before that simplification; outer/anti
preservation rules remain with DataFusion. Its references and remaining
differences are described in the [fixture notes](tests/fixtures/README.md#array-membership).

ARRAY_CONTAINS result declarations include the outer array, immediate element
and lookup nullability across the five admitted Arrow list layouts. The Spark
resolver checks its two-argument arity before lowering; native membership
registration, coercion and value evaluation retain their existing paths. The
[declaration references](tests/fixtures/README.md#array_contains-result-declarations)
record complete fields, actual NULLs and required errors separately from values.

Spark FLATTEN converts immediate inner ListView/LargeListView storage to
List/LargeList before the existing native kernel. Arrow's checked cast gathers
the visible ranges, including overlap, while retaining the matching offset
width, NULL buffers and field declarations. Outer storage is retained. The
[inner-view controls](tests/fixtures/README.md#flatten-inner-list-views) compare
complete results with the corresponding canonical storage and preserve native
SQL behavior. The [result adapter](#flatten-declarations) applies Spark's output
field rules to both canonical and normalized inputs.

Foldable group preparation requires the query-local Spark marker at both
preparation call sites. Native SQL in a Spark-configured session retains DataFusion's
constant-group elimination, including its aggregate kernels and required CAST
errors, before and after Spark execution. The
[native constant-group checks](tests/fixtures/README.md#native-constant-group-preservation)
reject Spark grouping keys in native plans and compare complete schemas and
original floating bits against a plain session.
Spark EXISTS output pruning also requires this marker. Native EXISTS queries
retain DataFusion's empty-input results and required aggregate CAST errors.

CASE, IF, COALESCE, IFNULL and NVL share Spark numeric result types with Decimal
VALUES columns. Precision reduction preserves integral digits, so DECIMAL(38,20)
and BIGINT share DECIMAL(38,18). Decimal/floating mixtures become DOUBLE;
integer/FLOAT conditional results do so in ANSI mode. Existing casts perform
the value conversion. Native arithmetic and non-Decimal VALUES typing are
unchanged. The [numeric references](tests/fixtures/README.md#conditional-numeric-results)
cover exact types, values and lazy evaluation.

ARRAY and STRUCT conditional results apply the existing scalar conversion rules
recursively. STRUCT children retain their left-hand names and match with JDK
simple case comparison through ICU 1.5.1. Incompatible names and shapes fail
resolution. Equal-structure UNION inputs may rename children positionally;
widening UNION, INTERSECT and EXCEPT require matching names.
UNION output user metadata comes from its resolved left input. Broader
Arrow-extension and widening metadata behavior remains tracked under #794.

CASE retains branch declarations for refinement after pruning. IF retains the
common nested declaration. COALESCE, IFNULL and NVL normalize their arguments to
one declaration, then remove a declaration-only conversion only when native
COALESCE simplification selects a single arm. Value conversions keep their
required errors and skip hidden children of NULL containers. The
[recursive references](tests/fixtures/README.md#recursive-conditional-results)
cover these declarations, lazy evaluation and native behavior.

STRING-to-BOOLEAN CAST uses Spark's whole-token and ASCII trimming rules.
Invalid input raises a cast error in ANSI mode and returns NULL for TRY_CAST or
legacy CAST. Its literal errors participate in the existing early-error handling;
Arrow's native boolean casts stay unchanged. The
[reference cases](tests/fixtures/README.md#string-to-boolean-casts) include guarded
and empty-result behavior.

STRING comparisons with Spark DATE and microsecond timestamps reuse the existing
date/time parsers. Invalid input follows ANSI mode, and timestamp strings use
the session timezone. The implicit comparison cast preserves early literal and
local-input errors without changing explicit datetime-function pruning. The
[reference cases](tests/fixtures/README.md#string-and-temporal-comparisons)
cover both operand orders and local versus registered inputs.
Constant NULLIF comparisons reuse the existing whole-expression error check
after LIMIT 0 pruning and native empty-relation propagation. Conditional parents
still decide whether their inputs need evaluation.

Spark query planning marks its copied session state for local comparison-error
ordering. The host session and its native SQL queries retain the default rules.
During local input preparation, an opt-in DataFusion simplifier mode preserves
a comparison's left conversion before a NULL right operand, including BOOLEAN
comparisons. It keeps native UDF lowering while disabling operand reordering and
comparison-cast removal for that pass. The ordinary simplifier defaults remain
unchanged.

NULLIF floating comparisons reuse the existing Spark float normalization and
native comparison/validity kernels. Unmatched values retain their original bits.
Comparison casts now operate on temporary values, preserving the first input's
result type, Decimal scale and exact integer/string value. The shared numeric
promotion rule compares Decimal/floating pairs as DOUBLE, and integer/FLOAT
pairs as DOUBLE in ANSI mode. Mixed nanosecond comparisons use exact Decimal128
nanosecond counts, preserving precision without limiting other units to the
i64-nanosecond range. Local values reuse the existing session-timezone converter;
values beyond its range fail explicitly. Equal-unit instants retain native
comparison. The
[result references](tests/fixtures/README.md#nullif-result-types),
[floating references](tests/fixtures/README.md#floating-nullif) and evaluation
controls cover unchanged equality and short-circuit behavior.
By default, opted-in functions skip NULL-left rows even for direct right
columns or literals because comparison conversion can occur inside the kernel.
For #620, the existing DataFusion expression and physical-expression forks add
the explicit, default-false `kernel_accepts_null_first_arg` contract, including
UDF and alias delegation. SparkNullIf opts in only for actual DOUBLE/DOUBLE
operands, whose comparison needs no cast. With a valid full-length left and a
direct right column or literal, the physical evaluator can invoke the unchanged
kernel without selection copies. The same rule covers a right operand formed
by a Float64 column plus a Float64 literal. The physical evaluator checks the
column array and literal type. Other computed operands and unavailable or
incompatible inputs use the original selected route. Empty, scalar-NULL,
all-NULL and no-NULL paths and invocation validation remain intact.
The new inline NULLIF unit tests compare against the frozen
baseline selection evaluator and check routing, exact types/bits/NULLs, errors
and argument effects in both ANSI modes. The existing native kernels and other
NULL-first UDF opt-ins are unchanged.

The #620 macOS BIGINT change exposes a direct INT right column when the
explicit CAST to BIGINT would repeat the comparison's exact widening.
The Sail NULLIF kernel can process NULL-left rows for this type pair.
DataFusion's existing proof for a column or literal still guards the
unfiltered path, so computed arguments retain selection and error order.

IFNULL and NVL use the existing COALESCE planning path for Spark numeric inputs
or when either argument is temporal, retaining their two-argument arity. Other
inputs keep the native NVL path. CASE, IF and fallback functions share mixed DATE/LTZ/NTZ promotion with
microsecond precision and session-timezone interpretation. Local-time conversion
reuses the same expression builder as explicit CAST and SEQUENCE, including
Spark's DST gap/overlap rules. The [reference cases](tests/fixtures/README.md#conditional-temporal-results)
cover temporal coercion, lazy fallbacks, modes and timezones.
Named-zone conversion retains ConvertTz's documented Chrono range limit; full
i64-microsecond timestamp parity remains separate work.

Registered TIMESTAMP columns are read in the session time zone. When a table or table
function annotates a TIMESTAMP with another zone, such as UTC for a Delta column, the scan
gets a projection that annotates it with the session zone. TIMESTAMP fields inside
structs, lists and maps are annotated the same way. The cast changes only the annotation
and reuses the value buffers, so the stored instants do not change. Field extraction,
DATE_FORMAT, casts, truncation and date functions then follow the session zone as for
literals, and TIMESTAMP results carry the session zone, as in Spark's Arrow output. A
configured zone is normalized once at the public resolver boundary. Accepted aliases
such as `Z`, `PST` and `GMT+08:00` become Arrow-compatible operational labels; invalid or
unrepresentable configurations fail before query resolution. CURRENT_TIMEZONE preserves
the original spelling, and fixed UTC/GMT/UT names retain their display labels. Predicates on a relabeled column reach
the scan as predicates on the stored column, so the Delta provider, which prunes only with
bare columns, can use them (#1096). DataFusion's filter pushdown replaces the column with the
cast when it moves a filter below the projection. Its simplifier removes the cast from a
comparison or IN list with literals on the next pass, but not from `IS NULL` or `IS NOT NULL`,
and common subexpression elimination first moves a cast that a filter reads twice, as in
`BETWEEN` or an IN list beside HOUR, into a projection. `unwrap_session_zone_relabel`
(`sail-plan/src/relabel_pushdown.rs`) removes the cast from NULL tests and from comparisons
and IN lists with TIMESTAMP literals, in filters and in the filters pushed to a scan, and
retags the literals with the stored zone. Only the annotation changes, so each predicate keeps
its rows. Functions of the relabeled value, such as HOUR, keep the cast, and only Spark
queries use the rule. `configure_spark_sql` places it right after filter pushdown in
DataFusion's default optimizer, when the host builder has no optimizer of its own; an
optimizer the host set is kept as it is, without the rule.
Native DataFusion SQL keeps each column's own annotation. The
[session-zone column references](tests/fixtures/session-zone-columns/README.md) cover
these functions in UTC and Los Angeles over UTC, named-zone and fixed-offset annotations.

DATE_FORMAT interprets DATE and TIMESTAMP_NTZ values in the session zone using the
shared runtime local-to-LTZ conversion, including Spark's DST gap/overlap rules.
Ordinary NTZ CAST/STRING rendering keeps its existing wall-time behavior. Formatting
uses installed TZDB abbreviations for short `z` and Arrow's named/fixed offsets for
`O`/`X`. Long localized names and short names that differ from TZDB remain a #1236
boundary: region IDs, numeric offsets or historical LMT labels can differ from Java's
localized names. Accepted aliases use their normalized zone for clock fields; fixed
UTC/GMT/UT names bind only validated name/ID tokens, leaving numeric offsets intact. The [DATE_FORMAT references](tests/fixtures/date-format-zones/README.md)
separate exact values/types from those display-name fallbacks. JSON/CSV/XML retain
their existing supplied zone-name behavior.

DATE_TRUNC of a TIMESTAMP to a constant unit works on microseconds across the BIGINT range,
like Spark's `truncTimestamp` (#1087); a DATE, TIMESTAMP_NTZ or STRING argument, or a unit
column, keeps DataFusion's nanosecond truncation (#1236). SECOND and finer units truncate the
instant. MINUTE, HOUR and DAY truncate the local date-time in the session zone, like Java's
`ZonedDateTime.truncatedTo`: a repeated local start keeps the instant's offset, and a skipped
one moves forward by the skipped interval, so its result can follow a later instant's and no
order is claimed. DataFusion truncated the UTC minute, which is seconds off where the offset
has seconds, such as Los Angeles local mean time (-07:52:58) before 1883. WEEK, MONTH, QUARTER
and YEAR truncate the local date as TRUNC does and take the start of that day in the zone, like
`LocalDate.atStartOfDay`. DataFusion worked in nanoseconds, so it failed outside 1677 to 2262,
as did MONTHS_BETWEEN, whose start of the local day is now Spark's `atStartOfDay`, and
WEEKOFYEAR, which now reads the ISO week with `date_part` where `to_char` formatted
nanoseconds. The shared Java alias mapping reads `EST`, `MST` and `HST` as fixed offsets.
Full-BIGINT TimestampZone arithmetic remains separate from the ordinary converter, and
instants beyond Chrono's years take offsets from a nearer 400-year cycle,
without DST after 2099 (#1052). The [local truncation
references](tests/fixtures/local-truncation/README.md) and the [TIMESTAMP calendar range
references](tests/fixtures/timestamp-calendar-range/README.md) record the checks.

TIMESTAMP plus or minus a DAY TO SECOND, YEAR TO MONTH or calendar interval, TIMESTAMPADD,
DATEADD and three-argument DATE_ADD, and TIMESTAMP subtraction work on local date-times in
the TIMESTAMP's zone, like Java's `ZonedDateTime` in Spark's `TimestampAddInterval`,
`TimestampAddYMInterval`, `timestampAdd` and `SubtractTimestamps`. Months and whole days
move the local date-time: a repeated local time keeps the offset it had, and a skipped one
moves forward by the skipped interval. The rest of a DAY TO SECOND interval, and
TIMESTAMPADD units up to HOUR, move the instant. Arrow added elapsed time, and failed where
months reached a skipped or repeated local time. Negating the smallest interval for a
subtraction fails with Spark's errors. Subtraction gives the difference of the two local
date-times. A DATE operand is read in the session zone first, where DataFusion returned a
nanosecond duration; against a TIMESTAMP_NTZ, the TIMESTAMP's local date-time is used, as
Spark converts it to TIMESTAMP_NTZ. TIMESTAMPADD adds a BIGINT quantity exactly, converts a
STRING, DOUBLE or DECIMAL quantity with Spark's casts and rejects other types, keeps a
TIMESTAMP_NTZ in UTC, reads a DATE or STRING in the session zone, and fails with
`DATETIME_OVERFLOW` where Spark does. Other results beyond BIGINT fail with Java's
`long overflow`. STRING plus a DAY TO SECOND interval and SEQUENCE end points use the same
arithmetic. Local date-times beyond Chrono's years take offsets from a nearer 400-year cycle
(without DST after 2099, #1052). TIMESTAMP_NTZ intervals and native DataFusion SQL are
unchanged. The
[local day arithmetic references](tests/fixtures/local-day-arithmetic/README.md) record the
checks.

A DATE plus or minus a day-time interval, with `+`, `-`, TRY_ADD or TRY_SUBTRACT, follows the
interval's end field like Spark (#952). Spark adds an interval ending at DAY with `date_add` of
its day count and returns a DATE; it casts the DATE to TIMESTAMP at its midnight in the session
zone for an interval with time units and returns a TIMESTAMP from the arithmetic above. The end
field is the interval's tracked qualifier (see interval qualifier tracking above, #1152). A DATE
beside an interval with time units is then read as a TIMESTAMP before the arithmetic is
chosen. A DATE plus an untyped NULL, with `+` or
TRY_ADD, which Spark reads as a DAY TO SECOND interval, gives a NULL TIMESTAMP, where planning
failed. Every other interval moves the DATE by its whole days in INT arithmetic, where an Arrow
cast to a nanosecond calendar interval dropped the time part and failed beyond about 292 years,
and TRY_ADD and TRY_SUBTRACT failed while planning. An Arrow interval column is `DAY TO SECOND`,
so a DATE plus one gives a TIMESTAMP. An interval whose qualifier is unknown, such as an array
element or struct field, a lambda variable, or MEDIAN of one, keeps DATE arithmetic (#1236),
unless it is widened beside a known interval with time units, which gives a TIMESTAMP. The
[DATE and interval arithmetic references](tests/fixtures/date-interval-arithmetic/README.md)
record the checks.

TIMESTAMPADD's `DATETIME_OVERFLOW` message names the full BIGINT quantity, the unit and the
timestamp like Spark's. It now keeps the unit as written, where it was upper case, and reads a
TIMESTAMP_NTZ's microseconds as an instant in the session zone, where it printed the
wall-clock time. As in Spark, a NULL quantity returns NULL without evaluating the timestamp,
so a malformed STRING timestamp beside it no longer fails, and a NULL literal argument gives
NULL before constants fold. The
[TIMESTAMPADD quantity references](tests/fixtures/timestampadd-quantity/README.md) check
full-width quantities in every unit, as columns and constants (#981).

TRY_ADD and TRY_SUBTRACT of a TIMESTAMP or TIMESTAMP_NTZ and a DAY TO SECOND, YEAR TO MONTH
or calendar interval, in either order for TRY_ADD, use the same local arithmetic and give a
nullable result that is NULL where `+` or `-` fails, as Spark's `TryEval` does. A
TIMESTAMP_NTZ moves in UTC, and TRY_SUBTRACT negates even a calendar interval exactly, as
Spark evaluates it under ANSI inside TRY. An untyped NULL beside a TIMESTAMP is a NULL
interval for TRY_ADD and a NULL TIMESTAMP for TRY_SUBTRACT. TRY_SUBTRACT of a TIMESTAMP and
a TIMESTAMP, TIMESTAMP_NTZ or DATE, or of two TIMESTAMP_NTZ values, subtracts like `-` and
gives NULL on overflow, and so do two DATE values, as below. `SparkTryAdd` and
`SparkTrySubtract` used elapsed time, returned TIMESTAMP_NTZ, and
rejected YEAR TO MONTH and calendar intervals, interval-first arguments, untyped NULLs and
TIMESTAMP differences; they still serve other operands. Spark folds the negation of a
constant interval beside a column while optimizing, outside TRY; DAR negates it per row
inside TRY (#1133). The
[TRY timestamp references](tests/fixtures/try-timestamp-intervals/README.md) record the
checks.

`SparkTryAdd` and `SparkTrySubtract` also take two DAY TO SECOND intervals of any
qualifiers, which Spark adds and subtracts exactly with a nullable result that is NULL on
overflow; they failed during planning. Two untyped NULLs give a NULL DOUBLE, as in Spark. The
[TRY interval references](tests/fixtures/try-day-time-intervals/README.md) record the checks.

A DATE and a TIMESTAMP_NTZ, in either order, subtract with `-` and TRY_SUBTRACT like Spark:
the DATE is read at its midnight and the result is the DAY TO SECOND interval between the
wall-clock times. The DATE kernel gives the midnight as a TIMESTAMP in UTC and declares it
nullable, as Spark declares its cast, so a folded DATE literal beside a NOT NULL value is
not. DataFusion returned a nanosecond duration, and TRY_SUBTRACT failed. A midnight beyond
BIGINT microseconds fails with `long overflow`, which TRY_SUBTRACT turns into NULL. Spark
also folds the cast of a constant DATE while optimizing, outside TRY, beside a non-constant
operand outside a conditional branch, and fails there; DAR returns NULL (#1133). The
[DATE and TIMESTAMP_NTZ subtraction references](tests/fixtures/date-ntz-subtraction/README.md)
record the checks.

Casts between TIMESTAMP_NTZ and DATE use a local function, `SparkDateTimestampNtzCast`, with
Arrow's values and Spark's nullability. Spark declares such a cast nullable whatever its input,
so these results are nullable over a column, and over a literal until constant folding:
- CAST and TRY_CAST of a TIMESTAMP_NTZ to DATE, CAST of a DATE to TIMESTAMP_NTZ, DATE(), and
  TO_TIMESTAMP_NTZ of a DATE, also TO_TIMESTAMP and TRY_TO_TIMESTAMP with the session timestamp
  type TIMESTAMP_NTZ;
- the implicit casts of the TO_DATE, DATE_ADD, DATE_SUB, ADD_MONTHS, DATEDIFF, DAY, DAYOFMONTH,
  DAYOFYEAR, MONTH, QUARTER, WEEKDAY and DAYOFWEEK arguments and of the date fields of EXTRACT,
  DATE_PART and DATEPART;
- a DATE compared with a TIMESTAMP_NTZ, and a DATE beside a TIMESTAMP_NTZ in CASE, IF, NVL2,
  COALESCE, UNION, ARRAY and IN lists.

They were NOT NULL for a NOT NULL input (#1003). TRY_CAST of a DATE to TIMESTAMP_NTZ cannot
fail and keeps its input's nullability. Direct microsecond TIMESTAMP and TIMESTAMP_NTZ
columns cast to DATE, including TO_DATE, compare with DATE literals through timestamp
bounds (#1197). Equality, ordering and BETWEEN retain the Delta provider's native file
pruning; `<>` retains its existing OR-range pruning limit. Each LTZ day starts in its
session zone, including 23-hour and 25-hour DST days. The frontend rewrites these casts
during resolution, so their analyzed nullability can differ from Spark. A DATE column
compared with an NTZ literal can still stay nullable after optimization (#1236).
A constant over an input proven empty stays nullable after optimization (#1190).
EXTRACT of DAYOFWEEK, DOW_ISO and YEAROFWEEK works since #1116.
The [cast references](tests/fixtures/date-ntz-casts/README.md) record the checks.
The [pruning references](tests/fixtures/date-cast-pruning/README.md) check values, executed
types and actual file counts against equivalent native timestamp predicates.

DATE and TIMESTAMP_NTZ values, with only NULLs beside them, in ARRAY, VALUES or an IN list,
combine as microsecond TIMESTAMP_NTZ values, each DATE at its midnight, like Spark (#1191).
DataFusion's coercion picked nanosecond timestamps, which changed the type and failed outside
1677 to 2262. ARRAY and IN lists take Spark's nullable DATE cast; VALUES evaluates its cells,
so a column is nullable only for a NULL cell, as in Spark.

DATE beside an LTZ TIMESTAMP in these same forms, including one-item IN, selects microsecond
LTZ values in the session zone (#1255). Each DATE uses the existing start-of-day conversion,
including winter, summer and DST dates. The [LTZ combination references](tests/fixtures/date-timestamp-combination/README.md)
check rows, ARRAY elements, executed types, native SQL and nanosecond ticks. Nanosecond LTZ
provider inputs retain their existing coercion to preserve their ticks.

NVL2 is Spark's `IF(expr1 IS NOT NULL, expr2, expr3)`, with IF's result coercion for every type,
where DataFusion's `nvl2`
coerced differently; a result whose type is not known yet, such as GROUPING_ID(), keeps
DataFusion's NVL2. Nested values, such as arrays of arrays or of structs, and array functions
and comparisons over an ARRAY<DATE> beside an ARRAY<TIMESTAMP_NTZ>, still combine through
nanoseconds (#1236). The
[DATE and TIMESTAMP_NTZ combination references](tests/fixtures/date-timestamp-ntz-combination/README.md)
record the checks.

TRUNC uses a local function, `SparkTruncDate`, like Spark's `TruncDate`. It truncates to Spark's
units only, YEAR, YYYY, YY, QUARTER, MON, MONTH, MM and WEEK in any letter case, and gives NULL
for any other unit, NULL included; DataFusion's `date_trunc` also accepted DAY, HOUR and other
units. Like Spark, it gives NULL for a constant unit it does not support without reading the
date, also for a unit the optimizer makes constant, though it still computes the date's
aggregates; otherwise it evaluates the date and the unit for every row, so under ANSI a
malformed STRING date fails beside a unit column whatever its row's unit; each row's unit is
read once. It truncates the DATE's days over the whole DATE range, with Spark's INT arithmetic
near the earliest DATE, where `date_trunc` failed outside the nanosecond range. A STRING
argument is read with Spark's STRING-to-DATE rules through `SparkDate`, and an argument other
than a DATE, TIMESTAMP, TIMESTAMP_NTZ or STRING fails. A unit of another type than STRING is
cast to STRING, as Spark casts it, where BINARY that is not UTF-8 spells no unit; an ARRAY, MAP
or STRUCT unit fails. The result is nullable, as Spark declares it, until constant folding
replaces it over literals; over an input proven empty it stays nullable (#1190). A
scalar-subquery date beside a constant unsupported unit, a constant malformed date beside a unit
the optimizer makes constant, and the stage of a constant QUARTER overflow still differ (#1226).
The [TRUNC unit references](tests/fixtures/trunc-units/README.md) record the checks (#1192).

MONTHS_BETWEEN builds its result so that its nullability follows from its parts at every stage,
as Spark's does: NOT NULL for NOT NULL DATE, TIMESTAMP and TIMESTAMP_NTZ arguments and
`roundOff`. Its CASE expressions ended in `WHEN true` without ELSE, which made the result
nullable until the optimizer removed it (#1199). Spark's cast of a STRING argument to TIMESTAMP
is nullable, as the shared timestamp parser declares until constant folding replaces a literal's. A
local function, `SparkMonthsBetweenRoundOff`, applies `roundOff` to the month count as Spark's
last step: it reads the count, and with it the arguments, before `roundOff` in each batch, and
each row's `roundOff` once, gives NULL for a NULL `roundOff`, where DAR gave the unrounded
value, and is nullable when either input is. `roundOff` must be a BOOLEAN or NULL, or in ANSI
mode a STRING, which Spark's STRING-to-BOOLEAN cast reads and `SparkKnownNullable` declares
nullable, as Spark's implicit cast is; other types fail while analyzing, as in Spark, where DAR
cast them. STRING arguments now use the shared Spark timestamp parser with the session LTZ type.
DAR still counts wall-clock seconds for a TIMESTAMP_NTZ argument (#1228), so on a DST
change day the fraction can differ by an hour. It also
reads `roundOff` beside a NULL argument and reports the first failure of a batch, not of a row
(#1229). The [MONTHS_BETWEEN references](tests/fixtures/months-between-nullability/README.md)
record the checks.

Two DATE values subtract with `-` and TRY_SUBTRACT as Spark's `SubtractDates` does outside its
legacy interval mode, with a local function, `SparkSubtractDates`: the result is the DAY
interval between the dates, in microseconds, nullable only for a nullable operand. The day
numbers are subtracted as INT values, which fails with `integer overflow`, and the days give
BIGINT microseconds, which fails with `long overflow`, while optimizing a constant and while
collecting rows otherwise; TRY_SUBTRACT gives NULL there, with a nullable result. An untyped
NULL beside a DATE, on either side, is a NULL DATE. DataFusion returned a number of days, so
interval scaling, comparison and other consumers saw a number, and TRY_SUBTRACT failed while
planning. A CAST of the difference to an integer counts its days, as in Spark (#1152), but a CAST
to STRING gives DAY TO SECOND text (#953), where Spark uses the DAY unit; a DATE plus a
difference moves by its days (#952). As for other
day-time intervals, a comparison with a YEAR TO MONTH interval is
accepted where Spark rejects it (#1182), CONCAT writes Arrow's duration text, ISO 8601 for a
column and `1 days 0 hours 0 mins 0.000000 secs` for a constant (#953), and TRY_SUM rejects it
while planning (#1183). An Arrow Date64 operand subtracts like a DATE. The
[DATE subtraction references](tests/fixtures/date-subtraction/README.md) record the checks.

MAKE_INTERVAL uses a local function, `SparkMakeInterval`, in place of `datafusion-spark`'s,
following Spark's `MakeInterval`. Missing trailing arguments are 0, and more than seven fail
with `WRONG_NUM_ARGS`. The planner casts each part to INT and the seconds to DECIMAL(18, 6)
with the casts CAST uses for the session's ANSI mode, so a BIGINT, DECIMAL, DOUBLE or STRING
argument wraps, rounds, fails or gives NULL as Spark's cast does, and BOOLEAN and DATE
arguments are rejected. As in Spark, the arguments are evaluated in order up to the first NULL,
so a NULL skips the later arguments' casts for its row, and a NULL literal gives NULL before
any constant folds. The function adds years, months, weeks, days, hours, minutes and seconds
with Java's exact arithmetic. An overflow fails with `ARITHMETIC_OVERFLOW` under ANSI, while
optimizing for a constant through [constant folding errors](#constant-folding-errors), and
gives NULL otherwise. Under ANSI the result is nullable only for a nullable argument, so a
TIMESTAMP minus MAKE_INTERVAL of NOT NULL values is NOT NULL, as in Spark. Inside TRY_ADD,
TRY_SUBTRACT, TRY_MULTIPLY and TRY_DIVIDE with a non-numeric operand, MAKE_INTERVAL and its
argument casts give NULL where they fail, as Spark's `TryEval` does; over two numbers Spark
uses its TRY mode, so a failing MAKE_INTERVAL inside them still fails. Spark also fails while
optimizing a constant MAKE_INTERVAL beside a non-constant operand, outside TRY, where DAR
returns NULL (#1133). `datafusion-spark`'s function returned NULL on overflow in both modes,
was always nullable, and cast its arguments with Arrow. Spark's BIGINT microseconds reach
further than Arrow's nanoseconds, so a larger result fails, while optimizing a constant under
ANSI outside TRY and while collecting rows otherwise (#1145). Seconds beyond DECIMAL(18, 6) and
malformed STRING seconds fail without Spark's `NUMERIC_VALUE_OUT_OF_RANGE` and
`CAST_INVALID_INPUT` conditions (#1124). With several failing rows, the first row's error
is reported, whichever argument cast or the arithmetic fails there, as Spark evaluates row by
row (#1148): MAKE_INTERVAL and MAKE_YM_INTERVAL ask DataFusion's row-ordered evaluation for
it, and the BIGINT, FLOAT, DOUBLE, DECIMAL and STRING-to-DECIMAL argument casts report their
first failing row, as the STRING-to-INT cast already did. The STRING-to-DECIMAL cast parses in
row order and stops at the first failing row, which also places the failure of its TRY form on
an exponent beyond Java's BigInteger. The other casts use Arrow's vectorized casts, and a
shared helper, `strict_cast_rows_until_error`, finds that row without running the cast again
over the batch: the cast's TRY form, which must not fail, gives NULL where the strict cast
fails, and only those values are cast strictly, one at a time in row order, up to the first
that fails. NaN and infinite FLOAT or DOUBLE values, which the DECIMAL cast maps to NULL in
every mode, are masked first so that they need no strict cast. MAKE_INTERVAL and
MAKE_YM_INTERVAL used to report the first failing argument across the batch. Since they
request row order, a computed projection under them stays a separate projection that produces
the row prefix, as under SLICE, with the same values; and SLICE, the other requester, now gets
Spark's first failing row from these casts too. An argument computed by checked arithmetic, or
an earlier expression of the projection, can still fail on a later row first at batch sizes
above 1 (#1180). The [MAKE_INTERVAL references](tests/fixtures/make-interval/README.md) record
the checks.

TRY_MAKE_INTERVAL, which was not registered, plans the same function with one to seven
arguments and Spark's `failOnError = false`: an overflow gives NULL and the result is nullable
in both ANSI modes. As in Spark, its argument casts still follow the session's ANSI mode, so a
malformed or overflowing argument fails under ANSI, except inside TRY arithmetic over a
non-numeric operand, which re-plans it like MAKE_INTERVAL; there Spark still fails while
optimizing a constant argument cast beside a non-constant operand, outside TRY, where DAR
returns NULL (#1133). Results beyond Arrow's nanoseconds fail while collecting rows (#1145),
seconds beyond DECIMAL(18, 6) and malformed STRING seconds fail without Spark's conditions
(#1124), and unaliased names keep the arguments as written where Spark adds the filled-in
defaults (#749). The [TRY_MAKE_INTERVAL references](tests/fixtures/try-make-interval/README.md)
record the checks.

MAKE_YM_INTERVAL follows Spark's `MakeYMInterval`. Its result is nullable only for a nullable
argument, where it was always nullable. So comparisons and negation over MAKE_YM_INTERVAL of NOT
NULL INT or BIGINT values are NOT NULL; CAST to STRING (#982) and GREATEST (#1090) are still
nullable. A STRING argument, also a dictionary-encoded one such as a Delta STRING partition column,
uses Spark's STRING-to-INT cast for the session's ANSI mode. It trims spaces, fails with
`CAST_INVALID_INPUT` under ANSI or gives NULL, and is nullable in both modes, as Spark's cast is. It
used Arrow's cast, which failed on spaces, malformed values and values beyond INT in both modes
without Spark's condition. DECIMAL, FLOAT and DOUBLE arguments use the casts MAKE_INTERVAL uses, and
are nullable during analysis as Spark's casts are. They truncate toward zero. Under ANSI a value
beyond INT, NaN or an infinity fails with `CAST_OVERFLOW`; otherwise a DECIMAL wraps, a FLOAT or
DOUBLE saturates and NaN gives 0. These arguments used to be rejected while planning. Other argument
types, such as BOOLEAN, DATE, TIMESTAMP, BINARY, ARRAY and intervals, fail while planning with
Spark's `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`; the message used to lack the condition. As in
Spark, a NULL literal argument or a cast of one gives NULL before either argument is evaluated, and
so does a constant NULL beside a column once it folds, while a NULL from NULLIF or IF beside a
failing constant does not. A NULL year skips the months' cast for its row. An overflow fails with
Spark's whole `INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION` message in both modes, while
optimizing for a constant through [constant folding errors](#constant-folding-errors). It used to
fail while collecting rows, and its message stopped after the first sentence. Retained:
- Under ANSI, a constant call with a malformed STRING beside a NULL that a constant expression
  computes, such as `NULL + 1` or an explicit cast of a NULL STRING to INT, fails while
  optimizing, where Spark gives NULL (#1157).
- Under ANSI, Spark's DECIMAL-to-INT cast moves a value just short of the next integer away from
  zero to that integer, as through a DOUBLE, where DAR truncates exactly:
  `make_ym_interval(0.99999999999999999)` is 12 months in Spark and 0 in DAR (#1168).
- TRY_ADD, TRY_SUBTRACT, TRY_MULTIPLY and TRY_DIVIDE over an overflowing MAKE_YM_INTERVAL, or
  under ANSI over a failing argument cast, fail where Spark gives NULL (#1151).
- Unaliased names keep the arguments as written where Spark adds the defaulted months (#749).

The [MAKE_YM_INTERVAL references](tests/fixtures/make-ym-interval/README.md) record the checks.

WEEKDAY numbers Monday 0 through Sunday 6, where it returned -1 for Sunday. WEEKDAY and
DAYOFWEEK cast a TIMESTAMP_NTZ or NULL argument to DATE like Spark, and convert a STRING with
Spark's STRING-to-DATE rules. Spaces, short months and days and years outside Arrow's
nanosecond range now parse. An invalid string fails with `CAST_INVALID_INPUT` under ANSI or
gives NULL. A NULL literal gives
NULL, where it failed. DAYNAME nullability and rejected argument types still differ (#1236).
The [WEEKDAY references](tests/fixtures/weekday/README.md) record the checks.

EXTRACT, DATE_PART and DATEPART read Spark's day-of-week and week-year fields (#1116).
DAYOFWEEK and DOW number Sunday 1 through Saturday 7, where DOW gave DataFusion's Sunday 0, and
DAYOFWEEK_ISO, DOW_ISO and YEAROFWEEK, which failed as unsupported date parts, give
DataFusion's ISO day of week, Monday 1 through Sunday 7, and its ISO week-numbering year. A
date field reads a STRING, TIMESTAMP_NTZ or NULL source as the implicit DATE argument of
WEEKDAY does: a STRING with Spark's STRING-to-DATE rules, where DataFusion read it as a
nanosecond TIMESTAMP and failed beyond those years, and NULL as a NULL DATE, where it failed.
Time fields of a STRING use the shared Spark timestamp parser with the session LTZ type. The fields DAR maps match their names
exactly, ignoring case, as in Spark; other names go to DataFusion, which also accepts some
Spark rejects, such as `isodow` or a quoted name (#1236). The [day-of-week field
references](tests/fixtures/day-of-week-fields/README.md) record the checks.

TIMESTAMP_SECONDS, TIMESTAMP_MILLIS and TIMESTAMP_MICROS annotate their result with the
session time zone like any Spark TIMESTAMP, so HOUR, DATE_FORMAT and casts over it read the
local date-time where they read UTC before; the instants are unchanged. Accepted aliases
use the same normalized label as registered TIMESTAMP columns. Numeric epoch conversion preserves fractional DOUBLE and
DECIMAL seconds before creating the TIMESTAMP. Integral seconds and milliseconds fail on
BIGINT microsecond overflow; DECIMAL seconds must produce an exact BIGINT microsecond
count. FLOAT first widens to DOUBLE. Nonfinite floating arguments give NULL, and finite
out-of-range products saturate as Spark's float-to-long conversion does. The existing
TIMESTAMP_MICROS STRING and DATE admission still reads in UTC, although Spark rejects those
arguments (#1236). The [epoch function references](tests/fixtures/timestamp-from-epoch/README.md)
and [fractional conversion references](tests/fixtures/epoch-fractional-seconds/README.md)
record the checks.

CAST and TRY_CAST from TIMESTAMP to TIMESTAMP_NTZ, one-argument TO_TIMESTAMP_NTZ and the
TIMESTAMP argument of CONVERT_TIMEZONE take each instant's local date-time in the session
time zone, whatever zone its type names. Arrow's cast kept the UTC date-time. The offsets
come from `local_time.rs`, which TIMESTAMPDIFF also reads. Beyond Chrono's range it takes
the offset from a nearer 400-year cycle, so every BIGINT instant converts. Summer instants
after 2099 still get standard time (#1052). A local date-time beyond BIGINT fails with
Java's `long overflow`. A constant fails during optimization through
[constant folding errors](#constant-folding-errors), except inside CONVERT_TIMEZONE, whose
lazy arguments defer it (#1106). Under TRY_CAST it is NULL. Spark declares the result
nullable only for a nullable input, so a NOT NULL input fails the query instead, where
Spark returns -1 (#1106). TO_TIMESTAMP, TRY_TO_TIMESTAMP and TO_TIMESTAMP_LTZ of a
TIMESTAMP now keep the instant. They used to convert it to local time and back, which
failed on the reference instants. The common resolver normalizes accepted aliases first,
including Java's fixed EST/MST/HST offsets. The [session alias references](tests/fixtures/session-zone-aliases/README.md)
cover source annotations, nested fields, configured spelling and the formatted date paths.

Related limitations remain:
- casts of arrays, structs and maps convert their TIMESTAMP values with Arrow's cast
  (#1103);
- TIMESTAMP_NTZ values beyond Chrono's years are read wrongly (#1104);
- Spark's optimizer compares a converted value with a TIMESTAMP_NTZ literal by the
  literal's instant in named zones. That policy remains deferred under #1105/#1236.
  UTC and supported
  fixed-offset comparisons now invert the literal with checked arithmetic and expose the
  stored TIMESTAMP column for the provider's existing equality and ordering pruning
  (#1197's transferred pruning note). Named-zone gap and overlap behavior stays unchanged.

Formatted TO_TIMESTAMP, TRY_TO_TIMESTAMP and the explicit LTZ/NTZ forms accept TIMESTAMP
arguments without parsing them. The LTZ forms keep the instant; formatted TO_TIMESTAMP_NTZ
keeps the stored UTC date-time, unlike its one-argument local-wall conversion. Even a NULL
format is ignored, while its aggregate/window/column bindings use the existing omitted-input
carrier so row multiplicity is preserved. TIMESTAMP() returns LTZ TIMESTAMP and uses the
existing local-date/time conversion for DATE and TIMESTAMP_NTZ inputs. The
[temporal argument references](tests/fixtures/timestamp-temporal-arguments/README.md) record
these checks.

Native DataFusion SQL keeps Arrow's cast. The
[TIMESTAMP_NTZ conversion references](tests/fixtures/timestamp-ntz-conversion/README.md)
record the checks.

TO_UTC_TIMESTAMP and FROM_UTC_TIMESTAMP convert TIMESTAMP_NTZ and DATE arguments to
the session zone with that same builder, so a local time or midnight skipped by a DST
change moves forward and a repeated one takes its earlier instant, where Arrow's cast
failed. The [UTC conversion references](tests/fixtures/README.md#utc-timestamp-conversions)
cover the 2024 Los Angeles transitions and their neighbors and the Havana midnight
changes. A DATE instead starts at the first instant of its day, as Java's
`LocalDate.atStartOfDay` gives it: a midnight skipped by a gap that began before it moves
only to the end of the gap, such as 00:30 for Toronto's 1919-03-31, and days beyond Chrono's
years take offsets from a nearer 400-year cycle (without DST after 2099, #1052), failing with
`long overflow` past BIGINT (NULL under TRY_CAST). Legacy IDs such as `PST` name their
regions, as in CONVERT_TIMEZONE. These functions share a resolved region/fixed-offset
representation with DATE day-start conversion. Fixed zone arguments reuse the existing
Spark datetime offset component parser with complete input consumption, including
seconds and UTC/GMT prefixes; no second numeric-offset grammar is introduced. The
[offset argument references](tests/fixtures/utc-offset-zones/README.md) cover values,
executed types and invalid-zone causes while preserving named-zone GapInfo and lazy
NULL evaluation. Explicit CAST and TRY_CAST from DATE to TIMESTAMP, and every caller
of the shared builder, use this rule in fixed-offset and named zones; GREATEST and LEAST now
widen mixed DATE, TIMESTAMP and TIMESTAMP_NTZ arguments through it too, where DataFusion's
coercion to a zone-less nanosecond TIMESTAMP failed for year 1. Their nullability still
differs (#1090), and IN lists, VALUES, arrays and DATE arguments of timestamp functions
still read DATE values another way (#1122). The
[DATE to TIMESTAMP references](tests/fixtures/date-to-timestamp/README.md) record the
checks. For TIMESTAMP_NTZ, named-zone and UTC sessions run ConvertTz on each row, as an
explicit TIMESTAMP_NTZ cast already does, and fixed-offset sessions keep Arrow's cast. In a local debug-build
timing of 1,000,000 TIMESTAMP_NTZ rows, execution took 159 ms instead of 147 ms in a
Los Angeles session and 136 ms instead of 121 ms in a UTC session, with planning
unchanged at about 1 ms.

DATE casts and literals share the existing date parser. It trims surrounding
ASCII controls and spaces, and only a complete date may discard a suffix after
space or uppercase `T`. Partial dates and calendar validation retain their own
checks. The [boundary references](tests/fixtures/README.md#date-string-boundaries)
cover strict/tolerant casts and distinguish this repair from timestamp parsing.

Ordinary STRING arguments of DATEDIFF, YEAR, MONTH, DAY, DAYOFYEAR, QUARTER,
LAST_DAY, ADD_MONTHS and NEXT_DAY use that DATE parser. DATE IN lists and
subqueries parse STRING as DATE under ANSI and compare strings in legacy mode.
ANSI parsing reuses the STRING temporal comparison caster; projected subquery
NULLs retain the separate SQL three-valued contract recorded under #1305. HOUR, MINUTE, DATE_TRUNC, MONTHS_BETWEEN and EXTRACT time
fields use the Spark timestamp parser with the session LTZ type, independently
of the default timestamp type (#942). Timestamp parsing trims surrounding ASCII
controls and spaces and consumes all fractional digits while retaining
microsecond precision (#943). The standalone TIME parser keeps its precision
limit. The [STRING argument references](tests/fixtures/temporal-string-arguments/README.md)
record final values and executed types for these shared routes.

Two-argument DATE_ADD/DATEADD and DATE_SUB operate on signed 32-bit day values,
including wrapping overflow in both ANSI modes. They retain their DATE result
and Spark nullability without converting integer days into calendar intervals.
Their lazy argument evaluation skips ANSI day-string conversion on NULL start
rows, and legacy mode coerces constant day strings during planning while
rejecting outer STRING references and higher-order STRING expressions,
including closed lambdas with constant inputs. DATE_ADD/DATEADD convert an
unquoted date unit only for their three-argument timestamp form. Missing
attributes in empty local and outer scopes retain the unresolved-column
condition without suggestions; scopes with possible suggestions keep their
existing diagnostic.
The [day arithmetic references](tests/fixtures/README.md#integer-day-date-arithmetic)
cover the full Date32 boundary, string coercion and invalid inputs. Month/year
intervals, three-argument timestamp forms and the Sail-only ADD_DAYS keep their
existing paths.

CAST and TRY_CAST of a dictionary-encoded STRING, such as a Delta STRING partition column, to
DATE, TIMESTAMP or TIMESTAMP_NTZ cast its STRING values, so they read it with Spark's rules and
declare Spark's nullability, as for a plain STRING; Arrow's cast of the dictionary failed on a
malformed value outside ANSI mode and kept the column's nullability. Two-argument DATE_ADD and
DATE_SUB read a dictionary-encoded STRING date the same way, where they rejected it, and so do
comparisons and NULLIF with a DATE or TIMESTAMP, DAYOFWEEK, WEEKDAY and WEEKOFYEAR, and
COALESCE, IF and CASE beside a DATE or TIMESTAMP, where Arrow's rules applied. WEEKOFYEAR reads
any STRING with Spark's STRING-to-DATE rules, as DAYOFWEEK does; it used DataFusion's
conversion, which failed for a string view. DATE_FORMAT, TO_TIMESTAMP with its TRY and
TIMESTAMP_NTZ forms, UNIX_TIMESTAMP and TO_UNIX_TIMESTAMP read a dictionary-encoded STRING as
its values too, where DATE_FORMAT, UNIX_TIMESTAMP and TO_UNIX_TIMESTAMP failed and TO_TIMESTAMP
used Arrow's rules (#1237). The [encoded STRING cast
references](tests/fixtures/encoded-string-temporal-casts/README.md) record the checks (#1218,
#1237).

Every built-in scalar, generator and aggregate function now reads a dictionary-encoded STRING
argument as its STRING values, as Spark reads a STRING: the function resolver casts such an
argument to its value type before the function plans it, so the function gives the values and
result type of a plain STRING argument (#1242). Predicates whose arguments are all STRING values
or NULL, comparisons, IN, LIKE and the NULL checks, keep the column itself, so that the Delta
scan can still prune by a STRING partition column compared with a literal; STRUCT names its
fields after the columns and then reads their values. The per-function conversions of #1218 and
#1237 remain for CAST, CASE and internal calls. A test sweeps every built-in function over plain
and dictionary-encoded STRING columns and requires the same results.

TRY_TO_DATE plans TO_DATE with the parser's NULL-on-error mode in both ANSI modes, as Spark's
does: a string it cannot parse, with or without a format, gives NULL, while an invalid pattern
still fails. It was an unknown function. With a format, its result over a TIMESTAMP or DATE
column is nullable at every stage, as Spark declares it, through a local function,
`SparkKnownNullable`, that the optimizer cannot simplify away over a column; over a literal it
folds to NOT NULL, as in Spark. TO_DATE and TRY_TO_DATE parse a dictionary-encoded STRING, such
as a Delta partition column, as its STRING values, and report Spark's
`WRONG_NUM_ARGS.WITHOUT_SUGGESTION` for the wrong number of arguments. Other scalar
arguments first convert to STRING using the existing Spark text formatter, with BINARY bytes
cast to UTF8 and untyped NULL cast to a NULL STRING, before either parser branch. The
[date argument references](tests/fixtures/date-argument-coercion/README.md) cover ordinary
numeric, BOOLEAN, BINARY and NULL inputs. They share these open differences:
- DAR's invalid-pattern messages (#1010) and parser messages (#1057);
- strings beyond the date library's range (#1011);
- ARRAY rejection occurs after analysis (#1236).

Formatted TO_DATE and TRY_TO_DATE parse string/coerced-scalar arguments through the existing
LTZ timestamp parser, then extract the date in the session zone. Parsed offsets and supported
region IDs therefore affect the instant before the DATE is taken; zone-free date and time
formats keep their local date. Accepted aliases use the normalized operational zone for
both parsing and date extraction. The
[formatted date zone references](tests/fixtures/formatted-date-zones/README.md) cover the
conversion and zone-free preservation controls.

With a format over a DATE, TIMESTAMP or TIMESTAMP_NTZ, TO_DATE ignores the format, as Spark's
does, and declares Spark's nullability at every stage: nullable outside ANSI mode, and in ANSI
mode for a nullable argument or format, over a column, and over a literal until constant
folding. Where DataFusion declares the result NOT NULL and Spark nullable, `SparkKnownNullable`,
after Spark's `KnownNullable`, declares it, and `SparkWithInputs` carries an ignored format's
inputs while keeping the result's own nullability. It used a
`CASE WHEN true` declaration, which the optimizer removed over a column (#1196). TO_DATE casts
the argument to DATE, which keeps its nullability, so a grouping set that makes a NOT NULL key
NULL in its subtotal rows makes the result nullable, as in Spark; it used DataFusion's
`to_local_time`, nullable whatever its argument, which `SparkKnownNotNull` declared NOT NULL and
then failed on those rows (#1222). A TIMESTAMP_NTZ is read as the TIMESTAMP of the same
microseconds, so its DATE is that instant's date in the session zone, as Spark parses it, where
DAR gave its wall-clock date (#1195). This also applies to normalized aliases.
UNIX_TIMESTAMP and
TO_UNIX_TIMESTAMP with a format over these arguments declare their results the same way, and
give the declaration the ignored format's columns, aggregates and window functions as unused
inputs. Spark computes those inputs although it does not evaluate the format, so an aggregate in
the format makes the query an aggregation, and with a format column over a literal argument
Spark's call is not constant and stays nullable after optimization (#1203). Once the logical
plan is optimized, `SparkQueryPlanner` drops the declarations' inputs from every operator's
expressions and prunes the columns that only they read, so a derived format is never evaluated;
a filter that always passes reads the outputs of the aggregates and window functions the inputs
read, also through a subquery's columns, so they stay computed, as Spark computes them (#1231).
Spark computes a derived column below a subquery's sort, a join, an aggregate or a generator,
and evaluates a scalar subquery column, so there a failing column fails Spark's query, where DAR
returns rows (#1233). Where Spark's result is NOT NULL and DataFusion's already is,
`SparkWithInputs` carries the inputs and keeps the call's own nullability, which a grouping set
makes nullable over the argument key, though not over the format's key (#1223). Formatted
TO_DATE and TRY_TO_DATE give the declaration their ignored format's inputs the same way (#1215).
An ORDER BY of such a call with an aggregate in the format fails while analyzing, as any ORDER
BY of an aggregate that is not selected does (#1221). The [formatted TO_DATE
references](tests/fixtures/formatted-to-date-nullability/README.md) and [formatted
UNIX_TIMESTAMP references](tests/fixtures/formatted-unix-timestamp-nullability/README.md) record
the checks.

The [temporal contract references](tests/fixtures/temporal-contracts/README.md) and the
[TRY_TO_DATE references](tests/fixtures/try-to-date/README.md) record the checks (#1017).

Two-argument DATEDIFF/DATE_DIFF return Spark's INT day count, subtracting the
DATE days as a native INT subtraction that wraps at the DATE limits like Spark's
`int` arithmetic; TIMESTAMP arguments are cast to DATE in their TIMESTAMP type's
zone, which is the session time zone for Spark-typed values. The three-argument
form is TIMESTAMPDIFF. The [DATEDIFF references](tests/fixtures/date-diff/README.md)
record the checks. As in Spark, only DATE, TIMESTAMP, TIMESTAMP_NTZ, STRING and untyped NULL
arguments are cast to DATE, including dictionary-encoded and string-view STRING values and
Date64; a TIME fails while resolving with `DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION`, and a
number, BOOLEAN, interval, BINARY, ARRAY or MAP in either position with
`DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`, where any argument used to be cast. In an ORDER BY
key the failure loses its condition (#1185). The [argument references](tests/fixtures/datediff-arguments/README.md)
record the checks (#1005).

UNIX_DATE takes only a DATE, also as Date64, or an untyped NULL, and returns its INT day number.
Spark casts no argument to DATE for it, so a TIMESTAMP, TIMESTAMP_NTZ, STRING, TIME, number,
BOOLEAN, BINARY, interval, ARRAY or a NULL of another type fails while resolving with
`DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`, where DAR used to cast it to DATE or fail while
optimizing. In an ORDER BY or SORT BY key the failure loses its condition (#1185). The
[UNIX_DATE references](tests/fixtures/unix-date-arguments/README.md) record the checks (#1188).

TIMESTAMPDIFF, and its three-argument DATEDIFF, DATE_DIFF and TIMEDIFF spellings, first
convert both arguments to TIMESTAMP in the session time zone:
- DATE and TIMESTAMP_NTZ with Spark's gap and overlap rules;
- STRING with Spark's parser, including dictionary-encoded STRING such as a Delta
  partition column.

It then counts whole units between the two local date-times, as Java's
`LocalDateTime.until` does. For instants beyond Chrono's range, the offset comes from the
same position in a nearer 400-year calendar cycle.

Only Spark's unit keywords, written bare as the first of three arguments in a plain call of a
bare name, become a unit. The SQL analyzer marks such a unit as
`spec::Expr::DatetimeUnitKeyword`, since the parser's identifiers now record whether they were
quoted and its string literals keep their text. Any other spelling behaves as in Spark:
- a single- or double-quoted string unit fails as Spark's parser does, quoting the literal as
  written, also under TIMESTAMPADD, DATEADD and DATE_ADD;
- a backquoted, parenthesized or unknown unit, another argument count, a backquoted name,
  DISTINCT or ALL, or a FILTER, null treatment, WITHIN GROUP or OVER clause makes an ordinary
  call: TIMESTAMPDIFF, TIMEDIFF and TIMESTAMPADD then name no routine, as written, before their
  arguments resolve, and DATEDIFF, DATE_DIFF, DATEADD and DATE_ADD resolve their arguments and
  then fail with `WRONG_NUM_ARGS`, naming the routine in lower case, for any count but two.

A positional argument after a named one fails in DAR's parser with
`UNEXPECTED_POSITIONAL_ARGUMENT` before the routine is resolved (#1205), and a TIMESTAMPDIFF
window call reports DAR's unknown window function instead of naming no routine (#1185).

`unresolved_routine_error` in `function/common.rs` builds the `UNRESOLVED_ROUTINE` error for
these names, TIMESTAMP_DIFF, TIMESTAMP_ADD and ARRAY_CONCAT. The
[unit spelling references](tests/fixtures/datetime-unit-spellings/README.md) record the
checks (#1056).

DAYOFYEAR fails for each evaluated row.

TIMESTAMPDIFF opts in to [constant folding errors](#constant-folding-errors), so its unit,
overflow and STRING conversion errors keep Spark's optimization stage.

The TIMESTAMPDIFF harness pins one remaining difference, with its owner: the zone table
applies no DST after 2099 (#1052).

One more has an owner but no pinned records: a malformed STRING argument reports DAR's parser
message instead of `CAST_INVALID_INPUT` (#1057).

The [TIMESTAMPDIFF references](tests/fixtures/timestamp-diff/README.md) record the checks.

Spark has no TIMESTAMP_DIFF or TIMESTAMP_ADD routine. An expression call of either name fails
with `UNRESOLVED_ROUTINE` while resolving, before its arguments, named or not, and names the
function as written. A host may register a function by either name, which then resolves as
registered. Both names were aliases of TIMESTAMPDIFF and TIMESTAMPADD. Window calls, sort keys,
LATERAL VIEW generators, qualified names and calls beside an unresolved column or table still
fail otherwise, as other unknown routines do (#1185). The
[routine name references](tests/fixtures/timestamp-routine-names/README.md) record the checks
(#1051).

Searched CASE conditions must have BOOLEAN type before branch simplification.
The [condition references](tests/fixtures/README.md#case-condition-types) retain
typed-NULL, IF and simple-CASE controls, and replace sixteen invalid historical
CASE successes with independently confirmed planning failures.

Spark-marked CASE declarations count original THEN nullability through the first
literal TRUE guard. Later results and ELSE do not contribute after that guard;
without one, THEN and ELSE declarations remain nullable when any result is
nullable, and a missing ELSE remains nullable. FALSE, typed-NULL and nonliteral
guards retain their original result declarations. The
[reachable-result references](tests/fixtures/README.md#case-literal-true-result-fields)
cover this bounded #721 behavior. Validation, result types, metadata, branch
storage and execution retain their existing paths; wider #721 work remains open.

Collection sizes retain native length calculations and checked INT casts.
SIZE/CARDINALITY apply the selected legacy NULL rule to the computed length;
ARRAY_SIZE always preserves NULL. The [size references](tests/fixtures/README.md#collection-sizes)
cover modes, admission, Arrow representations, overflow and input evaluation.

COALESCE and its NVL/IFNULL aliases use conditional physical evaluation so each
argument runs once for rows that still need a value. This replaces their CASE
expansion while retaining argument pruning and result-type coercion. The shared
path also replaces the private collection-size NULL fallback. The
[evaluation references](tests/fixtures/README.md#conditional-fallback-evaluation)
cover both SQL frontends and the six corrected physical-nullability expectations.

NULLIF uses the existing NULL-first-argument short circuit and simplifies a
known NULL left operand before unused right-side work. Conditional physical
evaluation returns empty batches before evaluating operands. The
[NULLIF evaluation cases](tests/fixtures/README.md#nullif-evaluation) cover its
selected-row and error boundaries; mixed-input result typing remains separate.

DataFusion join equivalence properties retain only column equalities and known
NULL constants on a NULL-extended input. Non-NULL constants on that side can
become NULL, so treating them as constant can select an invalid ordered
aggregate. Preserved inputs keep their equivalences and constant metadata when
column indexes shift. The [outer-join references](tests/fixtures/README.md#constants-after-outer-joins)
check grouping and set multiplicities through Spark and native SQL. Cross joins
use the inner-join property rule, since neither input is NULL-extended.

Set operations remain private logical nodes until their enclosing query is
resolved. This lets filters restore constant zero signs before result
normalization, including separate uses of a CTE. The vendored outer-join rule
exposes its NULL-rejection test through a column callback, so analysis can follow
stored projections without expanding their expressions. Analysis copies use
native literal folding with query-time functions masked; executable inputs keep
their required evaluations. The [set-result references](tests/fixtures/README.md#floating-intersect-and-except-results)
cover values, NULLs, nesting, grouping and LIMIT boundaries. Exact zero signs
that depend on Spark's projection/LIMIT rewrite order remain a documented
compatibility limitation, with original Spark captures retained.

UNION DISTINCT flattens nested unions before choosing its result representation.
Materialized floating outputs reuse the shared normalization; matching constant
branches can retain their original zero sign. A bounded structural comparison
uses native expression equality before folding, remaps column aliases by
position and compares actual table providers. It does not equate different
sources, filters or casts merely because they produce the same value. Unsupported
operators conservatively normalize their outputs. Executable branches are not
removed, so required evaluations and errors remain. UNION ALL retains every
original value and duplicate. Floating UNION schemas allow nullable physical
results when native simplification removes an inner constant marker.

Spark aggregate admission retains argument structure through input typing and
structural checks. COUNT/COUNT_IF pruning and AVG/LISTAGG NULL handling must
preserve nested aggregate/window and nondeterministic-argument errors, including
scalar-subquery producers. SQL-produced monotonic IDs remain nondeterministic;
internal IDs used for stable window ordering have a distinct purpose that
survives plan cloning and rebuilding. The
[global aggregate admission references](tests/fixtures/README.md#global-aggregate-argument-admission)
cover the admission rules and retain scoped #142/#156 differences.

COUNT_IF retains its SQL FILTER separately from the count argument. The native
NULLIF expression shape permits common subexpression elimination before FILTER,
matching Spark's complex-predicate evaluation. Native simplification handles
constant zero-count cases, and the existing STRING-to-BOOLEAN function supplies
ANSI input conversion. The [COUNT_IF references](tests/fixtures/README.md#count_if-aggregate-filters)
cover results, schema and error boundaries.

DataFusion 56 returns a typed NULL when a sliding MIN/MAX frame has no
contributing values. MIN/MAX value comparison and retraction retain their
native Arrow and DataFusion implementations. The [window extrema references](tests/fixtures/README.md#sliding-window-extrema)
check values leaving and reentering frames through native DataFusion SQL and
the Spark frontend.

Spark aggregate windows retain FILTER through resolution and native execution.
Ranking and offset functions reject it, and window filters must be deterministic
Boolean scalar expressions. Filtered FIRST/LAST use native aggregate variants;
unfiltered calls keep their existing window implementations. COUNT_IF shares
coercion and constant-zero checks with ordinary aggregation, while retaining
window-specific argument evaluation and admission. Collection aggregates return
empty arrays with non-null elements when NULLs are ignored; approximate counts
return non-null BIGINT values, including zero on empty frames. AVG and LISTAGG
coerce untyped NULL arguments while retaining the window, including FILTER
evaluation and the result type. The
[window FILTER references](tests/fixtures/README.md#aggregate-window-filters)
also retain the original outcomes of two confirmed Spark optimizer defects
alongside the exact FILTER-preserving configured references.

The sliding window executor can also use aggregates without retraction. When
the frame start advances, it rebuilds that accumulator from the already evaluated
argument arrays and FILTER mask. Retractable aggregates keep incremental updates;
expanding and unchanged frames reuse their accumulated state. Physically empty
frames clear the previous state before later rows can reuse it. The public
`create_sliding_accumulator` method still requires retraction support.

Rebuilding costs work proportional to the selected frames' total size, which can
be quadratic for wide moving frames. Native retraction remains the optimization
path for those aggregates. The [bounded window checks](tests/fixtures/README.md#bounded-aggregate-windows)
cover results, errors, incremental work bounds and repeatable timing cases.

Spark window resolution validates required ordering, function-specific frames
and DISTINCT before planning can prune empty input. Native DataFusion supplies
the general bound-order validator and execution kernels; numeric DATE bounds use
the [Spark-specific rules below](#numeric-date-range-bounds). A whole-partition RANGE frame
without ordering lowers to its equivalent ROWS frame. The
[window admission references](tests/fixtures/README.md#window-admission)
preserve Spark's expression-sensitive offset-frame rules and valid controls.

Native RANGE frames with CURRENT ROW bounds search peers with Arrow's
lexicographical comparator, matching the arrays and sort options used by the
physical sort. One comparator is reused while those arrays are unchanged and
released when window state is pruned. The shared analyzer admits RANGE frames
whose bounds are only CURRENT ROW or unbounded without coercing an arithmetic
offset. Offsets other than numeric DATE bounds retain native type validation and checked arithmetic.
Incremental RANGE and GROUPS completion also compares batch edges through Arrow;
CURRENT ROW and PRECEDING completion checks are reused within each evaluation,
except for potentially wrapping DATE offsets.
The [nested frame references](tests/fixtures/README.md#nested-range-frames)
cover this shared native repair.

This frame repair is a prerequisite for [#738](https://github.com/mag1cfrog/delta-arrow-reader/issues/738).
Full Spark acceptance remains pending [#740](https://github.com/mag1cfrog/delta-arrow-reader/issues/740),
which owns nested sort order when child NULL placement differs from outer NULL
placement. The original complete 600-reference suite and its expected results
remain with that dependent integration; this prerequisite does not close #738.

Spark grouping and DISTINCT normalize floating zeros and NaNs inside array and
struct keys. The same scalar comparison rule handles each floating leaf;
container validity, field metadata and nonfloating values are preserved.
Only DISTINCT operations retained after function resolution receive normalized
arguments. Ordinary aggregate inputs and native SQL keep their original values.
The [floating-key references](tests/fixtures/README.md#floating-grouping-and-distinct)
cover equality and payload preservation, including COLLECT_SET windows.
Set lowering recognizes the nested normalizer when restoring constant grouping
values and tracing NULL rejection. List-view packing grows its temporary index
buffer with selected elements, avoiding a reserve based on unrelated backing
storage.

Spark collection results use Arrow's checked list construction to refine the
element nullability after NULL filtering. This preserves nested struct fields
without routing the result through a general nullable-to-required CAST. Actual
NULL elements still fail validation, and RESPECT NULLS retains nullable elements.
A widening CAST before coalesce preserves the analyzed nested type when constant
folding tightens a constructor's fields, including empty window defaults.
The same result adapter serves aggregate and window collections. The
[collection references](tests/fixtures/README.md#nested-collection-results)
compare unordered aggregates as multisets and ordered windows as sequences.

Empty windows retain explicit aggregate defaults. A non-null aggregate with a
generic NULL default instead evaluates its initialized empty accumulator, so
query arguments such as HLL sketch precision survive. Both cumulative and sliding
windows use this rule; nullable aggregates retain their NULL default. HLL sketch
and union aggregates expose non-null binary results. Scalar estimation and union
inherit their inputs' nullability. The [HLL references](tests/fixtures/README.md#empty-hll-sketches)
check empty-state configuration, schemas, FILTER and downstream consumers.

Resolved nested fields carry separate projection and expression display names.
Direct dot projections keep the leaf name; enclosing expressions keep the field
path without its relation qualifier. Function arguments, casts and extraction
use the display name while projections retain their existing names and metadata.
Bound lambda variables use Spark's `namedlambdavariable()` placeholder in
generated labels; their executable expressions retain declared parameter names.
STRUCT uses selected nested field names as its child names, so
`STRUCT(nested.item)` exposes `item` to field access and TO_JSON. Explicit aliases
take precedence. Anonymous children retain their original argument position even
when an earlier wildcard expands to several fields. The
[field-name references](tests/fixtures/README.md#nested-field-expression-names)
compare values and executed child types separately from display labels and metadata.

### Offset-window result Fields

Spark LAG/LEAD results are required only when the payload and explicit default
are both required. A nullable payload, nullable default or omitted default keeps
the result nullable. A Spark field adapter reads the current argument Fields
at each planning stage, so folding can tighten the optimized declaration. It
retains the native result type, nested Fields and their metadata; the existing
window metadata rule still applies. Evaluation, reversal and limits delegate to
the native function. Scalar defaults of a different type first use the same
Spark conversion rules as explicit CAST, including ANSI failures and legacy
NULL results. Uncoerced scalar defaults retain their native field declaration.
Native DataFusion SQL keeps its existing path.

The [window-name references](tests/fixtures/README.md#offset-window-result-fields)
compare the original required LAG declarations at every recorded stage.

### Derived window metadata

Spark value-returning windows remove inherited top-level user metadata from
LAG/LEAD, FIRST/LAST/NTH_VALUE and their aliases. A result adapter in the Spark
window factory keeps nested data types, nullability, values and Arrow extension
metadata intact. Projected input fields and native DataFusion SQL retain their
metadata. The [metadata references](tests/fixtures/README.md#derived-window-metadata)
cover both ANSI modes, aliases, subqueries, NULL handling and empty input.
Generated-alias marker parity remains tracked separately by #710.

### Floating window comparison keys

Spark window partition and order keys share the scalar floating comparison rule
with grouping: both zero signs compare equal, and all NaNs compare equal above
other numbers. Keys are prepared after grouping placeholders are rebased, and
only the complete key result is normalized. Projected fields keep their metadata;
projected values, window arguments and aggregate payloads retain their original
floating bits.

Nested keys reuse the sort adapter's visible-value compaction before floating
normalization and Binary encoding. Scalar dictionary floats use the same
selected-value decoding but retain numeric keys for arithmetic RANGE bounds.
The same key preparation serves ordinary scalar query sorting. Native DataFusion
SQL retains its existing path. The [floating window references](tests/fixtures/README.md#floating-window-comparison-keys)
cover partitions, peers, frame members and payload preservation.

Scalar FLOAT/DOUBLE query sorts normalize only the comparison key, so NaNs of
either sign compare equal above numbers and both zero signs compare equal.
Projected values and aggregate results retain their original bits. Direction,
outer NULL placement and LIMIT remain the sort operator's responsibility.
The [scalar ordering references](tests/fixtures/README.md#scalar-floating-query-order)
cover ordinary sorting, projected and hidden keys, subqueries, dictionary
decoding and native SQL before and after Spark planning. The grouped references
combine this ORDER BY prerequisite in #752 with the floating extrema slice in
#730. The original MAX DESC LIMIT control in `floating_extrema.rs` also checks
the combined behavior and guards against the native aggregate heap shortcut.

### Exact statistics aggregate results

The physical aggregate-statistics optimizer preserves the replaced aggregate's
field declarations and schema metadata for Spark queries. A query-local marker
enables existing field-aware casts around statistics literals; native DataFusion
queries retain the default literal schemas. Exact statistics still eliminate the
aggregate and its scan. The [statistics references](tests/fixtures/README.md#exact-statistics-aggregate-results)
cover result schemas, values and shortcut eligibility. Metadata preservation
starts at the physical aggregate schema available to this optimizer.

### String and binary substring

SUBSTR and SUBSTRING reuse DataFusion Spark's Unicode substring kernel. Binary
ranges retain Spark's Java INT arithmetic and zero padding through a small
native adapter, preserving Binary, LargeBinary and BinaryView results. An omitted
length is INT_MAX for both strings and binary values.
For Utf8 arrays with a positive scalar position and nonnegative scalar length,
DAR calls DataFusion's Unicode SUBSTR kernel. For Utf8View, the fast path
requires position 1 so the original byte offset stays valid even in a buffer
larger than 4 GiB. Short ASCII prefixes can fit inline. Other prefixes use
the same Unicode kernel. The private
closed-lambda and async evaluation paths remain unchanged. The
[focused corpus](vendor/sail/crates/sail-function/tests/fixtures/substring-row-cost-1388-inputs.json)
compares scalar/column calls directly with the old kernel; the
[resolver checks](tests/substring_row_cost.rs) cover dictionary decoding, executed
storage and effect/error boundaries in both ANSI modes. The independently
captured Spark references below remain unchanged.
Position and length use the mode-aware STRING and Decimal integer casts and the
shared numeric-to-INT conversion before widening to the value kernel's Int64 inputs.
Row-dependent calls use native scalar NULL selection while retaining ordinary
logical CSE. Whole constant and early local calls retain the private closed-lambda
adapter for conditional folding and preparation. Its selection/scatter helpers
remain in use.
A literal NULL length retains scalar NULL propagation before local lowering,
including after implicit STRING-to-INT coercion, so unused source and position
work is discarded after type validation. A NULL read from a column retains
reached conversion checks.
Pure literal calls keep the scalar path when the shared floating-to-INT cast
overflows and neither integer argument can return NULL, unless early LIMIT 0
pruning has already made the input empty. The scalar path retains the public
declaration and reports the cast error during ordinary optimization. Calls above
the pruned empty input use the conditional adapter and remain unevaluated.
WHERE-false and empty-table inputs retain the scalar preparation error.
Async arguments retain their existing extraction and eager scalar evaluation path.
The shared FLOAT/DOUBLE conversion covers TINYINT, SMALLINT, INT and BIGINT.
Legacy conversion maps NaN to zero, saturates at INT/LONG bounds, and narrows
TINYINT/SMALLINT from the INT result. Floating casts conservatively declare
analyzed results nullable; ordinary folding may refine those Fields. ANSI
conversion adds `[CAST_OVERFLOW]` to checked Arrow failures while preserving the
original cause, value, target and failure boundary. The checked +2^63 BIGINT
endpoint remains a separate value-policy gap in #1020.
The [substring references](tests/fixtures/README.md#string-and-binary-substring)
retain all 656 references and 3,936 native observations, plus the separate
84-observation competing-error supplement, native SQL and fixed-binary controls.
The regression invariant preserves each known failure and reports strict full
compatibility false; it does not complete #778 or its shared dependencies.

UNHEX reads Utf8, LargeUtf8 and Utf8View through the same byte parser and row
builder. Invalid hexadecimal text remains NULL, odd-length text retains its
leading zero nibble, and the existing strict internal helper keeps its error
behavior. The [UNHEX references](tests/fixtures/README.md#unhex-string-representations)
cover complete fields and values without changing native encoding functions.

HEX preserves STRING/BINARY argument nullability through a private Spark planning
adapter. BinaryView inputs use an Arrow cast to Binary before the native encoder;
other string and binary representations, including FixedSizeBinary, use that
encoder directly. Non-byte inputs retain the original native HEX expression.
The [HEX references](tests/fixtures/README.md#hex-byte-inputs) check complete fields,
long view values, fixed-width binary inputs and native SQL preservation. Binary
TO_CHAR/TO_VARCHAR and hashing retain their separate planning paths.

REGEXP_EXTRACT reads Utf8, LargeUtf8 and Utf8View inputs directly and declares
NULL results from its argument fields. The existing native regex memo compiles
patterns only for non-NULL rows; group-index validation follows a successful
match. Parser errors retain the native cause. The
[extraction references](tests/fixtures/README.md#regular-expression-extraction)
cover supported patterns, index conversion and evaluation boundaries.
Supported index arguments use the existing shared Spark INT conversion builder,
then widen to the Int64 input required by the regex kernel. This adaptation is
local to REGEXP_EXTRACT. Shared legacy BIGINT conversion uses Spark's low-32-bit
narrowing, and ANSI conversion checks overflow. Floating indices, including
legacy NaN and Infinity, also use the shared converter. Bare non-NULL calls with
closed built-in literal index casts remain visible to ordinary preparation.
With the query-local Spark marker, literal simplification reuses the native
matcher and reports a group-index error only after a successful match. Native
parser and unsupported-pattern failures retain their existing path, and native
DataFusion SQL keeps its existing behavior.

The active phase fixtures require 1,008 strict index matches, as recorded by the
complete focused replay. Of 342 error contracts, 48 use measured physical-stage
boundaries and 294 retain their earlier contracts. The fixed `4847e810` capture
and separate `ab858ce4` comparison contract remain historical evidence of 960
strict matches and 48 phase-only negatives under their original stage contracts.
Historical captures and observer grades keep their source attribution. The
separate literal supplement records 276 query contexts and 552 provider receipts:
204 query contexts match strictly and 72 preserve complete native controls.
Local VALUES group failures remain under #1049, which must complete before
#1036/#788 close. These focused results do not establish full C06 acceptance or
complete raw diagnostic parity.

Local VALUES inputs retain reached source work before index conversion. Bare
known-NULL calls can prune unused arguments after type validation. Shared casts
required by CSE remain evaluated even when extraction sources are NULL. Native
callback controls preserve selection and producer folding permissions; async
arguments retain the existing scalar fallback. A separate current async fixture
preserves all six whole observations; the frozen be21 fixture and header remain
unchanged. Scalar-parent and CAST-only planning callbacks remain under #893.
Broader C06 acceptance also retains ARRAY declarations under #1000 and public
names under #1042/#778. The references compare the native
public resolved query schema, captured before the DataFusion session analyzer
and optimizer under `analyzed_schema`, with Spark's analyzed declaration, and
compare physical declarations separately. Exact incompatible observations remain
separate from strict matches.
Invalid constant VALUES cells retain the inline-table wrapper and underlying
conversion cause during resolution, including when outer operators discard rows.
Java-only pattern syntax, including lookbehind, remains a separate engine
limitation under #779.

Spark ILIKE lowers its original, jointly coerced source and pattern with the
native LOWER value kernel, then uses ordinary case-sensitive Arrow LIKE. The
original escape character is preserved and pattern lowering precedes custom
escape rewriting. A private result adapter retains Boolean nullability from the
original operands without changing native LOWER or native SQL matching. The
[Unicode ILIKE references](tests/fixtures/README.md#unicode-ilike) compare complete
fields and values; escape validation and its evaluation boundaries remain under
#771.

### Named struct declarations

Spark NAMED_STRUCT validates alternating constant string names and values, then
uses the existing Spark StructFunction. The constructed struct is nonnullable;
each child retains its type, nullability, user metadata and Arrow extension
declaration. Empty constructors and empty or duplicate names remain valid.
The [declaration references](tests/fixtures/README.md#named-struct-declarations)
check explicitly named results, planning errors and native SQL preservation.
Generated SELECT labels remain under #766. Parent #766 also retains its
wider qualification and wildcard controls.

Constant Spark STRUCTs fold as a whole before their children can refine field
nullability. The result is cast back to the original declared type. Required
evaluation errors retain the existing preparation order; volatile calls,
columns and subqueries remain ineligible for this constant fold. The
[constant STRUCT references](tests/fixtures/README.md#constant-struct-result-fields)
cover non-array leaves, required errors and native DataFusion isolation.

### STRUCT field resolution

Attribute resolution selects the first matching catalog/schema/table,
schema/table, table or unqualified base tier before checking duplicates or
extracting children. A selected local base shadows outer columns even when its
nested access is invalid; only an absent local base can continue outer lookup.
STRUCT children match case-insensitively and must be unique. Missing children,
duplicate children, scalar extraction and invalid scalar-array selectors retain
distinct planning conditions. Computed and bracket field selectors use the same
extraction path. Map access in the shared nested-field resolver delegates one
key to native get_field, then resumes shared validation using the native result
type. Computed/bracket Map lookup retains its existing map_extract path.
Dictionary-encoded STRUCTs keep
their native dictionary result type and share case-insensitive, unique child
selection. Numeric array indexing retains its existing path. Typed lambda
parameters use the same child validation; untyped parameters retain deferred
resolution. The [field-resolution references](tests/fixtures/README.md#struct-field-resolution)
check these boundaries, complete public results, actual physical/batch validity
and native SQL isolation through 442 Spark observations and 32 dictionary
provider configurations. The broader #762 qualification/PIVOT and #757 naming
acceptances remain open. Ordinary NULL extraction has its separate #815 tests.

### MAP constructor declarations

SQL MAP opts into a nonnullable result container in SparkMapFromArrays because
it constructs both temporary arrays. The adapter clones the delegate field and
changes only outer nullability. Native array coercion, value-nullability casts,
duplicate-key errors and runtime validation retain their existing behavior.
MAP_FROM_ARRAYS and map_concat use the default nullable-input contract;
MAP_FROM_ENTRIES and explicit SQL CAST keep their separate declarations.
The [constructor references](tests/fixtures/README.md#map-constructor-root)
cover the original folded-Map lambda from #816 and its NULL-element control.
Generated names, metadata stages and nested capture positions retain their
separate issue ownership.

### FLATTEN declarations

Spark FLATTEN uses the native value kernel with a private result adapter that
retains the input array's nullability and the inner array's element field.
Nullable inner arrays add a NULL-result guard. Its singleton NULL probe uses
List or LargeList storage so a fixed array width does not constrain the probe.
Spark resolution rejects non-nested arrays and wrong arity before evaluation.
The [FLATTEN references](tests/fixtures/README.md#flatten-result-fields) cover
complete fields, rows, invalid inputs and native SQL isolation. Constant STRUCT
parents use the separate declaration-preservation prerequisite #849.

### ARRAYS_OVERLAP declarations and empty arrays

Spark ARRAYS_OVERLAP records each operand's BOOLEAN-nullability contribution
before the synthetic nullable CASE and NULL probes. The field includes the
original outer-array nullability and immediate nullable elements after input
admission. Each contribution can narrow independently after branch pruning.
A NULL outer array returns NULL; an empty array returns false before probing
NULL elements in either operand order. Singleton probes use List/LargeList
storage, independent of a fixed input array width.
Resolution rejects non-array operands and wrong arity before evaluation.

The [result-field references](tests/fixtures/README.md#arrays_overlap-result-fields)
retain complete declarations, values, error phases and native isolation.

### ARRAYS_OVERLAP common element coercion

Both operands convert to an admitted common element type through the existing
recursive ARRAY/STRUCT conversion. A private policy keeps tightest array element
selection separate from conditional and set-operation result widening. The
selection uses Spark's non-ANSI numeric precedence in both modes, cannot enlarge
Decimal precision or scale, and validates each session's implicit array casts.
NTZ/DATE-to-LTZ leaves reuse the existing session-timezone conversion, including
named-zone gaps and overlaps. Existing conditional declaration pruning, field
name matching and hidden-NULL handling remain in the shared implementation.

Identity conversions retain their promised target type when folding refines a
child's declarations. They restore compatible nullability and metadata through
Arrow's existing cast and reject incompatible runtime value types. This keeps
the physical array type consistent with the planned field without changing
floating normalization or optimizer folding permissions.

Binary, LargeBinary and BinaryView storage represent one logical BINARY element
type. A bilateral binary guard restricts reuse of DataFusion's comparison
coercion so BINARY/STRING pairs remain incompatible. Resolution rejects mixed
INT/STRING and nested incompatible leaves, including IS NULL consumers, before
evaluation. The original NULL/empty result expression, result-field adapter and
native ARRAY_HAS_ANY registration remain separate from argument conversion.
The [common-element references](tests/fixtures/README.md#arrays_overlap-common-element-types)
cover independent fields, values, errors, numeric/temporal boundaries and logical
BINARY observations replayed across Arrow storage representations.

### ARRAYS_OVERLAP floating equality and folding

Floating operands reuse the shared comparison kernels: both zero signs compare
equal, and distinct NaN signs/payloads compare equal, including admitted widening
and nested ARRAY/STRUCT leaves. Required value conversion precedes normalization;
comparison-only declaration casts follow it so constructors keep their folding
behavior.

Normalization distributes through ARRAY/STRUCT constructors, aliases, CASE
result branches and COALESCE operands. Opaque ARRAY-containing values retain an
immutable normalization transform that opts out of constant folding. The default
general key normalizer remains foldable. A proven NULL STRUCT discards its field
transforms; a NULL ARRAY retains its transform. Required opaque array columns
keep their nonnullable result declarations.

The default-true UDF folding capability is separate from volatility and delegates
through aliases. Optimizer ancestor folding and successful Spark constant STRUCT
preparation honor descendant opt-outs. Spark-marked ARRAY/STRUCT parents retain
their complete child declarations before children fold; native defaults remain.
The bounded local cast preview honors expression and input-producer opt-outs
before physical evaluation and retains checks for eligible projection siblings.
Scalar-parent and CAST-only planning callbacks retain the separate #893 gap.

The result-field adapter prepares its owned whole operands without descending
into user conditional branches. This retains required constant cast errors even
under NULL/IS NULL consumers. Ordered array-length NULL guards preserve runtime
left-to-right evaluation: a NULL left array skips a bad live right cast, while a
bad left operand still raises before a NULL right array.

The [floating references](tests/fixtures/README.md#arrays_overlap-floating-operands)
require complete Spark fields, rows, errors and completion, including required
SLICE operands. SLICE retains its source element declaration and derives parent
nullability from the array, start and length arguments through a private native
ArraySlice delegate. When restoring required element fields, it removes
synthetic children stored under NULL list parents. Nullable element outputs
retain the native storage. Direct, STRUCT, ISNULL and overlap consumers share
that declaration. Native ARRAY_SLICE registration and evaluation remain
separate. SLICE rejects zero starts before negative lengths on rows whose three
arguments are non-NULL. A targeted preparation check reports constant parameter
errors after required ISNULL and dead CASE pruning; provider-dependent errors
remain at collection. Constant lambda bodies validate before whole higher-order
calls fold, including empty inputs. Folding-disabled and volatile extension
contexts retain their existing preparation path. A known literal NULL discards
ordinary scalar children before folding. Runtime NULL array and start rows skip
later arguments through the shared scalar selection path, while reached
constant argument failures retain their optimization stage. Selected arguments
reuse lambda input projection before filtering, so unrelated sibling columns
stay shared. Index rewrites preserve column and lambda-variable fields, and
empty projections retain the selected row count. SLICE normalizes signed starts
against each array's length and clips runtime lengths before passing bounded
positive coordinates to the native delegate. Its closed-literal simplifier
retains Spark's interpreted Int32 endpoint overflow, while runtime values use
Spark's generated clipping behavior. The private adapter disables generic
constant evaluation during logical simplification so constant parents cannot
bypass that distinction.
The existing logical simplifier prepares closed SLICE results before constant
parameter validation, so CASE pruning uses the same interpreted bounds.
The dedicated [coordinate references](tests/fixtures/README.md#arrays_overlap-floating-operands)
and broad parameter suite require full parity. Spark SLICE also requests
successful row prefixes from its scalar operands. Strict string-to-integer casts
retain the first failing row and original Arrow error through eager scalar
wrappers, ARRAY construction, selection, and declaration casts. SLICE validates
the completed prefix before forwarding a later operand failure, preserving
same-row operand order and cumulative NULL selection without replay. Its own
parameter failures retain earlier output rows for a nested consumer. The
[row-priority references](tests/fixtures/slice-row-priority-902/README.md)
require exact error causes at batch sizes 1 and 32. Ordinary/native evaluation
and TRY casts retain their existing paths; opaque callback failures stay opaque.

Spark planning follows actual optimized projection and alias bindings from a
row-error-requesting expression to its computed producers. Admitted projections
evaluate each output once and emit real preceding rows in their normal schema,
then the original owned error, then terminate. An earlier SLICE error in that
prefix takes priority. Opaque failures remain immediate errors. Native/default
projections keep the ordinary batch path, and valid shared callbacks retain
their original invocation count and batch shape.

A pre-optimizer analyzer retains original input-sort boundaries as logical
provenance, including after physical sort movement. Admission stops at those
boundaries and operators without established row-domain transport. The markers
allow logical column, filter, and limit pruning. When a marked input retains its
physical SortExec, InputSortBoundaryExec owns that sort and exposes its producer
as the optimizer child. This keeps the consumer above the sort through physical
projection rewrites while retaining SortExec's execution, ordering, distribution,
statistics, metrics, spilling, and state reset.
The [shared-projection references](tests/fixtures/slice-shared-projection-errors-920/README.md)
require all twelve repeated, named, and retained-input-sort comparisons to match
Spark, including the original bad cast input. Sort placement does not force
complete-input materialization: the existing already-ordered shortcut and fetch
behavior remain. Logically removed sorts are not reconstructed. These APIs do
not claim general row localization for CASE, arithmetic/cast kernels, or
higher-order functions.

### Higher-order constant folding

Higher-order UDFs can opt out of constant folding, as scalar UDFs already can. Spark's
user lambda functions (transform, filter, aggregate, exists, forall and comparator
array_sort) opt out because Spark never folds a lambda function call: the call keeps
its declared field through optimization and runs during execution, even over constant
arrays or a constant lambda body. Constant subexpressions inside a lambda body still
fold, so their errors keep Spark's optimization stage. DataFusion's own higher-order
functions and DAR's internal lazy wrappers keep folding.

ARRAY_SORT without a comparator still uses DataFusion's foldable array_sort, although
Spark plans it as a lambda over a default comparator (#1038). A LIMIT over an
unfolded lambda now fails during physical planning, where Spark rejects it during
analysis (#1039). The [closed-lambda references](tests/fixtures/README.md#date-arithmetic-with-closed-lambda-day-operands)
cover DATE arithmetic, plain higher-order results and both retained differences.

### Constant folding errors

DataFusion's constant evaluator defers an error from a constant scalar call to
execution, so a branch that never runs cannot fail the query. Spark instead fails while
folding, during optimization. A scalar UDF can return `true` from
`propagates_constant_folding_errors` (default `false`) to fail during optimization, as
literal CASTs already do. A call inside a short-circuiting expression other than AND and
OR, such as CASE or COALESCE, still defers its error, and so does an expression over a lambda
variable, which has no value to fold. `AliasedScalarUDFImpl` forwards the choice. TIMESTAMPDIFF, TIMESTAMPADD, TIMESTAMP
interval arithmetic and subtraction, interval `+` and `-`, MAKE_INTERVAL under ANSI, and the
TIMESTAMP to TIMESTAMP_NTZ conversion opt in.

Strict DATE and TIMESTAMP parser calls, including TIMESTAMP_NTZ mode, also use
this hook. Their existing reachability check runs before folding, preserving
unused-projection pruning. Safe and TRY variants keep their existing NULL
policy. The [temporal parser folding references](tests/fixtures/temporal-parser-folding/README.md)
record 44 independent Spark UTC observations for direct/formatted calls,
guarded or unused expressions and explicit LAG/LEAD CAST defaults. They retain
complete available Fields, values and optimization-time errors; the wider C07
temporal fixtures retain their original source observations.

Spark REGEXP_REPLACE checks admitted literal arguments in its own simplify callback,
after native operand simplification, and reports only its own kernel errors. The
existing conditional simplifier defers these errors in guarded branches. Async operands
retain native planning and its swallowed synchronous wrapper rejections. Closed,
permitted replacement calls over local VALUES fold before an outer LIMIT 0 can discard
them; an already-limited empty input is pruned first. Local folds use the existing query
start time and retain successful folds in the plan, preserving once-only producer
evaluation. Kernel NULL/no-match handling, position admission and native regex/UTF16
capability boundaries retain their existing rules.

### ARRAY_COMPACT result fields

Spark ARRAY_COMPACT declares its immediate output elements non-null and derives
parent nullability from its input field. It retains the immediate element's name,
metadata and data type, including deeper nullable fields. Computed outer metadata
is empty. An untyped NULL input returns a nullable ARRAY<VOID> with required
elements.

The shared List/LargeList kernel retains visible-range filtering for sliced
inputs, discards children under NULL parents and keeps the parent validity.
It rebuilds the result through checked list construction with the refined
element field. Scalar values and zero-row calls use the same kernel. The nested
scalar adapter retains the first typed List/LargeList row directly, preserving
element fields, NULL parents and child buffers. An empty scalar list result
returns an error. Encoded
children use the dependency's logical NULL validation without rewriting their
dictionary pools or changing storage types. The
[result references](tests/fixtures/README.md#array_compact-result-fields) preserve
complete Spark fields and values for direct and connected consumers.
The Spark function builder rejects non-array arguments during resolution with
`DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`, preserving untyped NULL and the
existing array coercion path. Internal ARRAYS_OVERLAP compaction keeps the direct
expression builder.

Early local input preparation retains required IS NULL operands and comparison
order until their conversions run. This covers ARRAY_COMPACT, ARRAY and STRUCT
checks over VALUES. Later Spark NULL pruning uses a required operand's
declaration to answer IS NULL and IS NOT NULL before constant folding visits its
children.
Scalar subqueries retain their separate preparation checks, and native
DataFusion keeps its existing evaluation order. Direct and STRUCT consumers
still require the compacted values and retain reachable cast errors. The
references require all 148 original comparisons, 28 supplemental input-admission
comparisons and 44 NULL-inspection boundary comparisons to match strictly, with
no inherited exceptions.

### PIVOT source and result aliases

The FROM parser represents a source primary followed by ordered JOIN, PIVOT and
UNPIVOT extensions. A source alias binds before modifier expressions; each
modifier's output alias binds afterwards. Single-column PIVOT accepts both
`FOR g` and `FOR (g)`, while tuple keys and malformed-input checks retain their
identifier-only grammar. A JOIN right operand remains a primary, preserving the
captured rejection of PIVOT before a following `ON`.

PIVOT retains source qualifiers on grouping columns and leaves generated cells
unqualified. A result alias replaces those qualifiers through the existing table
alias resolver. LATERAL subqueries reuse complete source-factor lowering,
including TABLESAMPLE, while retaining existing join/operator restrictions.

The [source-alias references](tests/fixtures/README.md#pivot-source-and-result-aliases)
retain the original queries, complete Fields and rows, and exact error phases.
Repeated projection identity remains under #786 with eight active native
regression allowances. All eight original UNPIVOT contexts now require complete
Spark agreement. The 16 historical native facet records remain unchanged;
#1076 entries grant no active allowance.


### Single-value UNPIVOT NULL policy

Standalone single-value UNPIVOT applies default/EXCLUDE NULLS to the expanded
value after ordinary column/type validation. INCLUDE NULLS retains the expanded
NULL-valued rows. Accepted source/output aliases keep their existing name
resolution, and the expansion preserves duplicate rows.

Local generated-field declarations keep the label required and derive the
logical value declaration from the resolved inputs. Generated value arguments
use common nullability and empty metadata before struct-array construction;
source id Fields keep their metadata. For exclusion, the existing Spark-only
runtime lowering makes the final physical value required after filtering.
Public and optimized value Fields retain their recorded logical declaration.
Native DataFusion UNNEST and Filter declarations stay unchanged.

The [UNPIVOT references](tests/fixtures/README.md#single-value-unpivot-null-policy)
cover complete stage Fields, names, metadata, NULL rows, empty/all-NULL inputs,
required and mixed-nullability values, duplicates and exact validation errors.
The original source-alias UNPIVOT records now require Spark agreement and grant
no inherited regression allowance.

### Projection metadata

SELECT classifies original expressions before lowering: unaliased derived values
receive Spark's string-valued `__autoGeneratedAlias=true` marker. Bare columns,
literals, direct named-column casts, extraction-only expressions and generators
keep their separate rules. Final projection and aggregate aliases retain the
metadata through one result-field adapter. The adapter drops inherited user
metadata on derived values, preserves Arrow extension keys and accepts supplied
alias metadata, including empty maps and keys. PIVOT-generated columns use the
existing named-output path; native SQL does not acquire Spark annotations.

Semantic preparation inspects through the concrete internal annotation while
retaining its executable expression. Literal materialization follows preparation
so CAST validation, error order, grouping identity and output names survive.
Computed identity aliases such as `+k AS r` have empty public metadata and regain
source metadata during optimization; direct extraction aliases retain leaf
metadata at both stages. The [projection references](tests/fixtures/README.md#projection-metadata)
check complete fields, values and returned batches. Correlated scalar fields use
the metadata lifetime described above. Wider declaration compatibility and
naming/grammar gaps remain separate work under their existing owners.


### REGEXP_REPLACE exact empty and nonword-boundary patterns

The Spark replacement adapter handles an exact empty pattern with UTF-16 unit
positions and Java's one-unit empty-match progression. It builds the complete
result, including the untouched prefix, before encoding unpaired surrogates as
`?`. Empty replacements and `$0` preserve adjacent surrogate pairs. Existing
replacement parsing remains lazy, and noninitial positions at or past the end
leave the source unchanged. NULL admission, declared Arrow string storage and
native DataFusion regex behavior retain their existing paths.

The exact raw `\B` pattern shares UTF-16 assembly with the empty pattern. Native
word classification supplies the scalar sides; each surrogate midpoint has two
nonword halves. Only the region start hides its preceding side. This permits
positions inside a pair while preserving lazy replacement validation and pair
recombination. Other nonempty patterns keep the native matcher.

Optional patterns and other nonempty regions starting inside a surrogate pair
remain under #798. Native scalar word categories retain their separate #779
Java-pattern limitation. Java-only syntax, SQL literal preprocessing, position
coercion and malformed-byte STRING representation retain their separate owners.
The [replacement references](tests/fixtures/regexp-replace-README.md) preserve the
518 original records and 80 raw-nonboundary records, complete fields, errors,
code-point controls and the strict remaining compatibility differences.

### C06 CONCAT runtime argument order

One CONCAT handles string, binary, mixed and array inputs. A literal NULL
cannot erase a preceding expression that could fail. Spark folds a constant
array CONCAT from left to right. When a column is present, independent
constants can fail even after NULL. Extensions that disable folding retain
the whole-call NULL behavior from #883. The built-in BIGINT array lookup
and SLICE defer their own evaluation while preserving sibling errors.
The optimizer can flatten compatible calls and extract shared expressions.
A binary CONCAT inside a string CONCAT must combine its bytes before
decoding them as UTF-8.

The [registry](vendor/sail/crates/sail-plan/src/function/scalar/collection.rs)
delegates CONCAT to [the engine's resolver and kernel](spark-expressions/src/concat.rs).
The kernel moved from `sail-function` with its Sail 0.7.1 provenance.
The [adapter in sail-plan](vendor/sail/crates/sail-plan/src/function/concat.rs) uses the
existing timestamp formatter, SUBSTRING argument inspection and staging's
constant-folding policy. Keep these files when refreshing Sail.

The [host planner](src/ordered.rs) leaves operands visible until DataFusion
binds their columns. This replaces the local Sail fork's generated CONCAT
lambdas and runtime adapter. The [physical expression](spark-expressions/src/execution.rs)
evaluates each operand once on rows that still need it. The kernel runs only
on the rows left after the last operand. The [host adapter](src/ordered/prefix.rs) supplies
the patched row-prefix API to consumers such as SLICE. Keep this dependency
in the host so the expression crate builds against registry DataFusion.
The [scan adapter](src/ordered/scan.rs) keeps conditional operands above the
scan. Exact partition pruning still works for a computation after a
non-NULL literal prefix. Columns and literals need no rewrite unless
projection pushdown replaces a column with a computation. The host
repeats binding after each such pass. Native DataFusion SQL keeps its
usual planner path.

The [planning notes](docs/decisions/2076-concat-join.md) cover join inputs,
validation and limits. DataFusion may extract asynchronous operands before
the call, so the row mask cannot govern that work. Batched volatile calls
keep their existing state granularity and cross-row error priority is
unchanged. The [runtime references](tests/fixtures/README.md#concat-runtime-argument-order-885)
retain 192 observations, result fields and failures, plus controls for
evaluation counts, bytes, types, slices, buffers and wide calls.

### CONCAT view row path

The #1388 row-cost adaptation lets the existing native `ConcatFunc` read STRING
views directly when every argument is Utf8/Utf8View, scalars are non-NULL, at
least one array is Utf8View, array lengths agree and a checked byte bound fits
the old Utf8 capacity.
Sail's outer cast and NULL mask remain in place, so executed storage and
Array/Scalar form retain the existing contract. No dependency fork or second
string algorithm is added. Preparation, simplification, ordered evaluation,
BINARY/List concatenation and non-string formatting remain unchanged.

An argument-type check rejects non-Utf8/View inputs before the per-row byte-size scan.
The bound counts each encoded View length, including NULL entries as the old
Arrow cast's capacity calculation does; shared buffers and repeated views do not
reduce this logical byte count. Ordinary Utf8 value-buffer bytes provide a
conservative bound, and scalar bytes are multiplied by the array row count.
Each scalar's standalone length must also fit Utf8, because its old cast still
materializes one value when the arrays have zero rows. The combined bound covers
the old per-input casts and concatenated Utf8 output before outer NULL masking.
Other cases still use the materialization path. If a UTF-8 view array would
overflow the 32-bit offsets of its fallback cast, CONCAT returns an execution
error before Arrow allocates the destination. Large strings and all-scalar
calls keep their existing conversions.

The [committed corpus](spark-expressions/tests/fixtures/concat-row-cost-1388-inputs.json)
compares against the [frozen pre-change invocation](spark-expressions/tests/fixtures/concat-row-cost-1388-original.rs)
from staging `05cde76fe6d46d505916e349ef23436a94416c7d`, using the unchanged
conversion, binary and list helpers. Inline guard tests use repeated views over
small buffers to check the i32 capacity boundary without allocating multi-GiB
outputs. [SQL controls](tests/concat_row_cost.rs) cover decoded dictionary NULLs,
all scalar/column forms, executed storage, ordered effects/errors and accepted
BINARY/List rows. The earlier independently captured outcomes remain unchanged.

### Trim and case fields

Spark TRIM, LTRIM, RTRIM, LOWER and UPPER use a private planning adapter that
derives result nullability from every supplied argument. LCASE and UCASE share
the corresponding case-conversion path. Native signatures, return types and
value kernels remain in use. Separately registered BTRIM and native DataFusion
SQL retain their existing declarations.

Nested LOWER/UPPER calls follow Spark's case-conversion simplification order.
Before removing an intermediate conversion, the existing expression simplifier
prepares closed constants exposed by child UDF simplification. This retains
expanding Unicode results when SLICE folds after generic constant evaluation.
The private adapter preserves intermediate conversions on early local VALUES
paths. For provider projections, a singly consumed deterministic opposite-case
producer can use the outer conversion while keeping the existing projection
and field nodes. Nondeterministic producers retain their boundary. Output
metadata annotations are inspected without removing or rebuilding them. Reused
nontrivial producers retain their boundary; reused foldable siblings can collapse.
Single-row foldability propagates output eligibility
without substituting producer expressions. No rows or volatile arguments are
evaluated by this structural preparation. Direct and projected case rewrites
retain each admitted STRING CAST/TRY_CAST, metadata-clearing shell and exact cast
field declaration.
The [trim and case references](tests/fixtures/README.md#trim-and-case-fields)
cover these paths and compare analyzed fields separately from executed fields.

### LIKE escape validation

Spark LIKE and ILIKE use a private two-argument adapter for default and custom
escapes. The existing LIKE coercion determines argument types. One scanner
validates Spark's escape grammar and translates the pattern for Arrow's native
LIKE kernels, retaining scalar patterns for native dispatch. Dynamic patterns
use LargeUtf8 input and scratch offsets, and the native call widens the source
to the same representation. This avoids an i32 payload limit during translation
and retains Arrow's same-representation dispatch. Rewritten scalar patterns
also start as LargeUtf8 before their final cast, since native scalar casting
materializes its input variant first. Scalar-pattern calls keep the source
representation and scalar dispatch. Matching and result execution stay with
DataFusion and Arrow.

Dynamic patterns are evaluated only for non-NULL source rows. Known NULL
operands fold to NULL before pattern validation. Spark also initializes literal
patterns on empty and all-NULL providers, including an unselected dynamic CASE
branch. A mandatory analyzer runs after expression preparation and checks those
patterns on a temporary plan after native constant/CASE and empty-relation
pruning. A private extension carries the execution clock from the query's own
state. The temporary optimizer retains the query's expression options and uses
its own pass count with error propagation, so host settings that skip failed
rules or disable optimization cannot bypass validation. The original plan
retains its fields and follows the unchanged host optimizer configuration and
rule vector. The earlier expression-error analyzer retains only eligible early
local LIKE consumers
below LIMIT for this rule, without evaluating them with an analyzer clock.
It makes this decision before column pruning can remove an unevaluable sibling.
Once the mandatory check succeeds, those retained LIMIT-zero nodes use the
existing empty-plan pruning and schema. They do not require a host optimizer
pass to become executable.
Pure VALUES projections and
filters are first checked with the existing discarded local row evaluator,
before parent LIMIT pruning. Explicit OFFSET, including zero, stops this early
conversion. After pruning, surviving deterministic projections can be checked
before their LIMIT/OFFSET slices, while an already local no-OFFSET LIMIT keeps
its sliced rows. This ordering preserves both local errors under LIMIT 0 and
the empty result when LIMIT 0 removes a later OFFSET path.

Whole-projection eligibility rejects scalar-subquery and other unevaluable
siblings. Structural admission permits volatile siblings, while actual local
checks evaluate only pure LIKE-containing expressions. Providers and no-FROM
one-row inputs retain their earlier LIMIT-zero pruning and unrelated NULLIF
comparison checks. The structural classifier uses CASE's existing early local
boundaries; actual row evaluation still rejects volatile callbacks.

The discarded copy lowers only the native query-clock primitive with the
actual execution time and options. It performs no general folding and invokes
no volatile callbacks. Early local consumption is retained as private adapter
state in the real plan. Late consumption marks stay in the discarded preview.
Neither state changes runtime pattern validation, matching, fields or output
names. The shared row evaluator and CASE's separate OFFSET
policy are unchanged.
Nonempty Sort and registered table inputs retain their generated-code checks.
Native DataFusion SQL does not enable this initialization policy.

Both SQL operator and function forms require an escape containing one UTF-16
code unit. Invalid operator escapes report INVALID_ESC; function arguments
report INVALID_ESCAPE_CHAR and retain their original expression display name.
ILIKE retains the original escape while LOWER runs on both operands
before escape validation. The [LIKE references](tests/fixtures/README.md#like-escapes-and-pattern-evaluation)
record literal initialization and row-dependent validation. Current generated
LIKE names and LIKE/ILIKE arity diagnostics must match Spark; their earlier
incompatible observations remain frozen as history. Shared RAND/STRING-cast
declarations remain current differences.


### REGEXP operator names

REGEXP and RLIKE operators share the analyzer's existing `rlike` lowering.
Canonicalizing the operator here gives projections, nested expressions and
outer-query binding the same RLIKE name. The predicate registry already maps
both spellings to one implementation, and the formatter uses the canonical
function name. Explicit aliases and function calls keep their existing paths.
The [operator references](tests/fixtures/README.md#regexp-operator-names) also
check when invalid patterns fail. Constant patterns fail during optimization
and patterns read from a column fail during execution (#1079).

### REGEXP_REPLACE position INT coercion

Foldable positions reuse the substring adapter's native STRING, Decimal and
numeric INT cast builders in the query's ANSI mode. Conversion and positive-range
validation precede replacement evaluation. The logical cast remains visible for
analyzed nullability; ordinary optimization can later refine its field.
New coercion paths reject custom operands that disable constant folding before
literal evaluation. Already-INT synchronous operands keep their existing folding
behavior. Positions with a native async function in the expression tree fail
with `NON_FOLDABLE_INPUT` before literal evaluation, including through expression
aliases and casts. Async source, pattern and replacement arguments keep their
execution path.

The focused position fixture retains 110 independent Spark references and all
660 native configurations. BIGINT narrowing and FLOAT/DOUBLE positions use the
shared numeric INT conversion. Its Legacy floating policy covers all four signed
integer targets and its floating casts retain Spark's conservative analyzed
nullable declaration. All 60 original primitive-overflow configurations require
`[CAST_OVERFLOW]` and strict fixture comparison. Each complete native object must
equal its frozen original with only that condition context added to the error;
causes, stages and explicit unavailable Fields stay pinned. The full 660-context
fixture comparison does not establish complete raw Spark diagnostic parity.
The checked +2^63 BIGINT endpoint remains #1020. The replacement kernel and native
DataFusion SQL behavior remain unchanged.

REGEXP_REPLACE constructs that INT coercion before testing position foldability,
so unsupported types report `UNEXPECTED_INPUT_TYPE` even for provider expressions
in discarded inputs. Literal evaluation still follows the foldability guard,
which visits original descendants through the cast wrapper. The
[type-priority references](tests/fixtures/regexp-replace-position-type-priority-README.md)
require all 192 contexts from 32 independent Spark references. Native structured
error parameters remain unavailable; the regression checks the exact native
cause and result-field boundary without claiming complete raw diagnostic parity.

### Nested lambda capture positions

Physical lambdas retain their complete enclosing input width. `capture_indices`
contains ascending source input indices in compact capture order, excluding the
lambda's own parameters. `projected_body` consumes those captures followed by
every declared parameter slot, including unused outer parameters. A lambda from
`try_new` is unbound until its enclosing higher-order expression supplies the
width: `None` and its provisional empty captures differ from `Some(0)`, a known
zero-width input. Nested lambdas contribute captures without exposing their own
parameter slots.

Sorted capture compaction preserves nested capture order and can reuse normalized
arithmetic and higher-order bodies while rebasing their original bodies and
boundaries. Other reconstruction kinds derive normalization again. Arbitrary
column-rewrite callbacks retain full reconstruction, including equal-width
capture permutations. Rebuilt bodies still undergo async validation. One scoped
column rewrite carries the boundary through CASE, selected scalar inputs,
projection, filter, ordering, repartition and join reconstruction. Physical
field, index, qualifier and parameter-name checks remain active.

Projection APIs retain their signatures. `from_indices` and `make_projector`
record authoritative source widths; expression-only constructors cannot infer
unused trailing columns. Lambda unprojection without that context names the
explicit-width method in its error, while ordinary column unprojection keeps
its existing behavior. The datasource override supplies the owned full table
width before source filter support is checked. Its pinned archive and single
modified file are recorded in [source-provenance.json](source-provenance.json).

Projection child replacement reuses the projector for an equal input schema
and rebases it when that schema changes, retaining child-derived properties and
the accepted row-error-prefix option. The shared projector prefix transport,
scalar NULL masks and once-only evaluation paths retain their existing code.
Computed CONCAT now selects rows directly. A user lambda inside an operand
still has its own scope. The [nested lambda references](tests/fixtures/README.md#nested-lambda-capture-positions)
cover all original and supplemental cases plus CASE and connected consumers.

### Numeric DATE RANGE bounds

Spark numeric DATE RANGE bounds require INT day offsets. The resolver compares
signed expression endpoints before DESC execution negation, while CURRENT ROW
remains a special boundary distinct from numeric zero. It builds the complete
Spark output name before normalizing the physical frame. Other interval bounds
keep their Interval or Duration representation and arithmetic.

A DATE key moves by whole days, so the resolver reads a DAY interval offset over
it as that many INT days, and a NULL one as a NULL INT, which then takes the
numeric DATE path above and gives Spark's frame; it was read as a running sum
(#947). An interval that is not a whole number of days fails with Spark's
RANGE_FRAME_INVALID_TYPE. The frame compares its two offset types as written,
so a DAY offset beside an INT or MONTH offset still fails with
SPECIFIED_WINDOW_FRAME_DIFF_TYPES.

DATE RANGE validation adapts [Sail #3200](https://github.com/lakehq/sail/pull/3200)
at `9126cfba4e0ceb1212b457b54336c2ef9d404dc3`. The local resolver checks
the known day-time qualifier before evaluating a constant offset. A DATE
requires DAY even when 24 HOURS or DAY TO HOUR would yield the same number
of microseconds. This includes typed NULLs and arithmetic on intervals.
The [Spark 4.2.0 queries](tests/fixtures/sail-regressions/3200.sql.json)
check both bounds and keep TIMESTAMP controls separate.

Since a DAY offset and
a MONTH offset can then show the same frame, `1 PRECEDING`, the window rewriter
merges only identical window expressions, and gives a distinct window with a
taken name its own hidden column. The [DATE RANGE interval offset
references](tests/fixtures/date-range-interval-offsets/README.md) record the
checks.

ANSI minimum-INT PRECEDING negation fails during resolution when endpoint
comparison reaches that expression. A NULL lower endpoint can skip the upper
comparison; that bound check runs during optimization, after public and analyzed
Fields are available. CURRENT ROW and UNBOUNDED endpoints also defer this check.
The check retains the original key Field. DESC minimum-INT FOLLOWING negation
fails during execution. In an explicit NULL frame, it checks a non-NULL DATE key
only when the consumed input range requires a comparison. Empty searches and
NULL keys skip that execution check. These checks use the query's Spark ANSI
setting.

Shared frame state adds signed INT days with i32 wrapping in both ANSI modes.
For a nonzero DATE offset, it computes the upper cursor first and limits the
lower cursor to input already consumed by the upper cursor. Completion checks
use the same target arithmetic. Finite wrapping ends require per-row completion
proofs. Frame-aware builtins defer a row when its unfinished frame reaches the
end of buffered input. Such ends also invalidate causal output-order inference,
and either wrapping bound prevents plan reversal. Interval bounds keep their
existing decisions.
The [DATE RANGE references](tests/fixtures/README.md#numeric-date-range-bounds)
cover these consumers, error stages and separate-owner controls.

Explicit NULL RANGE offsets on numeric keys, and INT NULL offsets on DATE keys,
use `PrecedingNullOffset` and `FollowingNullOffset` comparison targets. Analyzer
coercion preserves their admitted offset type. Native DataFusion
`Preceding(typed NULL)` and `Following(typed NULL)` remain unbounded sentinels.
DATE YEAR-MONTH interval NULL bounds keep their existing temporal representation
and coercion, where Spark gives a NULL FOLLOWING bound an empty frame (#1236); a
NULL DAY interval over a DATE key is an INT NULL offset (#947). The SQL unparser
retains an explicit typed NULL expression or returns the existing checked
type-conversion error.

Sail assigns `RangeOffsetArithmetic::Spark` to admitted explicit NULL frames
on signed integer, DATE, FLOAT/DOUBLE or Decimal128 keys, and to ordinary nonzero
signed-integer RANGE frames. For signed-integer keys, PRECEDING expressions
negate at the source width before conversion to the ORDER key type. Signed narrowing wraps in legacy
mode and raises `CAST_OVERFLOW` in ANSI mode. Minimum PRECEDING negation and
checked casts retain their SQL or optimizer failure phase. Integer target
addition checks overflow in ANSI mode and wraps otherwise; DATE day addition
wraps in both modes. Execution checks run only for a consumed bound comparison.
Native frames keep the DataFusion policy. So do signed frames containing only
zero expressions or special boundaries, and DATE, FLOAT/DOUBLE and Decimal128
frames without an explicit NULL offset.
FLOAT/DOUBLE targets compare NaNs and signed zeros with Spark's ordering
equivalence. Decimal128 operands use widened Decimal256 comparison targets without
changing output Fields; native Decimal256 keys keep the DataFusion policy.

Aggregate and frame-aware builtin windows with explicit NULL targets use
`WindowAggExec`, which buffers the whole physical execution input partition,
including all SQL PARTITION BY groups assigned to it. These frames are non-causal,
disable aggregate-result ordering inference and prevent plan reversal to reuse
opposite input ordering. The
[NULL RANGE references](tests/fixtures/README.md#explicit-null-range-bounds)
record their membership, consumer Fields, failure phases and ordered outer queries.

### NULL ROWS bounds

Sail retains each evaluated ROWS expression's source type until both bounds have
passed NULL admission. Bare PRECEDING NULL has Spark's unary-minus type DOUBLE;
bare FOLLOWING NULL has type VOID. The type error identifies the actual lower or
upper bound. For a frame containing a NULL expression, lower type admission,
upper type admission and invalid UNBOUNDED sides precede the typed-INT-NULL
rejection. A non-NULL lower offset still converts before upper resolution, using
the existing signed and zero normalization. A NULL lower checks its type first;
an admitted INT NULL lower resolves the upper expression without converting it to
an integer, so invalid upper STRING bounds report a type error before conversion.
Value/API sentinels and GROUPS keep their existing behavior.

Typed INT NULL is intentionally rejected during resolution with
`External error: not supported: NULL ROWS frame lower bound` or the corresponding
`upper bound` message. Neither native Fields nor rows are available at that
phase. The pinned Spark capture instead reports an internal collection error on
nonempty input, and successful empty rows on empty input, with all five Fields
available in both cases. The [NULL ROWS references](tests/fixtures/README.md#null-rows-bound-admission)
retain those outcomes and label the earlier native rejection as an intentional
difference. RANGE planning, native DataFusion frames and execution are unchanged.

### Signed-integer RANGE bounds

For TINYINT, SMALLINT, INT and BIGINT keys, the resolver compares signed expression
endpoints after key-type conversion. CURRENT ROW and true UNBOUNDED boundaries
skip that expression comparison; an expression zero remains distinct during
admission. After validation, signed zero displacements become CURRENT ROW for
native planning. Their original display names and deferred negation or cast checks
remain intact. Invalid UNBOUNDED directions, nonfoldable bounds and finite frames
with multiple ORDER keys retain their admission errors. Deferred checks preserve
the original ORDER key Field.

Ordinary nonzero signed frames compute the upper cursor first and cap the lower search at
input already consumed by the upper cursor. Forward cursors and pruning retain
Spark's behavior when a target wraps. Frames without explicit NULL targets can use
the existing bounded executor for finite upper endpoints; row-specific completion
proofs let sparse partitions advance.
A failed speculative target proof defers completion without creating a comparison
error. These frames disable causal output-order inference and plan reversal.
Bounded Spark aggregates ordered by a signed-integer column resume a pending
RANGE row's search from the indices already checked in its buffered prefix.
The Spark expression owns that position per partition, separately from
the range already applied to the accumulator. Pruning invalidates the
saved indices. The shared aggregate evaluator and range-state layout
are used as before by native DataFusion and other frames.
Retention still depends on peer groups, lookahead and open partitions.
The executor still buffers unfinished groups. [#1099](https://github.com/mag1cfrog/delta-arrow-reader/issues/1099).

With matching window and outer ordering, the bounded executor can absorb a LIMIT
and stop evaluating unrequested output rows while retaining frame lookahead.
LIMIT 0 can prune a deferred upper-bound check before it folds. The
[signed-integer RANGE references](tests/fixtures/README.md#signed-integer-range-bounds)
cover source-width conversion, membership, Fields, error phases and limited output.

### Seeded RAND execution streams

Native projections and filters bind each Sail RAND occurrence when an execution
partition starts. The existing Spark XORShift generator uses wrapping signed
seed-plus-partition initialization and advances across batches. Each execution
gets fresh state, including concurrent executions of the same physical plan.
Selected-row and lambda rewrites retain the bound occurrence, so CASE and CONCAT
consume draws only for their evaluated rows. Native projection and filter stream
entry points retain the original metrics, output fields and execution options.
Binding runs after physical optimization and preserves expression placement.
Grouping keys and window arguments, partition keys and order keys containing a
seeded Sail RAND are materialized as complete expressions in lower projections.
Sibling windows share a projection above their original input boundary, before
the sorts introduced for those windows.
Window execution and sorting reuse those values instead of drawing again from
retained input buffers. DataFusion's constant-expression inference stops at
volatile nodes, so a constant RAND seed cannot make its output column constant
or remove a required sort. Nonvolatile constant inference retains its existing
rules.

### Checked direct UTC tags for microsecond conversion output (#1409)

A ConvertTz microsecond result with canonical UTC output can
reuse its values and validity buffers when every stored tick
is within the original strict cast's calendar range. Equal
literal UTC shifts already produce the original microseconds.
The prior strict cast and its range recovery handle every
unchecked output, other timestamp units and other output zones.
The [Mac literal profile](benches/reports/time-conversions-1409-macos-literal-profile.md)
records the strict output cast cost.

### Batch state for ordered Float64 TRY_AVG (#1516)

The Float64 update checks the combined non-NULL count once per
batch and retains the running sum locally. Additions still visit
values in input order. Empty and all-NULL batches preserve state.
If the combined count can overflow, the original row loop keeps
the first overflowing row's partial state. Other input types keep
their existing updates. The [Mac profile](benches/reports/try-avg-1516-macos-profile.md)
records the per-value state work.

### Scalar approximate percentile preparation (#1516)

Read valid physical numeric literals without creating an empty input batch.
Computed or invalid arguments keep the existing extraction. The single result
uses the same quantile query and cast without building a result vector.

### Exact repeat reuse for small approximate-percentile windows (#1516)

The sliding Float64 scalar accumulator with physical literal
configuration retains up to five non-NULL input values in
their original order. A moving frame reuses a cached result
only when its complete ordered float bits match a frame that
was evaluated from a fresh summary. Otherwise it runs the same
summary over the new frame. Larger untracked frames retain the
executor's replay path. Configuration evaluation, rank rules,
compression and typed conversion are preserved.
The [Mac profile](benches/reports/percentile-1516-macos-profile.md)
records the repeated summary work and the lossy state counterexample.

### Compact approximate-percentile rank summaries in place (#1516)

The original backward rank walk writes surviving samples into the
already consumed suffix. The retained suffix moves to the start
in sorted order. Capacity is bounded by the previous vector's
geometric growth rule. Rank comparisons, ties, count, state and
returned percentiles retain the original logic. The
[Mac aggregate profile](benches/reports/percentile-1516-macos-aggregate-profile.md)
measured this compression phase before the change.

### Approximate percentile ranks

Spark APPROX_PERCENTILE and PERCENTILE_APPROX use a local Rust adaptation of
[QuantileSummaries from Spark 4.2.0](https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/QuantileSummaries.scala),
under Apache-2.0. The adapted source retains the following relevant Spark NOTICE:

```text
Apache Spark
Copyright 2014 and onwards The Apache Software Foundation.

This product includes software developed at
The Apache Software Foundation (http://www.apache.org/).
```

The aggregate retains Spark's buffered insertion, compression,
rank queries and partial-summary merges. Accuracy controls the relative rank
error, with a default of 10000. Numeric results retain their input type, and
scalar and array probabilities share the same summary. Compressed results can
change with input partitioning and order. Exact PERCENTILE, PERCENTILE_CONT and
MEDIAN, and native DataFusion approximate percentiles keep their implementations.

The resolver accepts a trusted file-provider adapter before opaque field renaming.
The host uses Core's explicit file metadata provider for direct Delta snapshots.
File-origin slots have separate resolver identities and stay hidden from both
forms of star expansion and metadata listings; user field metadata cannot mark a
slot as file origin. Scalar file-name resolution returns the one file source or
an empty string for nonfile sources, and rejects multiple file sources. Stored
`_metadata` fields and preceding SELECT aliases resolve before virtual fields.
Simple projections, aliases and CTEs retain hidden file slots for enclosing
expressions. The adapter survives timezone normalization, while metadata-command
host function restrictions remain in force. Native SQL registration is unchanged.

### STRING row parser construction (#1389)

Unformatted STRING conversions in SparkTimestamp LTZ/NTZ, SparkDateFormat and
the three interval UDFs reuse their existing Chumsky parsers within each array
invocation. Construction is lazy, so NULL-only/empty inputs build no unused
parser. Scalar calls retain their original single-value route. Input trimming,
grammar, Rich errors, timezone conversion, leap-second handling and CAST/TRY_CAST
modes are unchanged.

SparkDate remains byte-identical to the merged PR 1 source. Its exact ASCII DATE
fast route is unchanged, and other DATE strings retain their original per-row
parser construction. The measured DATE reuse route was omitted after its
execution regression. The DATE corpus and connected coverage remain in place.

The interval row factory feeds the same lexed tokens and byte spans through an
owning Chumsky Stream, avoiding a borrow of a row-local token vector. Its private
expression factory is used only by interval_literal. That factory retains the
same Expr, Query, DataType and TableRelation combinators while nested recursive()
constructors use weak references. Dropping the parser now releases its graph. The separate statement and schema parser factories are unchanged.
Decoded quoted interval literals still call their original scoped parser for
temporary text with a shorter lifetime. A test counts those residual calls.

The [committed input lists](vendor/sail/crates/sail-sql-analyzer/tests/fixtures/string-parser-1389-inputs.rs)
compare reused entry points and the
[frozen interval graph](vendor/sail/crates/sail-sql-analyzer/tests/fixtures/interval-parser-1389-original.rs)
on values, recursive ASTs, lexer/parser errors and source positions. Connected
[SQL and kernel tests](tests/parser_reuse.rs) compare against
[frozen unformatted conversion bodies](tests/fixtures/row-parser-1389-original.rs)
for all three string encodings, SQL dictionary inputs, NULL/empty/scalar/array
forms, both ANSI modes and CAST/TRY_CAST. Existing test outcomes and captures are
retained. No dependency fork or explicit-input-format parser changes.

### Numeric STRING interval operands (#1389, second round)

Runtime interval parsing first tries the existing `IntervalLiteral` grammar
with `NumberLiteral` as its value expression. The outer grammar still recognizes
quoted intervals. On an incomplete or rejected parse, the same tokens and spans
go through the original expression grammar with Rich diagnostics. Array calls
reuse both parsers lazily, and a decoded quoted layer can take the smaller
grammar before constructing the recursive expression graph. Unit precedence,
numeric tokens and AST-to-value conversion are shared. SQL statement grammar
and dependency forks are unchanged.

The analyzer's differential test compares AST values, byte spans and errors
against the original Rich parser over the committed interval corpus. The
existing row conversion tests cover values, NULLs, failures and executed types
through CAST and TRY_CAST in both ANSI modes.

### STRING interval lexer diagnostics (#1389, third round)

Both runtime interval lexer entry points first use the existing lexer with
`EmptyErr`. A complete lex supplies the same tokens and spans to the existing
interval grammars. A lexical failure runs the same lexer with Rich diagnostics
again. The batch path keeps both lexer instances lazy. Decoded quoted intervals
use the same rule in the scoped parser. Tests compare the original Rich results
and error chain and verify the diagnostic lexer stays idle on valid inputs.

### Direct numeric STRING interval units (#1389)

The batch interval parser scans complete numeric unit strings, including
simple single-quoted strings, without allocating a token stream or syntax
tree. Quoted input still enters the decoded string's scoped parser, which
can use the same scanner for runtime numeric units. Single standard units
use the existing standard conversions. The general parser and the direct
scanner share checked multi-unit accumulation and the existing precision
and family selection rules. Rejected syntax or arithmetic falls through
to the general parser for its original outcome.
The [Mac profile](benches/reports/interval-1389-macos-profile.md) identifies
the replaced lexer and grammar work.

### Unpadded STRING DATE casts (#1389, second round)

Unformatted Spark DATE casts accept a complete four-digit ASCII year with a
one-digit month or day through Arrow's existing DATE32 parser. The byte
check requires two hyphens and a complete numeric input before Arrow sees
it. This keeps Arrow's compact dates and partial-prefix acceptance outside
the Spark route. Calendar validation remains in Arrow. Signed, partial and
other date forms use the existing Sail parser.

The DATE differential tests compare valid dates, NULL handling and malformed
inputs against the original parser. The connected tests exercise both ANSI
modes and CAST and TRY_CAST.

### Direct numeric STRING DATE fields (#1389)

For a complete four-digit ASCII year with a one- or two-digit
month and day, the Spark DATE conversion validates digits while
extracting the fields. It uses Chrono for the calendar check
and Arrow for the Date32 day conversion. The original path
handles all other strings, including invalid dates and malformed
forms. The [Mac profile](benches/reports/date-cast-1389-macos-profile.md)
measured the repeated guarded dispatch. The differential checks
both field widths and calendar boundaries against Arrow and
retains the existing parser, error and NULL fixture checks.

### Preallocated Utf8View DATE collection (#1389)

Unformatted Utf8View DATE casts reserve the Date32 output for
the input array length. Each row uses the same scalar parser
and the first strict failure still ends conversion. The
[Mac profile](benches/reports/date-cast-1389-macos-profile.md)
isolated collection overhead for the unpadded string array.
An array differential uses the committed date captures to
compare values, NULLs, executed Date32 type and error text.

### Reuse repeated unpadded DATE values within a Utf8View batch (#1389)

The [SF1 attribution](benches/reports/second-round-1389-date-fallback.md)
found that 98.96% of replayed rows repeated an eight-byte date already seen
in its slot. The unformatted Utf8View cast keeps sixteen successful parses
for the current batch. A hit compares the whole input string. Every miss
uses the original parser, including invalid values and strict failures.

### Whole-second strings in DATE_FORMAT (#1389, second round)

DATE_FORMAT reuses the existing whole-second timestamp parser for complete
ASCII strings of the form `YYYY-MM-DD HH:mm:ss`. It sends the parsed
datetime through the same session timezone conversion as the Sail parser.
The calendar and clock checks use Chrono in both paths. Fractions, explicit
zones, other spellings and leap seconds remain on the original parser.
The formatter and the typed timestamp input paths use the existing code.

The runtime test checks route selection, negative epochs, exact microseconds,
offsets, leap seconds and invalid inputs. The frozen DATE_FORMAT differential
tests compare UTC and DST-zone output on supported string layouts and SQL
inputs.

### Fixed UTC formatting for STRING DATE_FORMAT (#1389)

The scalar pattern `yyyy/MM/dd HH:mm` in UTC writes string-array
results directly into Arrow's Utf8 builder after the existing
timestamp parser. This skips the repeated zone lookup, generic
field traversal and intermediate row strings measured in the
[Mac profile](benches/reports/date-format-1389-macos-profile.md).
The route preserves the same year-of-era conversion and NULLs.
Other patterns, zones, input types and arrays whose output could
overflow Utf8 offsets retain the existing formatter. The
differential uses the committed timestamp inputs across all
three supported string array layouts.

### Ordinary UTC localization for STRING TIMESTAMP LTZ (#1389)

An ordinary whole-second STRING that passes the existing calendar
and clock validation can convert directly to microseconds when
the LTZ session zone is `UTC`. This removes the repeated UTC
zone lookup and general localization work measured in the
[Mac profile](benches/reports/timestamp-ltz-1389-macos-profile.md).
Other zones, NTZ and the grammar fallback continue through their
existing conversion. The committed timestamp corpus compares
values and failures against the original parser.

### Ordinary STRING timestamp casts (#1389)

SparkTimestamp LTZ/NTZ uses Chrono calendar and clock validation directly for
exact ASCII `YYYY-MM-DD HH:MM:SS` input. The same existing localization applies
the session timezone, including DST gap/overlap behavior, or NTZ wall-clock
semantics. Invalid fields and every other spelling retain the existing parser
and its errors, including fractions, explicit zones and leap seconds. Formatted
input and STRING date_format are unchanged. The
[additional differential inputs](vendor/sail/crates/sail-function/tests/fixtures/timestamp-cast-1389-inputs.json)
compare with the original normalized parser and frozen conversion bodies in
direct and connected CAST/TRY_CAST cases across both ANSI modes.

### Statement parser success path (#1390)

`parse_statements` first runs the existing default lexer and statement grammar
with Chumsky 0.12.0's `EmptyErr`. Only a complete, error-free result uses this
route. Any rejection reruns the original `parse!` macro with `Rich`, including
its lexer, byte spans and error conversion. `parse_one_statement` retains its
cardinality checks and unsupported-command diagnostics. Read-only admission,
metadata dispatch and the separate type, object-name and row-value parsers are
unchanged. Both statement factories share the existing whitespace and semicolon
sequence. No dependency or grammar-rule changes are included.

The grammar creates errors to reject input or attach labels; it does not inspect
their contents or recover from them. `EmptyErr` lets the locked Chumsky input
implementation skip Rich alternative-error comparison and merging. The
[additional inputs](vendor/sail/crates/sail-sql-analyzer/tests/fixtures/statement-parser-1390-inputs.rs)
provide 100 controls for lexer/parser rejection, multi-statement and empty input,
nested comments, quoted strings and identifiers, reserved ANSI keywords,
metadata forms and unsupported commands. New unit tests compare the original
Rich path with the public entry points on full AST Debug, error variants,
Display, Debug and source chains, and read-only admission. A test-only counter
verifies success and fallback routing. The existing #1379 planning manifest
supplies the 309 statement texts for the separate replay. Existing tests and
fixtures are unchanged. Validation results and timings are recorded separately.

The diagnostic-free statement factory uses `recursive()` weak backedges and the
existing scoped expression factory. Its strong ownership forms no cycle, so the
scoped graph can be released after either success or rejection. Sharing the
expression factory adds separate top-level Query, TableRelation and DataType
constructor graphs; it copies no parsing rules. The Rich fallback retains the
original `Recursive::declare` factory and its inherited strong-reference cycles.
Parser construction still runs for each call, and rejected input pays for the
failed diagnostic-free attempt before the Rich fallback. No construction savings
or measured performance result is claimed here.

### Standalone integer expressions in statements (#1390)

The diagnostic-free statement parser recognizes an unsigned ASCII
integer token before an expression delimiter without entering the
precedence parser. The number keeps its exact text and source span.
Other token sequences use the existing expression grammar. The public
statement parser still reruns the original Rich grammar on a rejection.
The [grammar attribution](benches/reports/planning-1390-macos-integer-grammar-attribution.md)
records the IN and CASE paths.

### Wide scan rename projection (#1390)

For scans with at least 64 uniquely named fields, a single table qualifier
and no functional dependencies, the rename projection takes its output
fields from the input by position. It keeps the same alias expressions
and validates the new names with DataFusion. The regular projection
constructor still handles other schemas. The
[planning report](benches/reports/planning-1390-round2-wide-resolution.md)
records the scan alias cost and matched comparison.

Runtime metadata alignment rebuilds the schema directly for an ordered
root projection of wide scan renames. It copies the scanned fields by
ordinal and uses the actual output aliases and qualifiers. The ordinary
metadata walk still handles filters, alias metadata, constraints and
other plans. The [planner profile](benches/reports/planning-1390-round3-planner-split.md)
measured the repeated schema work in this step.

### SPLIT with one ASCII delimiter (#1413)

A nonnull scalar pattern consisting of one literal ASCII graphic or space
uses string splitting and appends borrowed substrings directly to the list
builder. Positive limits keep the unsplit remainder in the last field.
Zero and negative limits retain all fields, including trailing empty fields.
Other patterns, including per-row patterns, keep the existing regex
route. Storage handling and downcast errors remain the same. The
[differential test](tests/regex_operands/split_literal_delimiter.rs) compares the old regex
path with the public query path in both ANSI modes.

### Integer literals in padding and OVERLAY (#1413)

With Utf8 text operands, a nonnull INT literal for an LPAD or RPAD width
is widened to BIGINT before choosing the DataFusion signature. OVERLAY
does the same for its integer literal positions and keeps the existing
omitted-length handling. An exact signature accepts the Utf8 columns
without converting them to Utf8View. Other argument types retain their
existing coercion. The [differential test](tests/string_numeric_operands/padding_and_overlay.rs)
exercises the previous view signature against the Utf8 signature.

### Short literal regular expressions (#1413)

REGEXP, REGEXP_LIKE and RLIKE use the native contains-shaped LIKE
expression for a Utf8 value and a nonempty ASCII alphanumeric literal
of at most 32 bytes. Such a pattern is a case-sensitive substring in
both engines. The original regex expression handles all other inputs.
The [differential test](tests/regex_operands/literal_matches.rs) evaluates
the previous scalar regex path against the public functions.

### YEAR from Date32 epoch days (#1413)

The YEAR array implementation gets the calendar date directly from
the stored days since the Unix epoch. It keeps the previous Arrow
conversion for dates outside Chrono's range and for scalar arguments.
The [differential test](tests/date_boundaries/year_from_epoch_days.rs)
compares both ANSI modes at the calendar and Date32 storage limits.

### ILIKE with a literal ASCII prefix (#1413)

For a Utf8 column and up to 32 ASCII letters or digits followed by
`%`, ILIKE uses the native case-insensitive predicate on ASCII
batches. Unicode batches still lowercase the column and match the
lowercase prefix with the case-sensitive predicate. The general path
handles other patterns, storage types and explicit escapes. The
[differential test](tests/ilike/literal_prefix.rs) compares both paths
in both ANSI modes.

### LIKE with a literal ASCII prefix (#1413)

The LIKE adapter passes a Utf8 scalar pattern directly to Arrow when
it has up to 32 ASCII letters or digits followed by `%`, the source
is Utf8 and the escape is the default backslash. Those bytes need
neither escape rewriting nor a storage conversion. The adapter still
participates in Spark's local evaluation of expressions containing LIKE.
The [differential test](tests/like_escapes/literal_prefix.rs) compares
against the previous preparation path and checks local errors.

### Logarithm input validity (#1413)

LN, LOG, LOG10, LOG2 and LOG1P use the original greater-than-zero
comparison over Double columns and share the input value buffer.
The comparison masks invalid values before calling the existing
logarithm kernel. LOG1P applies the mask after adding one. Other
argument expressions retain the original CASE.
The [differential test](tests/floating_extrema/logarithm_domain.rs)
compares exact Float64 bits, NULLs and result fields in both ANSI modes.

### MEDIAN and PERCENTILE batch counts (#1413)

An unweighted Double batch checks its total nonnull count once
before adding values to the same frequency map. A total that would
overflow uses the original per-row path so the accumulator keeps the
same successful updates before the error. Weighted input and window
retractions continue through their existing paths.

### UNBASE64 decoding buffer (#1413)

UNBASE64 reuses one output buffer for an array batch. It uses the
same Base64 engine and filters nonalphabet bytes after a decode
failure as before. Scalar decoding, output types and error messages
retain their existing behavior.

### Pending set operations during logical resolution (#1390)

The resolver snapshots the DataFusion session after it finds a pending set
operation. Queries without a pending set keep the existing plan and set
lowering skips its snapshot. If a set is present, the existing lowering uses a
snapshot of the session with its query execution start time cleared, including
for sets inside subqueries. The [planning report](benches/reports/planning-1390-round2-logical.md)
records the cost of the previous eager snapshot.

### AES scalar and column arguments (#1405)

The local Sail AES functions evaluate inputs, keys, modes, padding, IVs and
associated data for each row. Scalar arguments apply to every row and a call
with all scalar arguments retains its scalar result. NULL arguments propagate.
The tolerant forms return NULL for the failing row and preserve valid neighbors.

ECB uses the RustCrypto AES block cipher and PKCS padding. Its ciphertext has
no IV prefix, matching Spark. Earlier Sail code treated ECB as CBC. CBC and GCM
still use the locked RustCrypto implementations and prepend their IVs. Decryption
checks that the IV bytes are present before splitting the input. The four
functions still produce binary values.

Read ciphertext written by the old ECB spelling by specifying CBC, which is
the wire format that implementation emitted. For Spark's ECB format, decryption
ignores nonnull associated data as Spark does.
Spark rejects empty or whitespace-padded explicit mode names. DAR retains the
earlier mode trimming and empty-string GCM default for literals and columns.

The [Spark 4.2.0 capture](tests/fixtures/aes-column-arguments/spark-results.jsonl)
includes deterministic ciphertexts, random-IV round trips, invalid inputs and
both ANSI modes. Spark supplies `try_aes_decrypt`. The DAR-only
`try_aes_encrypt` uses Spark's encryption output for valid rows and NULL for
the rows where the strict Spark encryption call fails.

### Batch-local XPath compilation (#1407)

The Sail list and typed XPath functions lazily compile each distinct nonempty
path once per Arrow batch. Each row still parses its own XML and creates its
own execution context. Skipped rows compile nothing. Invalid XML is still
reported before an invalid XPath on that row. A compiled program is released
after its last use in the batch, so single-use paths do not accumulate.
Repeated paths with overlapping uses retain their programs until those uses
finish. The [XPath differential tests](tests/xpath_batch_reuse.rs) address both ANSI
modes, literal and varying paths, conversion limits, NULLs, and errors.

### Direct string aggregation (#1408)

The Spark planner uses DataFusion's direct string accumulator for Utf8
LISTAGG and STRING_AGG with a nonnull Utf8 literal delimiter. The plain
aggregate uses it without DISTINCT or aggregate-local ordering. The window
aliases use it on ordered bounded ROWS frames that end at the current row.
DataFusion concatenates the nonnull strings directly and the final cast
returns Utf8. A Utf8View literal shares delimiter bytes when the executor
expands the literal over a batch. Other argument forms, binary values, and other window frames
use the original list-based lowering. The array_join scalar function is
separate from the window alias.

### Sliding BIGINT extrema by key (#1408)

MAX_BY and MIN_BY use a queue of candidates in sliding windows when both
the value and key are BIGINT. Strictly better keys make older, worse
candidates unnecessary. Equal keys keep their arrival order, and a NULL
value can win on a nonnull key. Retraction removes candidates whose rows
have left the frame. Ordinary aggregates and other types use the original
accumulator.

### Direct Float64 percentile counts (#1408)

Numeric percentiles with Float64 input and implicit unit frequency use the
typed batch directly. Count updates, retraction and interpolation stay
shared with the original path. Other input types and explicit frequencies
continue through the original cast and frequency validation.

### Retraction for COUNT_MIN_SKETCH (#1408)

The window accumulator subtracts each departing non-NULL value from the
same hash buckets and total that insertion increments. Dimensions, seed,
hashing, merge behavior and serialization stay shared with the ordinary
aggregate. A moving frame retains its sketch instead of building and
populating a new one for each row.

### Retraction for primitive MODE values (#1408)

The primitive MODE accumulator decrements the frequency of each departing
nonnull value and removes entries when their counts reach zero. The
existing evaluation and tie rules still select the result. Float and
string windows retain their original replay paths.

### Shared HISTOGRAM_NUMERIC output fields (#1408)

The histogram accumulator reuses the list item and struct fields from
its prepared return type when its center type matches the actual input.
If a physical rewrite retains a different return type, the accumulator
builds the original fields for the new input. The bin calculation,
trims, seeded tie choices and output casts are unchanged.

### Literal zones in CONVERT_TIMEZONE (#1409)

CONVERT_TIMEZONE retains its lazy argument evaluation. After NULL
checks, a pair of literal zone strings passes one value per zone to
the converter. It resolves both strings once for active timestamps,
with the original source-before-target error order.

### Constant offsets in timestamp conversion (#1409)

When both resolved zones have a constant offset, the converter can use
the offset difference on timestamps safely within Chrono's range. Equal
zero-offset zones can share the input microsecond array. Ranges near
Chrono's limits and named zones retain the original calendar conversion.
Argument evaluation and timestamp unit scaling stay in their existing paths.

### Default UNIX_TIMESTAMP parsing in UTC (#1409)

UNIX_TIMESTAMP and TO_UNIX_TIMESTAMP reuse the checked whole-second
parser for year 1 through 9999 with the omitted pattern in UTC. Other
input forms, explicit patterns and other zones use the original
format parser and localization. Invalid inputs retain the ANSI behavior.

### Default FROM_UNIXTIME display zone (#1409)

The default second-resolution format resolves a valid array time zone once
per batch and uses it to produce the original local clock fields. The default
pattern has no zone fields. Custom patterns, scalar inputs and unresolved
zones retain the general formatter.

The default array formatter writes the local calendar fields directly into
the Utf8 builder. The original String formatter handles batches whose
possible output exceeds the Utf8 offset limit, preserving the order of
timestamp validation and array construction.

### Whole-second TIME strings (#1409)

TIME, TO_TIME and TRY_TO_TIME reuse Arrow's checked parser for whole-second
clock strings in the default format. The existing Chrono parser still
handles other layouts, leap seconds and failures. Explicit patterns and
nonstring casts keep their existing dispatch.

### Literal minute and second in MAKE_TIME (#1409)

MAKE_TIME prepares one microsecond contribution when the minute and second
are valid scalars of the coerced types. It checks each nonnull hour with
the original hour validator. Invalid literals and column arguments keep
the existing row validation order.

### Typed BIGINT list extrema (#1410)

ARRAY_MIN and ARRAY_MAX reuse DataFusion's typed buffer implementation for
nonempty BIGINT list arrays. The original accumulator reads each child's
offset range even under a NULL parent. A temporary list shares those
ranges and child values with the input and carries no parent bitmap.
Other types, scalar values and empty arrays use the original accumulator.

### Direct BIGINT ARRAYS_OVERLAP (#1410)

Matching List or LargeList BIGINT columns use typed child values and
offsets for three-valued membership. After Spark resolves the expression,
projection preparation uses the kernel directly when both columns
trace to a stored table. The kernel reads parent validity, empty ranges
and child validity. Computed columns keep the operand preparation and
CASE gates, including their original failure behavior. Other expressions,
storage pairs and element conversions keep their original lowering.
The result-field declaration stays in place in each path.

### Positive literal BIGINT array lookup (#1410)

ELEMENT_AT and TRY_ELEMENT_AT look up a positive INT literal in a BIGINT
List or LargeList column in one pass through offsets and child values.
Strict lookup returns a prefix and the original bounds error at the first
out-of-bounds row. The [resolver](vendor/sail/crates/sail-plan/src/function/scalar/collection.rs)
accepts INT array indexes and widens TINYINT and SMALLINT to INT.
BIGINT, untyped NULL and non-integer indexes fail during resolution.
A typed NULL INT index remains valid. Map keys follow their own lookup rules.

The [general array lookup](vendor/sail/crates/sail-plan/src/function/scalar/collection/array_element_at.rs)
uses the existing DataFusion selection and error prefix hooks in staging.
It reads each array and index once and gathers the selected values with
Arrow `take`. Keep this local adapter when refreshing Sail. The
[CONCAT cases](docs/decisions/2076-concat-join.md#when-a-literal-null-can-replace-the-call)
distinguish constant array failures, skipped lookups and SQL `raise_error`.
The [local array CONCAT adapter](vendor/sail/crates/sail-plan/src/expression_errors/local_concat.rs)
uses the shared evaluator when checking `VALUES` and keeps skipped
lookups out of subsequent constant folding. Keep it with the planning
adapter when refreshing Sail. The planner propagates empty inputs
through scalar subqueries before checking constant lookups.
The [array fixtures](tests/array_access/element_at_ansi.rs)
cover type rejection and the [execution tests](tests/concat_execution.rs)
cover reachability.

### Inner-array validity in FLATTEN (#1410)

FLATTEN checks the inner list validity bitmap for canonical nested BIGINT
List and LargeList columns. For stored columns, a batch with valid visible
inner lists goes directly to native offset projection, which carries the
outer validity bitmap. The original CASE selects rows when a visible
inner list is NULL. Derived columns and other shapes keep their original
evaluation, including the generic membership probe where used.

### Flat FLOAT buffers in VECTOR_INNER_PRODUCT (#1410)

VECTOR_INNER_PRODUCT uses list offsets to read FLOAT child buffers when
neither buffer contains NULLs. It retains the Spark-order dot product and
checks parent validity and dimensions before reading a row. Child buffers
with NULLs retain the per-row slices and validity checks.

### Whole-batch INT SEQUENCE endpoints (#1410)

The lazy INT SEQUENCE evaluator borrows full-batch INT captures and
checks each result for logical NULLs before evaluating the next
endpoint. The original selection resumes at the first NULL endpoint,
with earlier values already computed. Other endpoint types, reachable
failures and compacted rows keep the original evaluation and generator.

### Literal second-position BIGINT array insert (#1516)

For BIGINT List columns and a BIGINT value column, ARRAY_INSERT at
literal position 2 copies the first element, inserts the new value
and copies the suffix directly on the interior insertion branch.
The original CASE still selects the value expression and handles
NULL parents, empty arrays and appends.

### Offset predicate for literal second-position ARRAY_INSERT (#1516)

The existing direct interior path tests BIGINT List offsets for
a length greater than one. It carries the parent validity bitmap
into the Boolean predicate. The original CASE preserves NULL,
empty and append branches and the evaluation of the value.
Other argument shapes keep the original length expression.
The [Mac profile](benches/reports/array-insert-1516-macos-profile.md)
records the intermediate ARRAY_LENGTH cost.

### Positive scalar coordinates in SLICE (#1410)

SLICE can pass positive scalar bounds to native slicing for List and
LargeList columns when the inclusive end fits INT. Both paths use the
same native slicing and restore the original element field. Other
coordinates and storage retain Spark's existing row preparation.

### Default INT ranges in SEQUENCE (#1410)

SEQUENCE validates and stores output offsets directly for two nonnull
INT argument arrays, then uses checked range lengths to emit INT values.
The original generator handles explicit steps, NULL inputs and all other
types. Argument evaluation, size limits and the list element field stay
in their existing paths.

### List offsets in INLINE_OUTER (#1411)

INLINE_OUTER compares adjacent offsets for emptiness on List and
LargeList columns. This preserves the NULL predicate for NULL parents.
The existing selection and unnest preserve empty and NULL arrays and
project their STRUCT fields. Other inputs use native emptiness.

### Validated UTF-8 buffers in DECODE (#1411)

DECODE can share contiguous binary buffers for a scalar UTF-8 charset
when NULL slots already have empty byte ranges and Arrow validates the
bytes and offsets. Arrow can rebuild valid
visible rows when the surrounding bytes prevent buffer sharing. A
malformed visible value uses the original decoder and Spark error.
Other charsets, scalar input and binary views use their existing paths.

### Contiguous UTF-8 buffers in ENCODE (#1411)

ENCODE shares string buffers for scalar UTF-8 with contiguous offsets and
empty NULL byte ranges. The result keeps its Binary or LargeBinary width.
Other charsets, scalar values, views and nonempty NULL byte ranges use the
existing per-row encoder.

### Boolean masks for simple WHEN (#1411)

A single Boolean column guard and BIGINT column result without ELSE
use the native searched CASE mask. The output keeps its nullable BIGINT
type. Conditions or results resolved as expressions and additional arms
keep the Spark searched CASE planning path.

### Native filter for a plain COUNT_IF column (#1411)

A plain Boolean column in COUNT_IF becomes the predicate of a native
filtered count. The filter counts true rows and skips false and NULL
rows. The existing COUNT_IF plan handles other arguments and modifiers,
and the original admission checks run before choosing either shape.

### Reuse the NANVL left buffer when no values need replacement (#1411)

Spark NANVL can return a DOUBLE input buffer directly when its visible
values contain no NaNs and its NULL slots already have zeroed storage.
Both arguments are still evaluated. Other inputs retain the native
NANVL kernel, including its widths, values and error behavior.

### Direct single-column BIGINT STACK (#1411)

STACK with one output column and supplied BIGINT values unnests the list
built by SparkArray directly. Its pre-expansion declaration retains the
original STRUCT type. Expansion emits the nullable `col0` field and
retains row order and NULL padding. Other STACK shapes
retain the existing zip and inline projection.

### Native searched CASE with a widening BIGINT ELSE (#1411)

A single Boolean column guard with a BIGINT column result and an
INTEGER column widened to BIGINT in ELSE uses native searched CASE.
The widening expression and its result annotation are retained. Other
explicit ELSE shapes use the existing Spark searched CASE path.

### Direct UInt64 bits for BIGINT unsigned right shift (#1412)

SHIFTRIGHTUNSIGNED and its operator alias use an unsigned view of
a plain BIGINT column for the existing shift and final cast. The
signed minimum still follows the original ABS error path. Other
operands retain the signed-to-unsigned CASE and DECIMAL conversion.

### One remainder for positive BIGINT PMOD divisors (#1412)

Two BIGINT arrays use one remainder and adjust negative results when
every visible divisor is positive. The Arrow kernel retains combined
validity. Other inputs use the original Spark PMOD kernel, including
zero and negative divisors and the existing ANSI behavior.

### Reuse Decimal128 values when narrowing precision (#1412)

A same-scale array cast can share its values and validity when every
stored value fits the narrower precision. Otherwise it uses the
original Arrow cast with the existing ANSI and TRY policies.

### Batch checked arithmetic for integer TRY operations (#1412)

TRY_ADD, TRY_SUBTRACT and TRY_MULTIPLY can return Arrow's checked
result for a batch of same-width signed integers. A failed batch
uses the original per-row kernel so overflow nulls only the
affected values. The ANSI operators use the existing error path.

### Skip arithmetic NULL guards for infallible scan operands (#1412)

A projection over stored columns can add, subtract, multiply or divide
directly when its only conversions are the proven widening integer,
DOUBLE or DECIMAL casts. Column lineage must reach a table scan without
a logical view definition. Computed inputs and other conversions retain
their original arithmetic NULL guards.

### Vector negation of ANSI BIGINT arrays (#1412)

An ANSI BIGINT array without the signed minimum uses Arrow's wrapping
negation with its original validity mask. Arrays with the minimum in
any slot, scalar operands and other types use the existing checked
or wrapping Spark kernel for their mode.

### Bounded integer TRY_SUM batches (#1412)

The Spark aggregate reduces an INT-range BIGINT batch with Arrow
when the existing sum has headroom for every prefix. The locked
`SparkTrySum` accumulator still owns overflow, partial state and
merge behavior. Batches without a running sum, wider inputs, batches
near overflow and noninteger results use its existing update path. Window TRY_SUM continues
to use its existing accumulator directly.

### Inline ASCII view prefixes (#1388)

SUBSTRING at position 1 can build inline view results directly
when every requested prefix fits in the inline representation
and its bytes are ASCII. Scalar calls, longer or multibyte
prefixes, other positions and storage types retain their existing
kernels. Argument preparation and NULL short-circuiting stay in
the existing planner and evaluation paths.

### STR_TO_MAP literal delimiter reuse (#1414)

STR_TO_MAP borrows the already-compiled scalar key/value delimiter
inside the row loop. A delimiter column is still parsed at the row
where it is read.

### Literal THETA_UNION sketch size (#1414)

THETA_UNION validates an in-range literal `lgNomEntries` once and
passes it to the shared sketch union loop. Column, NULL and invalid
values use the original row evaluation, which checks the size only
for a non-NULL pair of sketches.

### Literal HLL_UNION configuration flag (#1414)

HLL_UNION uses a non-NULL literal `allowDifferentLgConfigK` directly
in the shared union loop. The default is false. Column and NULL flags
use the existing row evaluation. Each pair still checks its own sketch
configuration and is merged by the same sketch code.

### Literal MAKE_TIMESTAMP date and time fields (#1414)

The six-argument timestamp constructor prepares the first timestamp and
valid day range once when only the day varies. It uses the existing
calendar and clock validation to prepare the first day. Invalid settings,
NULL literals and other argument shapes use the existing evaluation.
MAKE_TIMESTAMP, its LTZ and NTZ variants, and their TRY variants share
this constructor.

### Literal MONTHS_BETWEEN rounding option (#1414)

The round-off kernel reads a literal Boolean directly for a double
column. It uses the same rounding and NULL handling as the column
option path and retains the original result length.

### Literal TIMEDIFF end timestamp (#1414)

The timestamp-difference kernel keeps a literal end timestamp as a
single local-time value when the start is a microsecond timestamp column.
Both paths use the same local difference calculation. Invalid units,
other timestamp types and column end arguments use the original path.

The shared arithmetic is inlined to avoid a call for each non-NULL row
in the two-column path. [Measured attribution](benches/reports/functions-1515-attribution.md) (#1515).

### Literal MAKE_INTERVAL and TRY_MAKE_INTERVAL fields (#1414)

With a year column and six valid literal fields, the constructor
prepares the fixed day and time parts once. The row loop keeps the
existing checked year-to-month calculation. Out-of-range fixed parts,
NULL literals and other shapes use the original evaluation to preserve
which error occurs first.

### Literal DOUBLE BROUND scale (#1414)

BROUND computes the factor once for a literal scale and a nonempty
double column. It uses the same rounding calculation as the scale
column path. Other argument types and shapes use the original adapter.

### Literal TIME_DIFF end time (#1414)

With a literal unit and end time, TIME_DIFF applies the existing
subtraction and division to the start column without expanding the end.
Other argument shapes use the existing evaluation.

### Literal MAKE_YM_INTERVAL months (#1414)

For a nonempty year column and a literal integer month, the constructor
uses the same checked arithmetic without expanding the month. The
existing adapter handles all other argument types and shapes.

### Literal TRY_AES ECB key and mode (#1414)

Three-argument TRY_AES_ENCRYPT and TRY_AES_DECRYPT prepare an ECB
cipher once for a binary column and valid literal key and mode. Each
row uses the same block operations, padding and NULL-on-error policy.
Other arguments and the non-TRY functions use the existing evaluation.

### Regression window frames (#1512)

The seven affected Spark regression windows use DataFusion's existing frame
rebuild path when the lower bound moves. Rebuilding accumulates the frame's
rows in order and avoids rounding from subtracting outgoing values.
REGR_R2 windows check independent variance before dependent variance.
The ordinary aggregate now uses the same rule (#1898). REGR_AVGX and
REGR_COUNT keep their existing accumulator behavior. [Attribution](benches/reports/regression-windows-1512-attribution.md).

### Plain literal REGEXP_REPLACE (#1516)

For a string column, a nonempty literal pattern, a literal replacement
without group references or escapes, and position 1, Spark prepares
the pattern once per live batch and searches without capture groups.
The search retains empty matches after nonempty matches and preserves
the source's Arrow string type. The empty pattern, the exact nonword
boundary pattern and other argument shapes use the original kernel.
Native DataFusion SQL keeps its own function and registration.

### Time zone conversion at Chrono's range limits (#1513)

Sail retains Chrono's calendar conversion for representable dates and uses
offset arithmetic on microseconds when projecting a local date would panic.
The Spark time zone functions also recover the rows that previously panicked
when Arrow subtracted an offset or could not tag a recovered instant. Arrow
still casts the other rows, including historical range failures. The changes
apply to Spark's time zone functions and its DATE-and-TIME timestamp
constructors. [Inventory and references](benches/reports/time-zone-range-1513-attribution.md).

### Literal zero-offset CONVERT_TIMEZONE in Spark plans (#1409)

The planner marks identical valid zero-offset zone literals for
CONVERT_TIMEZONE. For microsecond timestamps, the lazy expression evaluates
the timestamp lambda and returns its coerced value. The logical call stays
distinct for grouping and alias resolution, and empty batches keep the
short-circuit. Other types and zones use the original conversion path.
FROM_UTC_TIMESTAMP and TO_UTC_TIMESTAMP use the tagged timestamp casts
introduced by #1513 to preserve the boundary results and executed types.

### UTC TIMESTAMP to TIMESTAMP_NTZ arrays (#1409)

When the Spark session zone is UTC, the TIMESTAMP-to-TIMESTAMP_NTZ function
shares the microsecond values and validity bitmap with an untagged array.
The UTC offset is zero across the full BIGINT timestamp range. Scalars and
other session zones keep the existing conversion. The
[literal conversion profile](benches/reports/time-conversions-1409-macos-literal-profile.md)
locates the per-row conversion inside the timestamp lambda.

### Los Angeles offset reuse within a batch (#1409)

The scalar time zone adapter resolves one offset when a UTC/Los Angeles
batch fits a single certified span. For local wall clocks the span excludes
the regions where offsets can skip or repeat. The checked calendar path
handles mixed spans, the omitted margins and other zones.

The UTC boundary seconds come from the pinned chrono-tz 0.10.4 generated
America/Los_Angeles table (IANA 2025b). The optimization checks the IANA
version and uses only intervals with both endpoints in the table. The
dependency, its existing APIs and its data remain unchanged.
[Attribution](benches/reports/time-conversions-1409-macos-calendar-profile.md).

### Fixed-offset array addition inside the calendar margin (#1409)

The singleton fixed-offset branch uses an infallible array addition when
all stored microsecond values fit the existing calendar margin. This
shares the null bitmap and avoids collecting a fallible result per row.
Batches outside the guard use the same checked calendar iterator.
[Attribution](benches/reports/time-conversions-1409-macos-calendar-profile.md).

### Existing BIGINT child validity in INLINE (#1411)

INLINE over List or LargeList columns can reuse a BIGINT STRUCT child
when its validity already covers the parent STRUCT's NULLs. Projection
keeps the same list offsets and element fields. Extra parent NULLs and
other inputs use the existing validity union, and UNNEST still handles
row expansion.

The DataFusion physical-plan fork handles one depth-one List<BIGINT> UNNEST
directly when every row occupies one child position and the remaining
columns are BIGINT. It uses the input null mask to filter inner rows or
mask output values for outer rows. Other shapes use DataFusion's general
expansion. The #1411 macOS profile attributes length calculation, child
flattening and repeated-column selection in the general route.

For INLINE_OUTER over a List or LargeList column, Sail's field projection
marks empty list parents as NULL by combining offset differences with
the original validity. An already nonempty layout keeps its existing
parent bitmap. The general CASE selection remains for other expressions
and representations. The #1411 macOS profile attributes this selection
and its emptiness predicate separately from unnesting.

NANVL checks the contiguous DOUBLE values for NaNs in blocks, then
checks only NULL indices for the old kernel's positive-zero storage
requirement. The result-buffer guard accepts the same inputs. The
native fallback and eager evaluation of both arguments remain.
The #1411 macOS profile measures the guard separately from arguments.

NANVL can defer a replacement of the form DOUBLE column plus DOUBLE literal
when it reads the same column as the left argument. The existing buffer
guard can return the left result before addition. Other batches do the
same borrowed DOUBLE addition and use DataFusion's NANVL kernel. Other
expressions keep eager replacement evaluation, including casts that fail.

The contiguous UTF-8 buffer check shared by Spark ENCODE and DECODE
compares offsets at the ends of each run of NULL rows. Monotone
offsets give the same result as checking each NULL slot. Sliced
validity and either offset width use the same guard. Hidden NULL
bytes, other charsets and invalid UTF-8 still use the existing
validation and conversion paths.

Checked and TRY integer operators can evaluate proven stored operands
and their infallible widening casts on the full batch. The arithmetic
kernel combines operand validity and preserves overflow behavior.
Other operands retain first-NULL selection so a NULL left input can
mask a fallible right expression. The #1412 macOS profile attributes
input filtering and result scatter in that selection.

For equal-length arrays of one signed integer width, checked and TRY
arithmetic collect wrapping results and an overflow flag. The existing
checked path handles any flagged batch, preserving ANSI errors and
TRY NULLs. Other inputs retain the existing path. The #1412 macOS
profile measures the checked kernel after accounting for selection.

### Direct conversion of a widened integer divisor (#1412)

BIGINT division over a plain INT divisor column widened to BIGINT
can use the original INT column. In ANSI mode its conversion to
DOUBLE is exact. In non-ANSI mode the zero guard also works directly
on INT. The #1412 Mac profile recorded the extra BIGINT cast, and
other divisors keep their original planning paths.

### LIKE selection for a plain literal prefix (#1413)

An ASCII alphanumeric literal prefix followed by one wildcard over
a Utf8 column can accept the original array validity in Arrow's
LIKE kernel. The scalar evaluator uses its existing right-operand
safety check before bypassing the first-NULL batch filter and scatter.
Pattern initialization and the original conditional path remain for
other arguments. The #1413 macOS profile measures both selection stages.

### TO_NUMBER and TRY_TO_NUMBER literal formats (#1414)

The macOS profile found that each spelling copies a literal format into
one million Utf8 slots in 123 calls. The parser reads the first entry.
For nonempty value arrays, the adapter supplies a single format entry
when the original broadcast fits its Utf8 offsets. Oversized, NULL and
nonliteral formats and empty inputs follow the original path.

### PARSE_URL and TRY_PARSE_URL literal parts (#1414)

In the macOS profile, both URL functions broadcast one literal part to
one million Utf8 entries in 123 calls. For a nonempty Utf8 URL array
and fitting literal part, the two-argument evaluator borrows the part
for each URL. The strict and tolerant error handlers each retain their
original behavior. Oversized parts, other input types and the query-key
form go through the original adapter.

### WIDTH_BUCKET literal bounds and count (#1414)

The macOS profile measured argument preparation at about 8% of the
WIDTH_BUCKET adapter. The Spark workspace selects a local copy of
datafusion-spark 56.1.0 from its published archive. With a Float64
array and suitable literal bounds and count, the kernel computes the
bucket width, direction and upper bucket number once per batch. The
original array adapter handles other types, degenerate widths and counts
outside the guarded range.

### JSON_TUPLE literal field names (#1691)

The JSON_TUPLE implementation in
`vendor/dependencies/datafusion-spark/src/function/json/json_tuple.rs`
comes from the published datafusion-spark 56.1.0 crate. For a JSON column
with literal field names it now keeps one string per field for the batch.
The existing conversion still validates the lengths of array arguments.
Parsing, result field names, nullability and string conversion use the
original kernel.

### Finishing a default second-precision timestamp string (#168)

The vendored Sail formatter in `sail-function/src/scalar/datetime/spark_date_format.rs`
writes each default-format timestamp directly into the Arrow string builder.
At #1649 the compiler selected a variable-length append to finish those rows.
The formatter now passes a zero-sized suffix whose string is always empty.
This gives Arrow a dedicated instance of the same append operation for the
bytes already written. The #168 closing comparison covers FROM_UNIXTIME in
both ANSI modes, its native reference and the other timestamp controls.

### FROM_XML schema literal (#1691)

In `vendor/sail/crates/sail-function/src/scalar/xml/from_xml.rs`,
`SparkFromXml::invoke_with_args` supplies the literal schema once for a
nonempty batch. The existing XML kernel reads only element zero of the schema
array. The XML input and optional map retain their existing expansion rules.
The source is Sail v0.7.1. No dependency version changed.

### Map generator entry projection (#1692)

In Sail v0.7.1's `sail-plan/src/resolver/tree/explode.rs`, map EXPLODE and
POSEXPLODE resolve the projected struct fields from the MAP_ENTRIES expression
that supplies the list. This keeps the projection valid when the expression
renames the Arrow map's children. The list and INLINE planners keep their
existing return types.

### Spark MAP_ENTRIES field names (#1692)

Sail v0.7.1's `sail-function/src/scalar/map/map_entries.rs` exposes map
entries as a list of structs. The local adapter names those struct fields
`key` and `value` in its declared and executed types. Noncanonical field
names require a new struct wrapper around the existing child arrays. Map
offsets, validity, child types and field nullability are preserved.

### Native MAP list broadcast (#1693)

The local `datafusion-functions-nested` 56.0.0 fork changes
`src/map.rs::make_map_batch`. The published crate archive has SHA-256
`4d9d0f96a05df677b91a49eb41c29605bae6e63e56889b07deab2b7aba77032e`.
Mixed scalar and array calls now broadcast the complete scalar list,
including its validity. A constant NULL key list produces a typed NULL map.
The existing batch code still validates keys and constructs entries.

### SF1 CONCAT view capacity (#1388, second Mac round)

In Sail 0.7.1's local Spark CONCAT adapter, a non-null view fits inline or
in a single backing buffer. For two equally sized non-null view arrays and
one non-null literal separator, the largest possible row length times the
row count gives a conservative bound on total Utf8 bytes. If that bound
does not prove the existing limit, the adapter checks every encoded view
length as before, including the encoded lengths of NULL slots.

### Positive literal SUBSTR and SUBSTRING on Utf8 arrays (#1388)

Sail's Spark substring adapter delegates an offset Utf8 array with a positive
literal start and nonnegative literal count to the existing native substring
kernel. Both use the same character bounds for these arguments. It casts the
view result back to the declared Utf8 representation. Other string storage
types, negative positions or lengths, and row-dependent bounds retain their
existing paths.

### Trailing BIGINT windows for MAX_BY and MIN_BY (#1414)

Sail's window planner selects a frame evaluator for two BIGINT columns in an
ordered, unfiltered ROWS frame from a finite PRECEDING bound to CURRENT ROW.
The evaluator reads the entering value and key directly from the input arrays.
It uses the same candidate queue and tie order as the sliding accumulator.
The length of the current frame determines which queue positions have expired.
The aggregate planner handles the other shapes.

### Fully valid selected INT endpoints (#1410)

After a NULL endpoint narrows the active rows, Sail's INT SEQUENCE adapter
keeps the current selection when the next endpoint has a valid INT for every
selected row. It still evaluates each endpoint only on the rows that reached
it. A later NULL uses the original selection and take logic.

### Counting visible inner-list validity for FLATTEN (#1410)

Sail's nullable-inner-list guard counts valid bits in each visible range
directly on the child bitmap. It includes the bitmap's starting offset when
the child is sliced. Parent NULLs still hide an inner NULL, and any visible
inner NULL still uses the original fallback.

### Direct Utf8 output for successful UNBASE64 rows (#1413)

Sail's UNBASE64 adapter appends successfully decoded Utf8 values to the
final Binary array and shares the input validity. If decoding any row
fails or an offset does not fit, it discards the partial array and uses
the existing decoder on the original input. The permissive character
filter, error order and other input types follow their original paths.

### Grouping-set input presence (#1413)

Sail uses a private presence aggregate for mixed grouping sets without a
visible aggregate or HAVING. It marks each group when a valid input first
reaches it and skips later updates once every current group is present.
A synthesized empty group stays absent. Partial states merge by positive
count, including after partial emission. Other queries keep the existing
hidden count and the post-aggregate filter.

### Checked clock fields in default TIME parsing (#1409)

TIME, TO_TIME and TRY_TO_TIME decode an eight-byte HH:MM:SS value directly
when all fields are ASCII digits in the ordinary clock ranges. Other input
uses the existing Arrow and Chrono parsers, including leap seconds, fractions,
alternate clock formats and invalid values.

## Decimal ROUND with a scalar scale (#1412)

In `vendor/sail/crates/sail-function/src/scalar/math/spark_decimal_round.rs`,
the Sail wrapper computes the power of ten and HALF_UP threshold once per
Decimal128 array when the nonnegative scalar target equals the output scale
and is below the input scale. It preserves the existing result precision,
scale and validity. The generic round kernel handles the other shapes.

## BIGINT column complement (#1412)

Sail lowers unary `~` to negation followed by subtraction. In
`sail-plan/src/function/scalar/math.rs`, the projection rewrite uses
`-1 - value` only if the BIGINT operand can be traced to a table
scan. The result fits across the full signed domain. A derived
scalar or other expression retains the original negation and subtraction.

## Sparse NULL offsets in UTF-8 ENCODE and DECODE (#1411)

In Sail's `sail-function/src/scalar/string/spark_encode_decode.rs`, the
shared contiguous-buffer check visits NULL positions in logical validity
words when at most one eighth of the input is NULL. Adjacent byte offsets
must agree at each NULL. Denser arrays keep the NULL-run endpoint check.
The charset conversion, validation and row-decoder fallback are unchanged.

### Preserve timestamp row positions for valid literal zone pairs (#1409)

The classic lazy converter can keep a nullable microsecond NTZ argument in
its original row positions when both zones are distinct, valid string
literals. It still evaluates each argument in order and gathers each lambda
capture with the original Arrow take. The existing singleton
converter returns the result with the timestamp validity. Dynamic and invalid
zones, empty input and other timestamp units keep the selected-row evaluator.

### Reuse verified singleton output bounds for UTC tagging (#1409)

A fixed-offset batch inside the two-day Chrono margin has in-range shifted
values. A successful Los Angeles transition-span shift establishes the range
of its valid values. Before reusing that guarantee, the converter checks any
stored values under NULLs. The ordinary UTC tag, strict conversion and range
repair paths still handle all batches without a complete guarantee.

### Check outer list emptiness in offset blocks (#1411)

INLINE_OUTER spends about 0.34 ns per input row looking for an empty list before projection. Compare adjacent offsets in blocks and use the original mask builder to combine empty-list and parent validity. The [native macOS attribution](benches/reports/second-round-1411-group-a.md) names the scan.

### Required fields from plain generators (#1803)

In Sail v0.7.1's `sail-plan/src/resolver/tree/explode.rs`, the generator
rewriter now retains the required fields of the input collection after
UNNEST. Its shared native schema allows padding between independent lists.
A plain Spark generator expands one list or map and supplies a position
for each emitted entry. The rewriter uses the existing SparkKnownNotNull
expression for a required output that UNNEST declared nullable. The
reference covers required and optional elements, map values, and struct
fields in both ANSI modes, including the outer forms.

### Nested fields from nullable INLINE elements (#1803)

Sail v0.7.1's `sail-function/src/scalar/array_struct_field.rs` projects
each struct child before unnesting it. Spark makes the nested fields
of that child nullable when the list can contain a NULL struct. The
INLINE projection now declares that type and applies it to the returned
Arrow array. This includes struct fields, list elements and map values.
Map keys and the physical fields of Arrow extension types retain their
storage requirements. The resolver selects this generator behavior for
both direct columns and expressions. Ordinary array field selection
continues to use the general projection.

### Required fields of the VARIANT_EXPLODE table function (#1803)

In Sail v0.7.1's `sail-plan/src/resolver/query/read.rs`, the table function
now marks each emitted position and VARIANT value as required. An entry
containing JSON null still holds a valid VARIANT. The projection preserves
its Arrow storage metadata. The Spark capture checks object, array, empty,
scalar and SQL NULL inputs in both ANSI modes, alongside the outer form.

### Subquery-free Spark analyzer inputs (#1390)

In Sail 0.7.1, the local correlated-subquery analyzer can return a plan of
projections, filters, aggregates, relation aliases and table scans after one
borrowed traversal. DataFusion visits expression subqueries as separate
logical nodes. Encountering one, another node kind or a traversal error
selects the existing rewrites for EXISTS bindings and scalar subqueries.

### Ordered scan rename projection schema

The DataFusion optimizer constructs the output schema directly for a wide
ordered rename of a scan when each alias names a unique qualified input column,
the aliases carry no metadata, and the input has no functional dependencies.
It retains the Arrow fields, their metadata and the input schema metadata.
Other projections use the existing constructor. The
[wide planning attribution](benches/reports/third-round-1390-current-phases.md)
names this optimizer rule. The
[differential test](tests/projection_column_lookup.rs) compares its output schema
with the existing constructor for ordered, reversed and metadata-bearing aliases.

### Ordered scan rename type coercion

The DataFusion type coercion analyzer checks once for a wide ordered rename
at the root of the plan. An eligible projection contains qualified column
aliases over an unfiltered scan. The existing analyzer validates the scan,
and the ordered rename helper rebuilds the output schema. The same output
coercion still runs. Other plans use the existing traversal.

The [first comparison](benches/reports/third-round-1390-wide-alias-type-coercion.md)
records the gain for the 400-column projection and the CASE slowdown from
a guard in the shared analyzer. The check now sits outside the per-node
traversal. The [differential](tests/wide_alias_type_coercion.rs) checks the
complete projection schema and the coercion of scan filters and arithmetic
expressions.

### Ordered scan rename physical expressions

The Sail planner hands a verified wide ordered scan rename to its existing
physical extension planner after logical optimization. The extension uses
the verified scan ordinals and alias names to construct the same DataFusion
projection. The default physical planner still plans the scan, validates the
projection and runs the physical optimizers. The existing path handles other
projections.

The [planning attribution](benches/reports/third-round-1390-current-phases.md)
records the extra cost of projection expression construction for the 400-column
Spark statement. The focused test in
[vendor/sail/crates/sail-plan/src/physical_plan/ordered_scan_rename.rs](vendor/sail/crates/sail-plan/src/physical_plan/ordered_scan_rename.rs)
compares the physical plan, exact Arrow schema and rows with the default
planner. It also checks that reversed column order retains the existing path.

### Simplification of ordered scan renames

The DataFusion expression simplifier reuses the ordered scan rename check.
A verified wide projection of qualified column aliases has no constant or
algebraic expression to simplify. The optimizer still visits its scan and
uses the existing expression simplifier for all other projections.

The [planning attribution](benches/reports/third-round-1390-current-phases.md)
records the additional simplification cost for the 400-column Spark statement.
The [differential](tests/wide_scan_alias_simplification.rs) compares each alias
with the ordinary narrow projection path and verifies that a mixed projection
still simplifies its computed expression.

### Prefix check for bare identifier projections

The Sail single-statement parser uses the restricted grammar from the
[held identifier projection comparison](https://github.com/mag1cfrog/delta-arrow-reader/pull/1846)
for complete projections of bare identifiers from one table. The eligibility
check reads the prefix in order. It rejects CASE at the first expression and
stops after the table name for a query with a WHERE clause. The lexer and
restricted statement parser still validate every admitted input. Everything
outside that shape runs the existing statement and diagnostic parser.

The Spark frontend uses the same single-statement entry. The focused parser
test compares complete ASTs and spans with the general parser for admitted
statements, CASE, IN lists, and diagnostic cases.

### Skip empty projection filter mapping

The DataFusion physical-plan fork returns an empty filter description for the
projection's sole child when the parent supplies no filter. The projector
constructs each output field from its projection alias. Without a parent
filter there is no alias to resolve or predicate to rewrite. The optimizer
still visits the child in both phases. With a parent predicate the original
reverse alias mapping and filter remapper run.

The 400-column phase accounting reports both visits to this path. The focused
test covers an empty filter list and remapping a predicate on one of the
projection aliases in both phases.

### Select the DOUBLE zero NULLIF kernel during planning

Spark NULLIF can choose Sail's existing zero-validity kernel when the left
argument is a DOUBLE column and the right is a DOUBLE literal of either signed
zero. The existing simplifier preserves the expression's output name. The
kernel keeps the bits of surviving input values. The ordinary Spark NULLIF
kernel still handles other arguments, including nonzero literals and computed
expressions. The focused differential uses the committed DOUBLE corpus in
both ANSI modes.

The first pair slowed all six all-NULL controls. Keep the same two-argument
conditional evaluation for the selected DOUBLE NULLIF. The physical
evaluator can use its original all-NULL exit, and partially NULL batches
still use the complete array. Only the kernel invoked after that evaluation
changes. It uses Sail's existing zero-validity kernel and ignores the
already-verified zero literal. Spark NULLIFZERO keeps its implementation.

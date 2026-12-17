# 2076. Plan Spark behavior per query and extend execution only where needed

Decision for [#2076](https://github.com/mag1cfrog/delta-arrow-reader/issues/2076).
[#2071](https://github.com/mag1cfrog/delta-arrow-reader/issues/2071) tracks the
later migration and enforcement.

**Plan each Spark query in a local copy of the host session state.**
Delegate ordinary plans to DataFusion. Preserve Spark distinctions
before a generic rewrite can lose them. Use a Spark expression or plan node
only for cases the native operator cannot represent.

Start with the [computed CONCAT join example](2076-concat-join.md)
for #2077. It shows where the first physical rule sees a correctly bound
key and which private helpers to move when extracting the planner.

## Follow a query on staging

**Session setup.** The host supplies the runtime, configuration, catalogs
and registered providers. Call [`configure_spark_sql`](../../src/lib.rs)
once on its builder. It installs [`SparkExpressionPlanner`](../../src/ordered.rs),
which delegates to `SparkQueryPlanner`, and appends the four analyzer rules
below.

**Resolution.** `plan_query` expands explicit variables, accepts one
read-only statement and normalizes the session zone. [Statement planning](../../src/statement_planning.rs)
resolves against the registry. The provider supplies storage and
[file metadata](../../src/file_metadata.rs).

**Query state.** `SparkSqlQuery::create_physical_plan` sets the query clock,
`SparkSqlExpressionSemantics` and the current `PreserveAggregateStatisticsSchema`
override (#1970) in its own state. [Scan rename merging](../../src/scan_rename_projections.rs)
requires the expected rule set. Otherwise pass the original plan through.

**Analysis.** The analyzer rules run in this relative order.

1. [`PrepareSparkExpressions`](../../vendor/sail/crates/sail-plan/src/expression_errors.rs)
   handles expression rewrites, reachable errors and result declarations.
   It can visit native plans too. Gate new Spark behavior on the query marker.
2. [`LowerSparkCorrelatedSubqueries`](../../vendor/sail/crates/sail-plan/src/correlated_subquery.rs)
   rewrites supported correlations while the outer bindings are available.
3. [`PreserveSparkLikeErrors`](../../vendor/sail/crates/sail-plan/src/like_errors.rs)
   checks foldable LIKE patterns after pruning unreachable work. An empty
   provider alone does not make a pattern unreachable.
4. [`CaptureSparkInputSortBoundaries`](../../vendor/sail/crates/sail-plan/src/projection_row_errors.rs)
   records original input sorts before common subexpression elimination
   can introduce shared projections.

The last three rules skip unmarked queries. A native `SessionContext::sql`
call must keep its behavior even during a Spark query on the same session.
Keep query options off the shared session and avoid global UDF registration.
When the host supplies its own rules, test the fallback with those rules
still installed.

**Logical optimization.** The [query-local scan adapter](../../src/ordered/scan.rs)
keeps conditional CONCAT operands above the scan. Exact providers can
still prune partitions for `concat('x', CAST(p AS STRING))`. The [scan rules](2076-concat-join.md#how-validation-catches-missed-calls)
explain which prefixes are safe. The physical planner restores the
underlying sources after optimization.

Install [`UnwrapSessionZoneRelabel`](../../vendor/sail/crates/sail-plan/src/relabel_pushdown.rs)
after `push_down_filter` in the default optimizer so pruning can see the
source column. This precedes rules appended with `with_optimizer_rule`.
Leave an optimizer supplied via `with_optimizer_rules` or an existing state
intact. Only capture scan rename rules when both analyzer and optimizer
were defaults.

**Physical planning.** After logical optimization, the host planner checks
where [computed CONCAT calls](2076-concat-join.md#follow-a-key-through-the-planner)
will run. It projects window, sort and partition inputs when needed and
binds computed calls before the first physical rule and after each
`ProjectionPushdown`, which can replace columns with expressions.

[`SparkQueryPlanner`](../../vendor/sail/crates/sail-plan/src/physical_plan/mod.rs)
lowers Spark runtime expressions, identifies projections that must deliver
rows before an error, then lowers eligible signed RANGE windows. It drops
declaration inputs and prepares Spark result fields. `DefaultPhysicalPlanner`
calls `SparkExtensionPlanner` for recognized nodes, including projection
boundaries, windows, partition IDs, monotonic IDs, sort and distribution
requirements. Bind seeded RAND streams on the physical plan and restore
the query's output names by position. Check the finished plan for computed
CONCAT calls that bypassed the rule or appeared during host optimization.

**Sail refreshes.** Keep `src/`, `tests/`, `spark-expressions/` and the local
planner work listed above. That includes the modified resolver, function
builders and physical extensions under `vendor/sail/crates/sail-plan/src/`.
A directory
name does not establish ownership. Check [provenance](../../source-provenance.json)
and [UPSTREAM.md](../../UPSTREAM.md) per file. Refresh only verified unchanged
sources under #2017 and #2019. Review adapted files individually and retain
attribution.

## Selected rows and errors

[Function adapters](2075-function-adapters.md#evaluation-rules) declare types,
folding permissions and argument dependencies. The analyzer decides which
constants are reachable (#1976 through #1979). The physical expression
chooses rows for each argument (#1965 through #1969). For example, Spark
4.2.0 and staging both return `[0, 50]` for `IF(x = 0, 0, 100 DIV x)` on
`[0, 2]` in either ANSI mode. Evaluating the division eagerly can fail.
A volatile argument used twice by NULLIF must be evaluated once and saved.

Stock `PhysicalExpr::evaluate_selection` can skip rows. Its `Result<ColumnarValue>`
cannot carry both earlier successes and a failure. Staging adds hooks such
as `evaluate_rows_until_error`, `requires_row_ordered_errors` and
`ProjectionExec::with_row_error_prefix` to shared traits and operators.
Replace those hooks together along one working path.

1. **Localize the failure (#1972).** Use public parsers for strict string
   conversions from Utf8, LargeUtf8 and Utf8View. Preserve valid NULLs,
   the typed output before the first failure and the original error.
   A safe cast turns bad input into NULL and loses the distinction.
   Never retry a failed batch to find the row.
2. **Map it back to the input (#1973).** Give opted-in expressions a private
   result with a `ColumnarValue` and an optional `(row_index, DataFusionError)`.
   For a failure at row `r`, the value covers `[0, r)` in the current input
   batch. Keep scalars scalar where possible. Retain typed NULLs for skipped
   positions in an array. An opaque callback with no location returns its
   error immediately. Never split and rerun it.
3. **Deliver the rows once (#1974).** Follow the optimized producer's bound
   output slots through aliases and shared expressions. Bind by ordinal
   and schema, never by display name alone. Preserve field metadata and
   original input sorts. A materializing sort blocks admission
   across it. Use a `UserDefinedLogicalNodeCore` and the existing extension
   planner to build a Spark `ExecutionPlan` for the admitted projection.
   Ordinary projections stay on `ProjectionExec`.

For example, select rows `[0, 2, 3, 4]` from `["7", "skip", "11", "bad", "9"]`.
The third selected value fails. Its compact index is 2, but its input row is
3, measured from the start of this batch even for a sliced array. Return
`[7, NULL, 11]` and save that error. Each subsequent output expression can
only shorten the successful prefix. If it fails at row 1, truncate earlier
columns to one row and use that error. Expression order breaks ties.

Emit a nonempty prefix to the consumer. If the consumer fails earlier or
stops reading, dropping the stream discards the pending failure. Otherwise
return the same owned error on the next poll, then end without polling the
input again. A row-zero failure has an empty typed prefix and emits only
the error. Completed batches stay delivered. Restart row indices for each
new batch and never replay a volatile child.

**What the [stock probe](README.md#reproduce-the-stock-api-checks) proves.**
A strict cast skipped invalid unselected rows. Selecting a bad row yielded
only an error. A one-batch `RecordBatchStreamAdapter` using one cast per
selected row delivered the prefix and visited only `[0, 2, 3]`, including
when dropped after the prefix. This establishes the stream behavior. It
does not establish vectorized performance or optimizer safety.

**Next experiment.** Feed a shared cast alias to two consumers through a
rebuilt projection on stock DataFusion. Count a volatile child separately,
verify error identity, then split the input before the failure and repeat
with an input sort, a filter and early cancellation. Confirm the optimizer
cannot merge away the boundary and still prunes unrelated columns.
Port the [transport tests](../../tests/projection_row_prefix_transport.rs)
off the patched traits before removing them. Keep the SQL cases for
[shared outputs](../../tests/slice_shared_projection_errors_920.rs),
[earlier failures](../../tests/slice_row_error_prefix.rs) and
[sort boundaries](../../tests/slice_input_sort_boundary.rs).

## Explicit NULL in a RANGE frame

Run this in both ANSI modes. Spark 4.2.0 and staging returned the same
BIGINT counts for keys `[NULL, 1, 2]`. Column `n` was `[1, 0, 0]` and `u`
was `[3, 2, 1]`.

```sql
SELECT k,
       count(*) OVER (ORDER BY k ASC NULLS FIRST
         RANGE BETWEEN CURRENT ROW AND CAST(NULL AS INT) FOLLOWING) AS n,
       count(*) OVER (ORDER BY k ASC NULLS FIRST
         RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS u
FROM VALUES (CAST(NULL AS INT)), (1), (2) AS t(k)
ORDER BY k NULLS FIRST
```

The explicit offset gives a NULL comparison target. With NULLs first,
only the NULL peer is in the first frame. An unbounded end includes the
rest of the partition. Stock DataFusion treats
`WindowFrameBound::Following(ScalarValue::Int32(None))` as unbounded.
This is a representation mismatch. The probe alone gives no reason to
classify it as a DataFusion bug.

1. **Capture it during resolution (#1954).** [The resolver](../../vendor/sail/crates/sail-plan/src/resolver/expression/window.rs)
   currently builds patched `PrecedingNullOffset` and `FollowingNullOffset`
   variants. Before constructing a native frame, keep an engine frame
   specification that distinguishes current row, unbounded, finite and
   explicit NULL. Keep direction, source type, typed expression and sort
   options. A native NULL sentinel would lose information at this point.
2. **Preserve it through optimization.** Build an extension at logical
   window assembly for affected expressions. Expose partition and order
   keys, arguments and child plans to rewrites. Preserve output positions,
   aliases, schema and the frame on rebuild. Render the typed SQL and
   reject serialization that loses the distinction. The existing
   [signed window pass](../../vendor/sail/crates/sail-plan/src/physical_plan/signed_range_window.rs)
   runs after optimization and explicitly excludes NULL offsets.
3. **Compare in the window evaluator.** Use `SparkExtensionPlanner` to
   request the correct partitioning and ordering, then compare the target
   using direction, NULL placement and peer equality. Keep native windows
   on the default path wherever they match. Reject unsupported combinations
   explicitly. Start with the three rows above, then replay the 582 cases
   in [null_range_frames](../../tests/null_range_frames.rs) (291 per ANSI
   mode, batch sizes 1 and 32). Keep typed rendering and native unbounded
   controls.

Keep each additional difference independently testable.

| Issues | Where the decision belongs |
| --- | --- |
| #1955, #1956 | Compute signed PRECEDING negation at source width before coercion. Raise ANSI overflow when the comparison is needed. Preserve wrapping where required, including Date32 day arithmetic in both modes. A wrapped target can invalidate reversal and early pruning. |
| #1957, #1958 | Treat signed zeros as peers and ignore NaN payloads for ordering. Widen decimal comparison targets when a 39th digit is needed. Keep the result type intact. |
| #1959 | Validate every ordering key. Support admitted nested and multiple peer keys without relaxing finite-offset restrictions. |
| #1984, #1985 | Frame membership feeds the accumulator. Keep native sliding updates where retraction works. Rebuild only unsupported moving frames. Check the configured empty value, such as a non-null sketch, separately against stock execution. These cases can occur without a NULL bound. |
| #1986 | The stream owns fetch. Separate requested output from input needed to complete following rows and peers across batches. Stop once requested rows are complete. Test zero fetch, partition changes and errors past the limit on the native path first. |

Use [finite](../../tests/finite_range_frames.rs), [date](../../tests/date_range_frames.rs),
[floating](../../tests/floating_windows.rs) and [nested](../../tests/nested_range_frames.rs)
cases for membership. Check [empty sketches](../../tests/hll_empty.rs),
[aggregate results](../../tests/aggregate_window_results.rs),
[bounded output](../../tests/bounded_windows.rs) and
[completion](../../tests/linear_window_completion.rs) separately.
Move [native state tests](../../tests/native_window_frame_state.rs) off
vendored source before deleting it.

## Implementation order and controls

1. Continue independent fork removals and Sail comparisons. Prototype
   #1972 through #1974 early to check the public interfaces. Leave the
   broader migration in #2069 and #2071.
2. Preserve lambda bindings across rewrites (#1982, #1983). Coordinate
   folding with the function builders, then migrate selected arguments
   and their error transport together. Exercise [folding](../../tests/constant_folding_contract.rs)
   and [conditional expressions](../../tests/conditional_expressions/main.rs).
3. Move explicit NULL bounds before the other RANGE cases. Test sliding,
   empty and bounded behavior independently. Retire each override only
   after its last caller and tests have moved.

At each step run the [public API](../../tests/public_api.rs),
[concurrent native and Spark queries with host rules](../../tests/like_escapes.rs),
[correlated queries](../../tests/projected_outer_exists.rs),
[provider](../../tests/delta_provider.rs) and
[registered Delta](../../tests/real_delta_integration.rs) controls.
Check result fields, errors, filter and column pruning, and read-only
admission. A successful build alone cannot show any of these.

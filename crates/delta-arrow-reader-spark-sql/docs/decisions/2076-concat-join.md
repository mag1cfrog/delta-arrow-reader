# 2076. Bind computed CONCAT calls to the input that evaluates them

Keep CONCAT operands visible until DataFusion has assigned column positions.
Then use a physical expression to skip later operands on rows where a
previous operand was NULL. This fixes the capture error in
[#2077](https://github.com/mag1cfrog/delta-arrow-reader/issues/2077)
and works when another function surrounds CONCAT.

## Reproduction

With two target partitions, Spark 4.2.0 returns `('1:', 0, 1)` with ANSI
both on and off.

```sql
SELECT *
FROM VALUES ('1:', 0) AS l(k, pad)
JOIN (VALUES (1)) AS r(n)
  ON l.k = CONCAT(CAST(r.n AS STRING), ':')
```

Our Sail fork used to turn computed operands into lambdas to defer their
evaluation. The SQL above has no lambda, yet planning failed with
`lambda projection lost captured index 2`. Removing `pad` hid the failure.
Marking only the top-level CONCAT fixed this example but missed keys such
as `UPPER(CONCAT(CAST(r.n AS STRING), 'a'))`.

In DataFusion 56, `wrap_projection_for_join_if_necessary` projects the
computed key on its side of the join. The cast must read `n` at slot 0
of the right input. Slot 2 only exists after joining the rows.

| Location | Columns |
| --- | --- |
| Right input | `n` at 0 |
| Right projection | `n` at 0, computed key at 1 |
| Join before dropping the temporary key | `k` at 0, `pad` at 1, `n` at 2, key at 3 |

## Follow a key through the planner

1. The [registry](../../vendor/sail/crates/sail-plan/src/function/scalar/collection.rs)
   marks string and binary calls for ordered evaluation. It keeps the cast
   visible to DataFusion. The [kernel](../../vendor/sail/crates/sail-function/src/scalar/collection/spark_concat.rs)
   still chooses the output type and combines the values.
2. After logical optimization, [`SparkExpressionPlanner`](../../src/ordered.rs)
   visits the plan and its subqueries. It runs
   [`BindOrderedCalls`](../../src/ordered/physical.rs) before the host's
   physical rules and after each `ProjectionPushdown`. Only computed
   operands need binding. Native SQL delegates directly to Sail.
3. DataFusion assigns column positions. The rule walks each expression
   from the innermost call out. In this join, it binds the cast on the
   right input, where `n` is column 0.
4. [`ShortCircuitOnNullExpr`](../../spark-expressions/src/execution.rs)
   evaluates the first operand on the batch. Each NULL removes that row
   from the next argument. The kernel sees only rows where every argument has a
   value. The evaluator puts the results back in their original positions
   and fills skipped rows with NULL. Even a volatile operand runs only once
   per selected row.

Use [`SparkSqlQuery::create_physical_plan`](../../src/lib.rs) to execute
a resolved Spark query. Planning its public `logical_plan` field directly
bypasses the settings that enable binding. On a registered row with
`s = NULL` and `z = 0`, `concat(s, CAST(1/z AS STRING))` returns NULL.
Moving the division to the first argument raises an error in ANSI mode.

For a partially selected batch, a literal needs only the live row count.
A column needs only a new validity mask. More complex expressions share a
filtered batch until another operand removes rows. Skipped positions
remain NULL, so a change in the number of live rows is enough to invalidate
that batch.

The last argument can still eliminate rows. In `concat(v, upper(s))`,
8,192 views in `v` can share one 256 KiB string. If only one `s` is
non-NULL, the kernel needs just one copy. If none survive, the evaluator
returns a typed NULL array without calling the kernel. The
[execution tests](../../tests/concat_execution.rs) cover both cases.

An error on a known row shortens the input for all later arguments.
The [adapter test](../../src/ordered/tests.rs) skips row 1 after a NULL.
One cast fails at row 4. The next sees rows 0, 2 and 3 and fails on its
second input. The evaluator maps that failure to original row 2 and
returns rows 0 and 1, including the skipped NULL. The adapter keeps
the error from row 2. An error with no row index stops evaluation immediately.

DataFusion's `evaluate_selection` can return a scalar unchanged. Expanding
it across the original batch can overflow an Arrow offset. For example,
a 256 KiB suffix repeated 8,192 times needs 2^31 bytes. With one live
row, the evaluator expands the suffix to one value. If the selected rows
still exceed the 32-bit offset limit for a UTF-8 or binary scalar, the
evaluator returns an execution error.

## Which functions use the rule

Logical preparation, physical binding and validation all use
[`needs_ordered_binding`](../../src/ordered.rs). It selects the resolved
`SparkConcat` type with `has_ordered_evaluation()`. A host UDF named
`spark_concat` keeps its own behavior. SLICE uses a separate evaluator.

Before opting another function in, verify that any NULL makes the result
NULL, later operands can be skipped and the kernel can run on just the
rows where every argument has a value.

## Where to bind each expression

| Expression | How the planner keeps the right input |
| --- | --- |
| Projection, filter, computed equality key | Bind against the operator's input. Preserve projection metadata and delivery of successful rows before an error. |
| Hash or nested loop join predicate | Use the join filter's own schema and column indices. |
| Grouping key, aggregate argument, ordering or filter | Bind inside the aggregate. Its `FILTER` must be able to reject a row before the argument runs. |
| Window argument, sort or partition key | Project the entire scalar input below the operator and drop the temporary columns above it. Lifting only CONCAT could bypass a surrounding `CASE`. |

Windows can share a deterministic key. Generated column names skip names
already present in either schema. Volatile expressions stay separate.

## How validation catches missed calls

The [query-local table source](../../src/ordered/scan.rs) checks nested
calls too. A conditional operand must stay above the scan. Otherwise the
provider can evaluate it on a row where CONCAT would skip it. An inexact
provider can also cause a computed operand to run twice.

An exact filter can still prune partitions when a non-NULL literal
precedes a computation. For `concat('x', CAST(p AS STRING)) = 'x1'`, the
[partition test](../../tests/concat_execution.rs) checks that only the
file under `p=1` survives.

The planner restores the original sources before physical planning, even
if optimization removed every CONCAT. It rejects a scan that already
contains a conditional computation it cannot bind. Removing a predicate
at this stage could admit extra rows.

The first physical rule checks every expression root exposed by each
operator and verifies rebuilt operators. In DataFusion 56,
`OutputRequirementExec` also carries sort and distribution keys outside
those roots. The rule inspects those keys explicitly. A single input
partition can hide an error here because it needs no shuffle.

[`SparkSqlQuery::create_physical_plan`](../../src/lib.rs) checks the final
plan after host optimization and output renaming. A remaining computed
`SparkConcat` produces a planning error that identifies the operator. A
custom operator must expose its executable expressions for this check to
see them.

## Limits and tests

Logical optimization can still extract shared work. DataFusion can also
extract asynchronous operands before the host applies row selection.
A user lambda inside a CONCAT keeps its own scope.

Run the [planner checks](../../src/ordered/tests.rs), [join regressions](../../tests/concat_join_keys.rs)
and runtime suites from this crate.

```sh
RUST_MIN_STACK=33554432 cargo test --locked -p delta-arrow-reader-spark-sql \
  -p spark-expressions --lib --test concat_join_keys --test array_access \
  --test concat_execution --test concat_runtime_order --test nested_lambda_captures \
  --test slice_null_evaluation
```

## Moving the planner in #2071

Keep one [session entry point](../../src/lib.rs). Move the orchestration
in [`SparkQueryPlanner`](../../vendor/sail/crates/sail-plan/src/physical_plan/mod.rs)
to the engine. Sail can continue to parse and resolve SQL. During the move,
group the private helpers behind three operations.

- **Prepare the optimized plan.** Keep literal map access and UNPIVOT
  handling with expression lowering. Include `admit_prefix_producers`,
  `lower_signed_range_windows`, `drop_declaration_inputs` and
  `prepare_result_projection` in order. Keep the result metadata helpers
  private behind that operation. Retain the required-sort guard on
  round-robin repartitioning.
- **Provide the extension planner.** Return an `Arc<dyn ExtensionPlanner>`
  so callers can use `DefaultPhysicalPlanner::with_extension_planners`.
  Keep the concrete `SparkExtensionPlanner`, node downcasts and execution
  constructors together. These include the ordered scan rename path.
- **Finish execution planning.** Bind seeded RAND streams after physical
  optimization. Restore output names in `SparkSqlQuery` as today.

Retain the final check after all host rules. When adding an operator, test
both the supported expression and a deliberately unbound call. The
[stock API probe](README.md#reproduce-the-stock-api-checks) covers row
selection separately.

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

1. [Sail's registry](../../vendor/sail/crates/sail-plan/src/function/scalar/collection.rs)
   passes the arguments and schema to the [CONCAT resolver](../../spark-expressions/src/concat.rs).
   The resolver returns the same scalar function for every input type.
   It keeps the cast visible in the logical plan and drops inherited
   column metadata when a one-argument call simplifies to its input.
2. After logical optimization, [`SparkExpressionPlanner`](../../src/ordered.rs)
   visits the plan and its subqueries. For a computed call, it prepends
   [`BindOrderedCalls`](../../src/ordered/physical.rs) to the query's physical
   rules. Columns and literals alone have no work to skip. Native SQL
   delegates directly to Sail.
3. DataFusion assigns column positions. The rule walks each expression
   from the innermost call out. In this join, it binds the cast on the
   right input, where `n` is column 0.
4. [`ShortCircuitOnNullExpr`](../../spark-expressions/src/execution.rs)
   evaluates the first operand on the batch. Each NULL removes a row from
   the next operand's selection. The evaluator expands scalars on the
   selected rows, then scatters the values back to the original positions.
   The kernel receives NULLs in skipped positions. Even a volatile operand
   runs only once per selected row.

DataFusion's `evaluate_selection` can return a scalar unchanged. Expanding
it across the original batch can overflow an Arrow offset. For example,
a 256 KiB suffix repeated 8,192 times needs 2^31 bytes. With one live
row, the evaluator expands the suffix to one value. If the selected rows
still exceed the 32-bit offset limit for a UTF-8 or binary scalar, the
evaluator returns an execution error.

## When nested calls can be flattened

Preserve the point where binary values become strings. If `x` and `y`
hold the bytes `C3` and `A9`, the inner call in `concat(concat(x, y), 1)`
combines them into the UTF-8 encoding of `é`. Decoding each byte separately
would lose the character and change the join key. The [join tests](../../tests/concat_join_keys.rs)
cover numeric and string suffixes. The [metadata tests](../../tests/concat_metadata.rs)
check that compatible string calls still flatten.

## When a literal NULL can replace the call

For a row with `z = 0` in ANSI mode, `concat(1/z, NULL)` raises division
by zero. Reversing the arguments returns NULL. The optimizer must leave
the division in the first call for the physical expression to evaluate.
This also applies when the division is inside an array or nested array.

Constant expressions can fail during planning. Spark 4.2 evaluates a
fully constant array CONCAT from left to right. In
`concat(CAST(NULL AS ARRAY<INT>), array(CAST(1/0 AS INT)))` the division
is unreachable. Adding `array(z)` makes the call depend on a row, so Spark
folds the constant division separately and raises the error. The
[execution tests](../../tests/concat_execution.rs) check both cases.

The [Sail adapter](../../vendor/sail/crates/sail-plan/src/function/concat.rs)
keeps the [#883 contract](../../tests/constant_folding_contract.rs) for native
extensions that disable folding. When CONCAT contains a literal NULL and
such an extension, the optimizer can return NULL without evaluating any
operand. BIGINT array lookups and SLICE defer only their own evaluation.
For example, `concat(1/z, NULL, element_at(a, 1))` must raise division by
zero in ANSI mode when `z = 0`.

## Which functions use the rule

Logical preparation, physical binding and final validation share
[`short_circuits_on_any_null`](../../src/ordered.rs). Only the resolved
`SparkConcat` type opts in. A host UDF called `spark_concat` keeps its own
evaluation rules.

Before opting another function in, check that any NULL makes the result
NULL, later operands can be skipped, and the kernel accepts arrays with
NULLs at skipped positions. Check the order of failures across rows too.
The evaluator finishes each operand across all active rows before starting
the next one. A function that must report the earliest failing row needs
separate error handling.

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

DataFusion can copy a predicate into a scan and leave the full filter above
it. For example, the CSV provider reports inexact pushdown for
`concat(z + 1, 'x') = '2x'`. The planner removes the scan copy only when
the same nonvolatile predicate remains as a conjunct directly above the
scan and the provider confirms inexact pushdown. A scan with a row limit
or offset cannot use this rewrite. Independent scan predicates stay in
place. The planner rejects any computed CONCAT left in a scan before the
provider can consume it.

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

Constant folding and common subexpression elimination still run first.
A shared division can move into a projection below two filtered aggregates.
For example, register `masks(s STRING, z INT)` with rows `(NULL, 0)` and
`('a', 1)`. With ANSI on, Spark 4.2.0 returns `('k1.0', 1)` for this query.
Both the previous and current planners raise division by zero.

```sql
SELECT max(concat('k', CAST(1/z AS STRING))) FILTER (WHERE z > 0) AS hi,
       count(*) FILTER (WHERE concat(s, CAST(1/z AS STRING)) IS NOT NULL) AS n
FROM masks
```

Changing the second division to `2/z` keeps the expressions independent.
The [execution tests](../../tests/concat_execution.rs) use that control
to exercise both paths in the aggregate. Disabling shared expressions
globally would also suppress errors Spark raises for repeated divisions
in separate unfiltered CONCAT calls.

DataFusion may extract asynchronous operands before row selection.
User-written lambdas keep their own scope. In ANSI mode, Spark can raise
division by zero inside `TRANSFORM` where the local CONCAT skips that row.
Neither behavior is specific to join binding.

Run the [planner checks](../../src/ordered/tests.rs), [join regressions](../../tests/concat_join_keys.rs)
and runtime suites from this crate.

```sh
RUST_MIN_STACK=33554432 cargo test --locked -p delta-arrow-reader-spark-sql \
  -p spark-expressions --lib --test concat_join_keys \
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

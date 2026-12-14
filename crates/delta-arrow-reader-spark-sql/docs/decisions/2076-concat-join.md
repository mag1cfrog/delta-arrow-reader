# 2076. Bind a computed CONCAT key on the right side of a join

**Let DataFusion bind each computed CONCAT key on its own join input.**
The [host planner](../../src/concat_join.rs) keeps the operands visible
until DataFusion projects the key. A [physical rule](../../src/concat_join/physical.rs)
then replaces the call before other rules can move it. This preserves
left-to-right evaluation and avoids the capture failure in
[#2077](https://github.com/mag1cfrog/delta-arrow-reader/issues/2077).

## Reproduction

Use two target partitions and run with ANSI both off and on.

```sql
SELECT *
FROM VALUES ('1:', 0) AS l(k, pad)
JOIN (VALUES (1)) AS r(n)
  ON l.k = CONCAT(CAST(r.n AS STRING), ':')
```

| Query | Spark 4.2.0 | Staging at 1319a73d | Temporary physical expression |
| --- | --- | --- | --- |
| As written | `('1:', 0, 1)` | Planning failed at captured index 2 | `('1:', 0, 1)` |
| Change the left input to `VALUES ('1:') AS l(k)` | `('1:', 1)` | `('1:', 1)` | `('1:', 1)` |
| Keep `pad` and use `CONCAT(r.n, ':')` | `('1:', 0, 1)` | `('1:', 0, 1)` | `('1:', 0, 1)` |

Both modes gave the same outcomes. The executed fields on successful
queries were `k STRING`, `pad INT` when present and `n INT`, in that order.

## Why the timing matters

[Staging](../../vendor/sail/crates/sail-plan/src/function/scalar/collection.rs)
wraps each computed STRING or BINARY CONCAT argument in a lambda after
logical optimization. This lets [the runtime](../../vendor/sail/crates/sail-function/src/scalar/collection/spark_concat_runtime.rs)
skip later operands once a row becomes NULL. The failing query contains
no user lambda. With this rewrite enabled, the first physical optimizer
rule never saw a plan for the failing query. [Capture compaction](../../vendor/dependencies/datafusion-physical-expr/src/utils/mod.rs)
reported `lambda projection lost captured index 2`. The two controls did
reach the rule.

In DataFusion 56.0.0, look in `datafusion/src/physical_planner.rs` at the
`LogicalPlan::Join` arm. For a computed equality key,
`wrap_projection_for_join_if_necessary` introduces a projection on that
side. `create_project_physical_exec_with_props` binds the operands against
that input. The join consumes the projected key as a column. An
`ExtensionPlanner` alone cannot intercept an ordinary scalar expression
in that projection.

Bypassing `lower_runtime_concat` left a `ScalarFunctionExpr` in the first
physical plan. For the query above, the trace showed the following slots.

| Location | Columns |
| --- | --- |
| Input to the right projection | `n` at 0 (Int32) |
| Output of the right projection | `n` at 0, computed string key at 1 |
| Join before removal of the temporary key | `k` at 0, `pad` at 1, `n` at 2, key at 3 |

The cast must read slot 0 of the right input. Never use the position in
the joined row to bind that operand. The experiment did not establish
which rewrite first supplied the bad capture. Keep genuine lambda scope
work in #1982 and #1983.

## Follow a key through the planner

1. After logical optimization, `ConcatJoinKeyPlanner` looks for a resolved
   STRING or BINARY CONCAT at the root of either equality key. Both the
   check and the rewrite visit scalar subqueries. Simple column and literal
   arguments need no rewrite. The host treats opaque calls, including
   Sail's private metadata annotations, as computed expressions.
2. For eligible keys, `ConcatJoinKeyMarker` retains the original UDF and
   exposes its operands. The marker has a different Rust type, so Sail
   skips its lambda rewrite. Nested calls such as
   `CONCAT(UPPER(CONCAT(CAST(n AS STRING), 'a')), ':')` need markers on
   both calls. User lambdas keep their own scope.
3. The planner prepends `ReplaceConcatJoinKeyMarkers` to a copy of the
   host's current rule list for this query. DataFusion projects the key
   on its input. The rule replaces inner calls first so each outer call
   receives the rewritten children. A marker that reaches execution is
   an internal error.
4. `ShortCircuitConcatExpr` evaluates each operand once on rows that still
   need it. A NULL removes that row from subsequent evaluations. The saved
   values keep their original row positions for the existing CONCAT kernel.

Residual predicates, aggregate arguments and keys with async operands keep
their existing planning paths. Only a query with marked keys gets the rule.
The [host rule test](../../src/concat_join/tests.rs) inspects the physical
expressions before other rules run. The [join tests](../../tests/concat_join_keys.rs)
check both join orders, subqueries, masked errors and volatile operands.

## Original prototype

The following changes were temporary. Keep [the function registration](2075-function-adapters.md)
and logical simplification unchanged.

1. Leave the eligible `SparkConcat` call and ordinary children in place
   after logical optimization. Insert a `PhysicalOptimizerRule` first in
   the physical rule list via `configure_spark_sql`. Skip every unmarked
   query. Log the input to the rule with and without lambda generation.
2. Walk `ProjectionExec` expressions bottom up. Match the resolved
   `SparkConcat` UDF with `has_ordered_evaluation()`. Wrap it in a
   `PhysicalExpr` that exposes the original children, rebuilds them through
   `with_new_children` and delegates `return_field`. Retain aliases and use
   `ProjectionExec::try_new_with_schema_metadata` with schema checking on.
3. Start with every row active. Call `evaluate_selection` once per child
   on the surviving rows. Expand scalars to the input length and intersect
   the selection with each result's validity. Return typed NULLs if no rows
   remain. Pass the saved values, argument fields, result field, options
   and row count to the existing `SparkConcat` kernel. Never invoke a
   volatile child again to reconstruct a value.
4. Run all three queries with the staging planner. For the join test alone,
   clear the builder's query planner after configuration, retaining the
   analyzer and physical rule. DataFusion's default query planner also
   produced all six expected results. No private planner helper was
   needed for this join.

The prototype on the staging dependency graph passed all 11
[CONCAT tests](../../tests/concat_runtime_order.rs), 16 [LIKE and host
tests](../../tests/like_escapes.rs) and seven [public API tests](../../tests/public_api.rs).
These include STRING and BINARY, batch sizes 1 and 32, skipped errors,
seeded RAND, async operands, native queries in the same session and
host-supplied logical rules. In the counted three-row case, a volatile
second operand ran on the two non-NULL rows. With a leading NULL it ran
on zero rows. The wide test needed a larger test thread stack in the
unoptimized local build.

A separate build compiled the rule and expression against published
DataFusion 56.0.0. It omitted the local query marker and used the function
name in place of the Sail type check. This checks the public interfaces
only. The SQL runs above used the staging crates and the real Spark function.

```sh
RUST_MIN_STACK=33554432 cargo test --locked --lib --test concat_join_keys \
  --test concat_runtime_order --test like_escapes --test public_api
```

This command runs the current implementation and the controls. The
[stock API probe](README.md#reproduce-the-stock-api-checks) checks selection
separately.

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

When extending the rewrite, verify that DataFusion creates a projection
the first rule can reach. A filter, residual join predicate or aggregate
argument may live on another operator. If the projection cannot survive
to the first rule, consider a logical extension with its own input schema
and the existing extension planner.

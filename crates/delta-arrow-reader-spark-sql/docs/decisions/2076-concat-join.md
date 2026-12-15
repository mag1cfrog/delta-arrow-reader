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
   The [Sail adapter](../../vendor/sail/crates/sail-plan/src/function/concat.rs)
   identifies registered extensions that disable folding. The resolver
   uses one UDF type for all input types. It keeps the cast visible and
   drops inherited column metadata when a call simplifies to its input.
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

A CTE can hide work behind a column. Suppose `masks(s STRING, z INT)`
contains `(NULL, 0)` and `('a', 1)`.

```sql
WITH t AS (SELECT s, 1/z AS x FROM masks)
SELECT concat(s, x) FROM t
```

The first pass sees two columns. When DataFusion combines the projections,
it replaces `x` with `1/z`. The next binding pass puts that division behind
the NULL check on `s`. The query returns NULL and `a1.0` in both ANSI modes.
The planner recognizes the rule by its Rust type. The final check still
rejects an unbound call introduced by a later host rule.

Use [`SparkSqlQuery::create_physical_plan`](../../src/lib.rs) to execute
a resolved Spark query. Planning its public `logical_plan` field directly
bypasses the query settings that enable binding. For example, with
`s = NULL` and `z = 0` in ANSI mode, `concat(s, 1/z)` returns NULL through
the Spark planner. Direct planning can evaluate the division and fail.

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

## When nested calls can be flattened

Preserve the point where binary values become strings. If `x` and `y`
hold the bytes `C3` and `A9`, the inner call in `concat(concat(x, y), 1)`
combines them into the UTF-8 encoding of `é`. Decoding each byte separately
would lose the character and change the join key. The [join tests](../../tests/concat_join_keys.rs)
cover numeric and string suffixes. The [metadata tests](../../tests/concat_metadata.rs)
check that compatible string calls still flatten.

## When a literal NULL can replace the call

In ANSI mode, `concat(1/z, NULL)` raises division by zero for a row with
`z = 0` in a registered table. Reversing the arguments returns NULL.
The optimizer must leave the first division for the physical expression.
This also applies when the division is inside an array or nested array.

Constant expressions can fail during planning. Spark 4.2 evaluates a
fully constant array CONCAT from left to right. In
`concat(CAST(NULL AS ARRAY<INT>), array(CAST(1/0 AS INT)))` the division
is unreachable. Adding `array(z)` or `array(CAST(raise_error('oops') AS INT))`
makes the call depend on a live row. Over a registered table, Spark folds
the constant division separately and raises division by zero in ANSI mode. The
[Sail adapter](../../vendor/sail/crates/sail-plan/src/function/concat.rs)
identifies SQL `raise_error` through `ConcatSupport::requires_live_row`.
Its deterministic signature alone cannot tell us when it may run.

The adapter keeps the [#883 contract](../../tests/constant_folding_contract.rs)
for native extensions that disable folding. When CONCAT contains a literal NULL and
such an extension, the optimizer can return NULL without evaluating any
operand. The resolver checks the registered implementation by identity.
A built-in can defer its own folding without suppressing a sibling error.
For example, normalizing floating-point keys in `arrays_overlap` must
leave an earlier division by zero visible.

A constant lookup can fail before row evaluation. Spark rejects
`concat(NULL, element_at(array(1), 0))` in both modes. For an array column
`a`, `concat(1/z, NULL, element_at(a, 0))` skips the lookup. With `z = 0`
the division fails in ANSI mode and the result is NULL in legacy mode.

### Local VALUES and registered tables

Spark checks expressions over local `VALUES` before pruning unused columns.
This distinction matters even when the result is always NULL.

```sql
SELECT concat(CAST(NULL AS ARRAY<INT>), array(element_at(array(1), 0)), array(z))
FROM VALUES (1) AS t(z)
```

Spark 4.2.0 returns one NULL in both ANSI modes. Reversing the first two
operands exposes the invalid index. Replacing `VALUES` with a registered
table also exposes it because Spark folds the constant lookup separately.

The [local array CONCAT adapter](../../vendor/sail/crates/sail-plan/src/expression_errors/local_concat.rs)
uses the shared evaluator for the early check. After that check, it
defers lookups in later operands so the optimizer cannot run them again
outside CONCAT. A local string CONCAT still checks both operands.
For example, `concat(NULL, element_at(array(1), 0))` raises an index error.

The [lookup resolver](../../vendor/sail/crates/sail-plan/src/function/scalar/collection.rs)
marks candidates for constant folding. Over a registered table, `count(*)`
can discard an unused lookup in a child projection. Over nonempty local
`VALUES`, the same lookup can fail before `count(*)` discards it.

The planner propagates `LIMIT 0` through scalar subqueries before folding.
For example, `SELECT (SELECT element_at(array(1), 0) FROM (SELECT 1 LIMIT 0))`
returns one NULL. Replacing the limit with `WHERE false` can still raise
the index error because Spark checks the constant before simplifying the filter.

After local checks, an index that folds to a typed NULL lets Spark skip
the array expression. For example, a registered table with `z = 0` returns
NULL for `element_at(array(1/z), CAST(NULL AS INT))`. Local `VALUES (0)`
raises division by zero in ANSI mode. A nullable index column still
requires row evaluation.

The [array lookup](../../vendor/sail/crates/sail-plan/src/function/scalar/collection/array_element_at.rs)
reads the array once per live row and the index only for non-NULL arrays.
It uses the same values for bounds checking and access. A generated CASE
repeated both operands. This could repeat a volatile function or let
DataFusion move a shared division below CONCAT's NULL check.
The [execution tests](../../tests/concat_execution.rs) check both callback
counts and values. Keep the positive literal BIGINT fast path and map
lookup separate.

## Which functions use the rule

Logical preparation, physical binding and validation all use
[`needs_ordered_binding`](../../src/ordered.rs). It selects the resolved
`SparkConcat` type. A host UDF named `spark_concat` keeps its own behavior.
DataFusion's patched `short_circuits_on_any_null_argument` selects a
separate evaluator for SLICE and array lookups. Each call should use only
one evaluator.

Before opting another function in, verify that any NULL makes the result
NULL, later operands can be skipped and the kernel can run on just the
rows where every argument has a value.

## Delivering earlier rows to SLICE

Consider rows `('0', 0)` and `('bad', 1)` in a single batch.

```sql
SELECT slice(concat(array(CAST(s AS INT)), array(2)), z, 1) FROM t
```

In ANSI mode, SLICE must reject the first row's zero start before the
second row's invalid cast. The [host adapter](../../src/ordered/prefix.rs)
asks each operand for its successful rows and retains the original error.
If a later operand fails earlier, only the shorter prefix survives.
The [shared evaluator](../../spark-expressions/src/execution.rs) maps the
failing position back through the selection. SLICE sees the earlier rows
without repeating any callback. Only the host uses the patched DataFusion
methods. The shared evaluator also builds against registry DataFusion.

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

The [query-local table source](../../src/ordered/scan.rs) checks every
CONCAT in a predicate, including nested calls. A provider that evaluates
the filter exactly can run a single computed operand if it respects
CONCAT's NULL checks. Leading non-NULL literals always allow the next
operand to run. In `concat('x', p, p + 1)`, the addition already handles
a NULL `p`. A different column before `p + 1` could skip that addition,
so the host keeps the filter above the scan.

With CSV partitions `p=0` and `p=1`, both queries should scan only
`p=1/rows.csv`.

```sql
SELECT z FROM part WHERE concat(p + 1, 'x') = '2x';
SELECT z FROM part WHERE concat('x', p + 1) = 'x2';
```

An inexact provider leaves the computation to run again above the scan,
so the adapter declines that pushdown. Unrelated filters keep the
provider's answer.

The [partition test](../../tests/concat_execution.rs) also protects a local
guarantee. For `concat(if(p = 0, NULL, 'a'), 1/p) = 'a1.0'`, the host
skips the division on `p=0` and returns the row under `p=1` in both
modes. Spark 4.2.0 raises division by zero on this CSV fixture with ANSI
enabled. With ANSI disabled it returns the same row as the host.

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

Spark 4.2.0 can switch to interpreted evaluation when it fails to compile
the Java it generates for an array lookup. With a nullable string column
`s` and ANSI mode on, try `SELECT concat(NULL, element_at(array(s), 3)) FROM t`.
Spark's fallback raises a bounds error on the first row. With
`spark.sql.codegen.fallback=false` and `spark.sql.codegen.factoryMode=CODEGEN_ONLY`,
the same query reports a Java compilation failure. Our evaluator keeps
CONCAT's left-to-right NULL check and skips this row-dependent lookup.
Keep this case separate from an invalid lookup on a constant array.

Spark 4.2.0 also has a code generation difference for a NULL index.
With ANSI on, run `SELECT element_at(array(10, 20), length(s)) FROM masks`.
On the row with `s = NULL`, the generated Java uses the temporary index
value `-1` and returns 20. With `spark.sql.codegen.wholeStage=false` and
`spark.sql.codegen.factoryMode=NO_CODEGEN`, Spark returns NULL for that row.
We keep the NULL result in both ANSI modes. On the same registered table,
a literal `CAST(NULL AS INT)` index returns NULL even with code generation
enabled.

Local `VALUES` can give a different result. In ANSI mode, Spark 4.2.0
returns two zeros for the query below, even with code generation disabled.
DAR returns two NULLs. With ANSI off, both return two NULLs.

```sql
SELECT element_at(array(z), CAST(NULL AS INT)) FROM VALUES (0), (1) AS t(z)
```

For the same local rows, replacing `z` inside the array with
`CAST(raise_error('oops') AS INT)` makes Spark raise the error in both
modes. DAR folds the lookup to NULL. Over a registered table both
engines return NULL.

Array type coercion is a separate limitation. For example, Spark widens
`concat(CAST(NULL AS ARRAY<INT>), array(1/z))` to `ARRAY<DOUBLE>`.
DAR rejects the different element types before it evaluates any rows.

DataFusion may extract asynchronous operands before row selection.
User-written lambdas keep their own scope. In ANSI mode, Spark can raise
division by zero inside `TRANSFORM` where the local CONCAT skips that row.
Neither behavior is specific to join binding.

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

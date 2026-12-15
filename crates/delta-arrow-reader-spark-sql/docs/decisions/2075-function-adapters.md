# 2075. Keep Spark function choices in the existing resolver

Decision for [#2075](https://github.com/mag1cfrog/delta-arrow-reader/issues/2075).
[#2069](https://github.com/mag1cfrog/delta-arrow-reader/issues/2069) tracks the
later registration inventory and migration.

**Choose the implementation once, when resolving a Spark call.** Prefer a
published kernel that passes the Spark cases. Otherwise keep a matching Sail
kernel unchanged or put the smallest necessary difference in the engine.
[The planner](2076-planning-and-execution.md) controls whether a call can run
and which rows reach it. A kernel that already received all its arguments
cannot undo a failure in an argument Spark would have skipped.

The [computed CONCAT join](2076-concat-join.md) shows why the resolver
should leave operands visible to DataFusion. The physical expression chooses
which rows need each operand and passes the values to the registered kernel.
The [CONCAT resolver and kernel](../../spark-expressions/src/concat.rs) live
in `spark-expressions`, which has no Sail dependencies. The
[adapter in sail-plan](../../vendor/sail/crates/sail-plan/src/function/concat.rs)
defines `SparkConcat` as `Concat<SailSupport>`. It supplies timestamp
formatting, SUBSTRING argument inspection and the host's constant-folding
policy. Another engine can implement `ConcatSupport` with its own rules.
It must also [bind computed calls](2076-concat-join.md#follow-a-key-through-the-planner)
after column positions are known. Registering the resolver alone leaves
DataFusion free to evaluate all operands eagerly.

## Where to make a change

1. Find the entry in [the scalar lists](../../vendor/sail/crates/sail-plan/src/function/scalar/mod.rs)
   or the existing aggregate, window, generator or table list. Keep aliases
   together. [The lookup](../../vendor/sail/crates/sail-plan/src/function/mod.rs)
   checks scalar then generator built-ins. [The resolver](../../vendor/sail/crates/sail-plan/src/resolver/expression/function.rs)
   gives Spark built-ins precedence over host functions and handles dictionary
   strings before dispatch. Preserve explicit unsupported entries. Registering
   replacements globally would also change native SQL.
2. Choose the smallest existing [builder](../../vendor/sail/crates/sail-plan/src/function/common.rs).

   | Situation | Implementation |
   | --- | --- |
   | An existing UDF has the right signature, results and evaluation behavior | Bind it with `F::udf`. Use the arity helpers for an expression constructor. |
   | Spark needs different coercion, literal checks, field declarations or expression shape | Use `F::custom` with `fn(ScalarFunctionInput<'_>) -> PlanResult<Expr>`. It receives arguments, display names, schema, session and plan options. |
   | Values need a different algorithm | Call an engine-owned `ScalarUDFImpl` from that same entry. Accept `ColumnarValue` inputs, preserve scalars until needed and declare the output field. |
   | An argument might never run | Build a conditional expression or hand the call to the [execution path](2076-planning-and-execution.md#selected-rows-and-errors). An eager UDF is too late. |

3. Keep local adapters next to the affected builder in `sail-plan/src/function`
   while that crate hosts the resolver. Put substantial new logic in a
   separate engine-owned module. Leave verified Sail kernels untouched. If
   an unchanged registration file would need an edit, adapt its entry while
   assembling the existing list. Avoid duplicate names and a second registry.
   Use [result coercion](../../vendor/sail/crates/sail-plan/src/function/result_coercion.rs)
   for common branch and nested types. Determine the declared type before
   eliminating a dead branch. Keep SQL options out of global mutable state.

## Three decisions in practice

### QUOTE (#2021)

[The string list](../../vendor/sail/crates/sail-plan/src/function/scalar/string.rs)
binds `quote` to `F::udf(SparkQuote::new())`. The builder produces a scalar
call. DataFusion coerces one argument to a string. Both implementations
return LargeUtf8 for LargeUtf8 input and Utf8 for Utf8 or Utf8View.
Sail declares a nullable output and propagates NULLs.
[Sail's kernel](../../vendor/sail/crates/sail-function/src/scalar/string/spark_quote.rs)
escapes both apostrophes and backslashes. The published candidate is
`datafusion_spark::function::string::quote::SparkQuote`.

Supply a STRING column `s` directly, so SQL literal escaping cannot change
the input. Run `SELECT s, hex(quote(s)) FROM t`. The first column below
identifies the input bytes. Spark 4.2.0 and staging gave these results in
both ANSI modes. The [stock probe](../../ci/stock-sql-probe.rs) checks the
candidate directly on a Utf8 array.

| Input bytes (hex) | Spark | Staging at 1319a73d | Published 56.1.0 |
| --- | --- | --- | --- |
| `615C62` | `27615C6227` | `27615C5C6227` | `27615C6227` |
| `612762` | `27615C276227` | `27615C276227` | `27615C276227` |
| Empty string | `2727` | `2727` | `2727` |
| SQL NULL | NULL | NULL | NULL |

The extra backslash is a staging correctness bug. Use Spark as the oracle.
Try the direct replacement first. Check implicit coercion, Utf8View, LargeUtf8,
NULL and scalar inputs through SQL before removing Sail's implementation.
The four-value probe leaves that migration open.

### JSON_TUPLE (#1996)

[The JSON builder](../../vendor/sail/crates/sail-plan/src/function/scalar/json.rs)
registers `F::custom(json_tuple)` and checks for non-null Utf8 literal
field names. The function takes Utf8 arguments and returns a nullable struct.
`SparkArray` wraps each struct and `ExplodeKind::Inline` exposes its fields
as columns. Preserve this generator shape, field order, duplicate keys and
the nullable Utf8 children `c0`, `c1`, etc.

The published implementation expands scalar keys with `values_to_arrays`.
One 262,144-byte key repeated for 8,192 rows requires 2,147,483,648 bytes,
one beyond the signed Utf8 offset limit. The [staging patch](../../vendor/dependencies/datafusion-spark/src/function/json/json_tuple.rs)
reads each literal once per batch instead.

When removing the override, keep the generator and substitute a local
struct-producing UDF for the literal-key case if the registry path still
broadcasts. Read keys as scalars and derive output length from the JSON
array. Delegate other supported shapes to the general implementation.
Avoid building the oversized array even as a trial. Preserve malformed,
missing and NULL results.

Run [the captured case](../../tests/json_tuple_fields.rs) in both modes.
It supplies 32 batches of 256. At 1319a73d both that layout and a single
8,192-row source batch matched Spark's IDs, NULL results and executed
schema. For #1996, assert the row count at the kernel too. Splitting the
input before the call can hide the overflow.

### WIDTH_BUCKET (#1995)

Start with the published function in [the math list](../../vendor/sail/crates/sail-plan/src/function/scalar/math.rs).
Keep a guarded fixed-bound specialization only if its result matches
[the four-array path](../../tests/width_bucket_literal_bounds.rs) and a new
[paired release comparison](../../benches/reports/functions-1414-macos-width-bucket-bounds-protocol.md)
beats repeat-run noise in at least one ANSI mode without a measurable
regression in the other. Check the FLOOR control. Include short and long
batches, reversed bounds, boundary floats, nonfinite values, invalid counts
and NULLs. Send varying arguments and unsupported cases to the general
kernel. Repeat the measurement against the published version before deciding.

## Evaluation rules

A function declares its semantics at the call site. Carry any special
policy with the resolved expression, including when it is aliased or
rebuilt. Keep the declared volatility truthful. The engine's preparation
pass decides reachability before evaluating constants. Its physical
expression owns the selection and any saved argument values.

| Issues | Rule |
| --- | --- |
| #1976, #1977 | Foldability is separate from determinism. An opted-out call or an unbound lambda prevents folding a dependent ancestor. Simplify safe, independent children. |
| #1978, #1979 | Only surface a required constant error when the call is reachable. Visit selected children first. A recursive simplifier can enter a discarded branch. Use a local rewrite for that parent if the public API cannot limit traversal. |
| #1965, #1966 | AND stops on false, OR on true. NULL may still need the right side. For an IN list, evaluate the lookup once, stop on a match or NULL lookup and remember UNKNOWN while later matches remain possible. |
| #1967 | COALESCE and NVL evaluate the next argument only for unresolved rows. Preserve the common result type even if a branch is removed. |
| #1968, #1969 | NULLIF skips the second argument when the first is NULL. Otherwise save the first result for both comparison and return. For SLICE, stop evaluating a row as soon as a required argument is NULL. |

For `IF(x = 0, 0, 100 DIV x)` on `[0, 2]`, only the second row divides.
For `NULLIF(volatile_value(), 0)`, comparing one call and returning a
second can change the answer. [Test the call count](../../tests/conditional_expressions/nullif_float.rs)
as well as the values. Stock `short_circuits` and `conditional_arguments`
describe optimizer constraints. They do not implement these row selections. If folding a
subtree would erase the policy, protect it before generic optimization.
Keep the existing override until a public replacement passes the tests.

## Comparison procedure for #2021 through #2029

1. Pin the versions and record the registration, input schema, SQL, session
   options and batch boundaries. Compare staging, the [isolated registry
   candidate](README.md#reproduce-the-stock-api-checks) and Spark 4.2.0.
   A path-patched build cannot establish registry behavior.
2. Run both ANSI modes. Compare values, NULL placement and executed types
   on literals, columns, mixed batches and the issue's edge cases. Compare
   order only where defined. Include the enclosing SQL expression and a
   native control in the same session. Test skipped failures and invocation
   counts where relevant. A disagreement on valid input goes to the Spark
   result, even when staging differs.
3. Run [function resolution](../../tests/function_resolution.rs),
   [folding](../../tests/constant_folding_contract.rs) and the relevant
   [conditional tests](../../tests/conditional_expressions/main.rs).
   Compare warmed release runs on identical inputs, alternating order.
   Repeat the baseline to measure noise. Record throughput, allocations
   where relevant, control results and run conditions.
4. Record the decision for each function. Switch directly, use an adapter,
   or keep a kernel with a minimal counterexample or a reproducible slowdown.
   If evidence is incomplete, leave the decision open. Keep a SQL regression
   outside the replaceable file and rerun it after the final override change.

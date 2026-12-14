# Spark SQL implementation decisions

Use these records when retiring a dependency override in
[#1930](https://github.com/mag1cfrog/delta-arrow-reader/issues/1930) or
reducing Sail maintenance in [#2016](https://github.com/mag1cfrog/delta-arrow-reader/issues/2016).
Both efforts target `feat/spark-sql-staging`.

| If you are changing... | Start with |
| --- | --- |
| A function, alias, cast, return type or literal fast path | [Function adapters and evaluation rules (#2075)](2075-function-adapters.md) |
| Which rows an expression evaluates, optimizer rules, error delivery or windows | [Planning and execution (#2076)](2076-planning-and-execution.md) |
| Computed CONCAT join keys or moving the planner out of Sail | [CONCAT join planning for #2077](2076-concat-join.md) |

The decisions describe where new code belongs. Examples of current behavior
use [staging at 1319a73d](https://github.com/mag1cfrog/delta-arrow-reader/tree/1319a73d0ae6a736508394fa4240e53f0180fbe6/crates/delta-arrow-reader-spark-sql)
with DataFusion 56.0.0, datafusion-spark 56.1.0, Arrow 60.2.0 and selected
Sail 0.7.1 sources. The implementation still uses overrides. A new
dependency version is a reason to repeat the affected comparison.

The [staging acceptance criteria](../../../../plans/spark-sql-restart.md#acceptance-since-2026-11-10)
require Spark's values and executed types on valid input in both ANSI
modes. The records also describe internal checks, such as preserving an
owned error through a stream. These checks protect the implementation.
They do not require matching Spark's error text or every failure stage.

## Before changing a fork

1. Find the call site and its Spark case. Check [UPSTREAM.md](../../UPSTREAM.md)
   for why the change exists and [source-provenance.json](../../source-provenance.json)
   for the original revision. Keep historical hashes intact.
2. Compare the staging path and the proposed path with Spark 4.2.0 in both
   ANSI modes. Keep a regression in [tests](../../tests) that survives deletion of the
   source under review. Protect read-only admission, pruning and native SQL.
3. Record the versions, SQL, input batches, results and any measured cost in
   the implementation issue or PR. If keeping a difference, give the smallest
   case that explains it. If removing the last change to a dependency, verify
   its resolved source with `cargo tree --locked` and the lockfile. Remove
   unused copies and update provenance and notices.

## Reproduce the stock API checks

The [four small tests](../../ci/stock-sql-probe.rs) exercise QUOTE, a typed
NULL window bound, a selected cast and a stream that returns successful rows
before an error. They deliberately run outside the staging workspace so Cargo
cannot silently use its patches. Use the Spark fixtures for end-to-end
compatibility checks.

Run from `crates/delta-arrow-reader-spark-sql` with Python 3.11+ and Rust 1.96.0.

```sh
RUSTUP_TOOLCHAIN=1.96.0 python3 ci/check-stock-sql.py
```

The [runner](../../ci/check-stock-sql.py) copies the staging lockfile to a
temporary workspace, resolves the former path overrides from the registry
and checks the new lockfile before testing. It enables the `sql` feature
to keep SQL operator types consistent across the published crates. The
probe is optional and builds a separate dependency graph. Run the
[staging checks](../../README.md) separately. If upgrading a dependency
changes a result, revisit the corresponding decision.

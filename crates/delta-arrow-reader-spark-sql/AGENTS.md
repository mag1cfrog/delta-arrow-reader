# Spark SQL work

For changes to Spark compatibility, Sail sources or dependency overrides,
start with [the decision records](docs/decisions/README.md). They link
to the code, Spark examples, focused tests and a stock DataFusion probe.

- Use [#2075](docs/decisions/2075-function-adapters.md) when choosing a
  function implementation or adapting its arguments or output.
- Use [#2076](docs/decisions/2076-planning-and-execution.md) when changing
  which expressions run, when errors surface or how a window is evaluated.
- Check [UPSTREAM.md](UPSTREAM.md) before refreshing a vendored file.
  Some of the engine's own planning code lives under `vendor/sail/`.

The work tracked by [#1930](https://github.com/mag1cfrog/delta-arrow-reader/issues/1930)
and [#2016](https://github.com/mag1cfrog/delta-arrow-reader/issues/2016)
targets `feat/spark-sql-staging`. Keep that work in this repository.

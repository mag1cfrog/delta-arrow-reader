"""Add batch-level DATE clocks to the SF1 execution benchmark."""
from pathlib import Path
import string_profile as clocks

build = clocks.build
PHASES = ("SparkDate", "NativeDateCast", "ScalarExpr", "ArgumentFields", "Projection", "EmptyClock",
          "OriginalRows", "ArrowRows", "CachedRows", "CacheHits", "Append", "ReuseValidity",
          "EpochDuration", "EpochOffset", "Diagnostics")


def overlay(workspace, targets):
    paths = clocks.base_overlay(workspace, targets)
    deps = workspace / "vendor/dependencies"
    common = deps / "datafusion-common/src/lib.rs"
    clock = clocks.INSTRUMENT["CLOCKS"].replace("dar_aggregate_probe", "second_round_probe")
    clock = clock.replace("PHASES", ", ".join(PHASES)).replace("PHASE_COUNT", str(len(PHASES)))
    a, z = clock.rsplit("}", 1)
    paths[common] = common.read_text() + a + """
    pub struct Scope(Phase, usize, Instant);
    impl Drop for Scope {
        fn drop(&mut self) { record(self.0, self.2, self.1); }
    }
    pub fn scope(phase: Phase, rows: usize) -> Scope { Scope(phase, rows, Instant::now()) }
}""" + z
    ex = workspace / "benches/execution.rs"
    s = build.replace(paths[ex], "    let query_started = Instant::now();",
                      "    datafusion::common::second_round_probe::take();\n    let query_started = Instant::now();")
    paths[ex] = build.replace(s, '"planning_ns":planning_ns,',
                              '"date_phases":datafusion::common::second_round_probe::take(),"planning_ns":planning_ns,')
    date = workspace / "vendor/sail/crates/sail-function/src/scalar/datetime/spark_date.rs"
    source = clocks.INSTRUMENT["add_import"](date.read_text(), clocks.IMPORT)
    source = build.replace(source, "let mut dates = Date32Array::builder(strings.len());",
                           "let started = std::time::Instant::now();\n                        let mut dates = Date32Array::builder(strings.len());")
    source = build.replace(source, "                        dates.finish()", """                        let output = dates.finish();
                        probe::record(Phase::SparkDate, started, strings.len());
                        let _diag = probe::scope(Phase::Diagnostics, strings.len());
                        observe_date_batch(strings, &output, is_try)?;
                        output""")
    paths[date] = source + Path(__file__).with_name("date_fallback_probe.rs").read_text()
    proj = deps / "datafusion-physical-plan/src/projection.rs"
    paths[proj] = clocks.scope(clocks.INSTRUMENT["add_import"](proj.read_text(), clocks.IMPORT),
                               "fn batch_project(", "Projection", "batch.num_rows()")
    paths[proj] = build.replace(paths[proj], "let _guard = probe::scope(Phase::Projection, batch.num_rows());",
                                "let _guard = probe::scope(Phase::Projection, batch.num_rows());\n        probe::time(Phase::EmptyClock, batch.num_rows(), || ());")
    scalar = deps / "datafusion-physical-expr/src/scalar_function.rs"
    src = clocks.scope(clocks.INSTRUMENT["add_import"](scalar.read_text(), clocks.IMPORT), "fn evaluate(",
                       "ScalarExpr", "batch.num_rows()", "impl PhysicalExpr for ScalarFunctionExpr")
    fields = "self\n            .args\n            .iter()\n            .map(|e| e.return_field(batch.schema_ref()))\n            .collect::<Result<Vec<_>>>()"
    paths[scalar] = build.replace(src, fields, f"probe::time(Phase::ArgumentFields, batch.num_rows(), || {fields})")
    cast = deps / "datafusion-physical-expr/src/expressions/cast.rs"
    text = clocks.INSTRUMENT["add_import"](cast.read_text(), clocks.IMPORT)
    expr = "value.cast_to(self.cast_type(), Some(&self.cast_options))"
    paths[cast] = build.replace(text, expr, "if self.cast_type() == &DataType::Date32 {\n"
                                f"            probe::time(Phase::NativeDateCast, batch.num_rows(), || {expr})\n"
                                f"        }} else {{ {expr} }}")
    return paths

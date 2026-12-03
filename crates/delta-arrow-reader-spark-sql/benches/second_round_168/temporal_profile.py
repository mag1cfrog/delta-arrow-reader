"""Instrument the scratch release for the four Group B temporal string casts."""

import argparse
import json
from pathlib import Path
from unittest.mock import patch

import string_profile as clocks

build = clocks.build
recipe = clocks.INSTRUMENT
PHASES = (
    "Project", "ScalarExpr", "PhysicalCast", "PhysicalTryCast", "NativeCast", "NativeTryCast",
    "Date", "DateLoop", "DateFallback", "Time", "TimeLoop", "TimeFallback", "Diagnostic",
    "SampleStrings", "SampleTuples", "SampleParts", "SampleSparkDate", "SampleNativeDate", "SampleCalendar",
    "SampleSparkTime", "SampleNativeTime", "SampleTimeShape", "TypedScan", "BoxedScan",
)



def overlay(workspace, targets):
    paths = clocks.base_overlay(workspace, targets)
    deps = workspace / "vendor/dependencies"
    sail = workspace / "vendor/sail/crates"
    scalar = sail / "sail-function/src/scalar"
    physical = deps / "datafusion-physical-plan/src"
    expr = deps / "datafusion-physical-expr/src"
    planner = sail / "sail-plan/src/function/scalar"
    common = deps / "datafusion-common/src/lib.rs"
    clock = recipe["CLOCKS"].replace("dar_aggregate_probe", "second_round_probe")
    clock = clock.replace("PHASES", ", ".join(PHASES)).replace("PHASE_COUNT", str(len(PHASES)))
    head, tail = clock.rsplit("}", 1)
    paths[common] = common.read_text() + head + """
    pub struct Scope(Phase, usize, Instant);
    impl Drop for Scope {
        fn drop(&mut self) { record(self.0, self.2, self.1); }
    }
    pub fn scope(phase: Phase, rows: usize) -> Scope { Scope(phase, rows, Instant::now()) }
}""" + tail
    driver = workspace / "benches/functions.rs"
    source = recipe["replace"](paths[driver], "drain(context, physical).await?", "profile_query(context, physical).await?", 2)
    paths[driver] = recipe["driver"](source, False) + """
async fn profile_query(context: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Result<(u128, usize)> {
    datafusion::common::second_round_probe::take();
    let result = drain(context, plan).await?;
    let phases = datafusion::common::second_round_probe::take();
    eprintln!("residual-phases {}", serde_json::to_string(&phases[..])?);
    Ok(result)
}
"""

    def source_of(path):
        if path not in paths:
            paths[path] = recipe["add_import"](path.read_text(), clocks.IMPORT)
        return paths[path]

    def scope(path, method, phase, rows, after=""):
        text = source_of(path)
        pos = text.index(method, text.index(after))
        body = text.index("{", pos) + 1
        paths[path] = text[:body] + f"\n        let _probe = probe::scope(Phase::{phase}, {rows});" + text[body:]

    def replace(path, old, new):
        paths[path] = build.replace(source_of(path), old, new)

    def measure(path, expression, phase, rows):
        replace(path, expression, f"probe::time(Phase::{phase}, {rows}, || {expression})")

    scope(expr / "scalar_function.rs", "fn evaluate(", "ScalarExpr", "batch.num_rows()", "impl PhysicalExpr for ScalarFunctionExpr")
    scope(physical / "projection.rs", "fn batch_project(", "Project", "batch.num_rows()")
    for name, cls, phase, call in [
        ("cast", "CastExpr", "NativeCast", "value.cast_to(self.cast_type(), Some(&self.cast_options))"),
        ("try_cast", "TryCastExpr", "NativeTryCast", "value.cast_to(&self.cast_type, Some(&options))"),
    ]:
        path = expr / ("expressions/" + name + ".rs")
        scope(path, "fn evaluate(", "Physical" + cls.removesuffix("Expr"), "batch.num_rows()", "impl PhysicalExpr for " + cls)
        measure(path, call, phase, "batch.num_rows()")

    date = scalar / "datetime/spark_date.rs"
    scope(date, "fn invoke_with_args(", "Date", "args.number_rows")
    replace(date, "        // Match a complete numeric date", "        let _fallback = probe::scope(Phase::DateFallback, 1);\n        // Match a complete numeric date")
    start = "                let array = match array.data_type() {"
    replace(date, start, """                if format.is_none() && array.data_type() == &DataType::Utf8 {
                    profile_date(as_string_array(&array)?, is_try)?;
                }
                let _loop = probe::scope(Phase::DateLoop, array.len());
""" + start)
    # Expose the same checked decimal fields to the diagnostic calendar replay.
    replace(date, "    fn decimal(bytes: &[u8]) -> Option<u32> {",
            """    let (year, month, day) = numeric_parts(value)?;
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    Some(Date32Type::from_naive_date(date))
}

fn numeric_parts(value: &str) -> Option<(i32, u32, u32)> {
    fn decimal(bytes: &[u8]) -> Option<u32> {""")
    replace(date, "    let date = NaiveDate::from_ymd_opt(year, decimal(month)?, decimal(day)?)?;\n    Some(Date32Type::from_naive_date(date))",
            "    Some((year, decimal(month)?, decimal(day)?))")
    paths[date] += """
fn profile_date(strings: &datafusion::arrow::array::StringArray, is_try: bool) -> Result<()> {
    use std::hint::black_box;
    let _diagnostic = probe::scope(Phase::Diagnostic, strings.len());
    let samples: Vec<_> = (0..strings.len()).step_by(127)
        .filter(|&i| strings.is_valid(i)).map(|i| strings.value(i)).collect();
    let parts: Vec<_> = samples.iter().copied().filter_map(numeric_parts).collect();
    let n = samples.len();
    probe::time(Phase::SampleStrings, n, || {
        for &s in &samples { black_box(s); }
    });
    probe::time(Phase::SampleSparkDate, n, || -> Result<()> {
        for &s in &samples { black_box(SparkDate::string_to_date32(black_box(s), is_try)?); }
        Ok(())
    })?;
    probe::time(Phase::SampleNativeDate, n, || {
        for &s in &samples { black_box(Date32Type::parse(black_box(s))); }
    });
    probe::time(Phase::SampleParts, n, || {
        for &s in &samples { black_box(numeric_parts(black_box(s))); }
    });
    probe::time(Phase::SampleTuples, parts.len(), || {
        for &ymd in &parts { black_box(ymd); }
    });
    probe::time(Phase::SampleCalendar, parts.len(), || {
        for &(y,m,d) in &parts {
            let (y,m,d) = black_box((y,m,d));
            black_box(NaiveDate::from_ymd_opt(y,m,d).map(Date32Type::from_naive_date));
        }
    });
    Ok(())
}
"""
    time_file = scalar / "datetime/spark_time.rs"
    scope(time_file, "fn invoke_with_args(", "Time", "args.number_rows")
    scope(time_file, "fn parse_default_time_micros_with_chrono(", "TimeFallback", "1")
    start = "        let out: Time64MicrosecondArray = Self::string_array_iter(value_arr)?"
    replace(time_file, start, """        if value_arr.data_type() == &DataType::Utf8 {
            Self::profile_time(value_arr, is_try)?;
        }
        let _loop = probe::scope(Phase::TimeLoop, value_arr.len());
""" + start)
    start = "    fn parse_value_array("
    replace(time_file, start, """    fn profile_time(array: &ArrayRef, is_try: bool) -> Result<()> {
        use std::hint::black_box;
        use datafusion::arrow::compute::kernels::cast_utils::Parser;
        use datafusion::arrow::datatypes::Time64MicrosecondType;
        let _diagnostic = probe::scope(Phase::Diagnostic, array.len());
        let strings = as_string_array(array)?;
        let samples: Vec<_> = (0..strings.len()).step_by(127)
            .filter(|&i| strings.is_valid(i)).map(|i| strings.value(i)).collect();
        let n = samples.len();
        probe::time(Phase::SampleStrings, n, || {
            for &s in &samples { black_box(s); }
        });
        probe::time(Phase::SampleSparkTime, n, || -> Result<()> {
            for &s in &samples { black_box(Self::string_to_time_us_default(black_box(s), is_try)?); }
            Ok(())
        })?;
        probe::time(Phase::SampleNativeTime, n, || {
            for &s in &samples { black_box(Time64MicrosecondType::parse(black_box(s))); }
        });
        probe::time(Phase::SampleTimeShape, n, || {
            for &s in &samples {
                black_box(matches!(black_box(s).as_bytes(), [_, _, b':', _, _, b':', b'0'..=b'5', _]));
            }
        });
        probe::time(Phase::TypedScan, strings.len(), || {
            for s in strings { black_box(s); }
        });
        probe::time(Phase::BoxedScan, strings.len(), || -> Result<()> {
            for s in Self::string_array_iter(array)? { black_box(s); }
            Ok(())
        })?;
        Ok(())
    }

""" + start)
    return paths

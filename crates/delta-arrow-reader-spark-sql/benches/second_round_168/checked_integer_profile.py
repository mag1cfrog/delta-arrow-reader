"""Measure checked and native integer arithmetic in a scratch release."""

import string_profile as clocks

build = clocks.build
recipe = clocks.INSTRUMENT
PHASES = (
    "Project", "EmptyClock", "ScalarExpr", "ArgumentFields", "Column", "Cast", "Widen",
    "Binary", "NativeWrap", "Checked", "Batch", "Collect", "Validity", "Invert",
    "ClearNulls", "BuildArray", "Fallback", "Metadata",
)


def overlay(workspace, targets):
    paths = clocks.base_overlay(workspace, targets)
    deps = workspace / "vendor/dependencies"
    sail = workspace / "vendor/sail/crates"
    scalar = sail / "sail-function/src/scalar"
    physical = deps / "datafusion-physical-plan/src"
    expr = deps / "datafusion-physical-expr/src"
    planner = sail / "sail-plan/src/function"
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

    def source(path):
        if path not in paths:
            paths[path] = recipe["add_import"](path.read_text(), clocks.IMPORT)
        return paths[path]

    def replace(path, old, new):
        paths[path] = build.replace(source(path), old, new)

    def scope(path, method, phase, rows, anchor=""):
        text = source(path)
        start = text.index(method, text.index(anchor))
        body = text.index("{", start) + 1
        paths[path] = text[:body] + f"\n        let _probe = probe::scope(Phase::{phase}, {rows});" + text[body:]

    def timed(path, expression, phase, rows):
        replace(path, expression, f"probe::time(Phase::{phase}, {rows}, || {expression})")

    proj = physical / "projection.rs"
    scalar_expr = expr / "scalar_function.rs"
    cast = expr / "expressions/cast.rs"
    binary = expr / "expressions/binary.rs"
    checked = scalar / "math/spark_checked_arithmetic.rs"
    scope(proj, "fn batch_project(", "Project", "batch.num_rows()")
    replace(proj, "let _probe = probe::scope(Phase::Project, batch.num_rows());",
            "let _probe = probe::scope(Phase::Project, batch.num_rows());\n"
            "        probe::time(Phase::EmptyClock, batch.num_rows(), || ());")
    scope(scalar_expr, "fn evaluate(", "ScalarExpr", "batch.num_rows()", "impl PhysicalExpr for ScalarFunctionExpr")
    timed(scalar_expr, "self\n            .args\n            .iter()\n            .map(|e| e.return_field(batch.schema_ref()))\n            .collect::<Result<Vec<_>>>()", "ArgumentFields", "batch.num_rows()")
    scope(expr / "expressions/column.rs", "fn evaluate(", "Column", "batch.num_rows()", "impl PhysicalExpr for Column")
    scope(cast, "fn evaluate(", "Cast", "batch.num_rows()", "impl PhysicalExpr for CastExpr")
    timed(cast, "value.cast_to(self.cast_type(), Some(&self.cast_options))", "Widen", "batch.num_rows()")
    scope(binary, "fn evaluate(", "Binary", "batch.num_rows()", "impl PhysicalExpr for BinaryExpr")
    for kernel in ("add_wrapping", "sub_wrapping", "mul_wrapping"):
        timed(binary, f"apply(&lhs, &rhs, {kernel})", "NativeWrap", "batch.num_rows()")
    scope(planner / "common.rs", "fn invoke_with_args(", "Metadata", "args.number_rows", "impl ScalarUDFImpl for SparkResultMetadata")
    scope(checked, "fn invoke_with_args(", "Checked", "args.number_rows", "impl ScalarUDFImpl for SparkCheckedArithmetic")
    scope(checked, "fn batch_arithmetic<", "Batch", "left.len()")
    scope(checked, "fn collect_wrapping<", "Collect", "left.len()")
    timed(checked, "NullBuffer::union(left.nulls(), right.nulls())", "Validity", "left.len()")
    replace(checked, "for (start, end) in (!nulls.inner()).set_slices() {",
            "let inverted = probe::time(Phase::Invert, left.len(), || !nulls.inner());\n"
            "        let _clear = probe::scope(Phase::ClearNulls, nulls.null_count());\n"
            "        for (start, end) in inverted.set_slices() {")
    timed(checked, "Arc::new(PrimitiveArray::<T>::new(values.into(), nulls))", "BuildArray", "left.len()")
    replace(checked, "        let kernel = match self.op {",
            "        let _fallback = probe::scope(Phase::Fallback, args.number_rows);\n"
            "        let kernel = match self.op {")
    return paths

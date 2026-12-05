"""Measure list expansion and UTF-8 encoding in a scratch release."""

import string_profile as clocks

build = clocks.build
recipe = clocks.INSTRUMENT
PHASES = (
    "Project", "EmptyClock", "ScalarExpr", "ArgumentFields", "Column", "PhysicalCast", "NativeCast",
    "ListField", "ProjectList", "StructValues", "ChildValidity", "RebuildChild", "EmptyScan", "EmptyMask",
    "ListResult", "UnnestBatch", "Aligned", "Offsets", "ChildSlice", "OuterValidity", "FilterSetup",
    "FilterColumns", "OutputBatch", "GeneralUnnest", "NativeFilter", "NativeFilterRows",
    "Encode", "Charset", "NullRanges", "SparseOffsets", "DenseOffsets", "EncodeCast", "EncodeFallback",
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

    projection = physical / "projection.rs"
    cast = expr / "expressions/cast.rs"
    arrow_filter = physical / "filter.rs"
    field = scalar / "array_struct_field.rs"
    unnest = physical / "unnest.rs"
    text = scalar / "string/spark_encode_decode.rs"
    scope(projection, "fn batch_project(", "Project", "batch.num_rows()")
    replace(projection, "let _probe = probe::scope(Phase::Project, batch.num_rows());",
            "let _probe = probe::scope(Phase::Project, batch.num_rows());\n"
            "        probe::time(Phase::EmptyClock, batch.num_rows(), || ());")
    scope(expr / "scalar_function.rs", "fn evaluate(", "ScalarExpr", "batch.num_rows()", "impl PhysicalExpr for ScalarFunctionExpr")
    timed(expr / "scalar_function.rs", "self\n            .args\n            .iter()\n            .map(|e| e.return_field(batch.schema_ref()))\n            .collect::<Result<Vec<_>>>()", "ArgumentFields", "batch.num_rows()")
    scope(expr / "expressions/column.rs", "fn evaluate(", "Column", "batch.num_rows()", "impl PhysicalExpr for Column")
    scope(cast, "fn evaluate(", "PhysicalCast", "batch.num_rows()", "impl PhysicalExpr for CastExpr")
    timed(cast, "value.cast_to(self.cast_type(), Some(&self.cast_options))", "NativeCast", "batch.num_rows()")
    scope(arrow_filter, "fn filter_and_project(", "NativeFilter", "batch.num_rows()")
    for batch in ("batch", "&projected_batch"):
        timed(arrow_filter, f"filter_record_batch({batch}, filter_array)", "NativeFilterRows", "batch.num_rows()")

    scope(field, "fn invoke_with_args(", "ListField", "args.number_rows", "impl ScalarUDFImpl for ArrayStructField")
    scope(field, "fn project_list<", "ProjectList", "array.len()")
    scope(field, "fn struct_values(", "StructValues", "values.len()")
    timed(field, "NullBuffer::union(struct_array.nulls(), values.nulls())", "ChildValidity", "values.len()")
    replace(field, "let data = values.to_data()", "let _rebuild = probe::scope(Phase::RebuildChild, values.len());\n        let data = values.to_data()")
    timed(field, "offsets.windows(2).any(|pair| pair[0] == pair[1])", "EmptyScan", "array.len()")
    timed(field, "NullBuffer::from(BooleanBuffer::collect_bool(array.len(), |row| {\n                offsets[row] != offsets[row + 1]\n            }))", "EmptyMask", "array.len()")
    replace(field, "        Ok(Arc::new(GenericListArray::<O>::try_new(", "        let _list = probe::scope(Phase::ListResult, array.len());\n        Ok(Arc::new(GenericListArray::<O>::try_new(")

    scope(unnest, "fn build_batch(", "UnnestBatch", "batch.num_rows()")
    scope(unnest, "fn aligned_bigint_unnest(", "Aligned", "batch.num_rows()")
    scope(unnest, "fn build_batch_general(", "GeneralUnnest", "batch.num_rows()")
    timed(unnest, "offsets.windows(2).all(|pair| pair[1] - pair[0] == 1)", "Offsets", "list.len()")
    timed(unnest, "values.slice(offsets[0] as usize, list.len())", "ChildSlice", "list.len()")
    timed(unnest, "NullBuffer::union(list.nulls(), child.nulls())", "OuterValidity", "list.len()")
    timed(unnest, "FilterBuilder::new(&keep).optimize().build()", "FilterSetup", "batch.num_rows()")
    timed(unnest, "filter.filter(column.as_ref())", "FilterColumns", "column.len()")
    replace(unnest, "Ok(Some(RecordBatch::try_new(Arc::clone(schema), columns)?))",
            "Ok(Some(probe::time(Phase::OutputBatch, batch.num_rows(), || RecordBatch::try_new(Arc::clone(schema), columns))?))")

    scope(text, "fn invoke_with_args(", "Encode", "args.number_rows", "impl ScalarUDFImpl for SparkEncode")
    src = source(text)
    enc, dec = src.split("impl ScalarUDFImpl for SparkDecode", 1)
    enc = build.replace(enc, 'char_set.trim().eq_ignore_ascii_case("UTF-8")',
                        'probe::time(Phase::Charset, string_array.len(), || char_set.trim().eq_ignore_ascii_case("UTF-8"))')
    enc = build.replace(enc, "cast(string_array.as_ref(), &binary_type)",
                        "probe::time(Phase::EncodeCast, string_array.len(), || cast(string_array.as_ref(), &binary_type))")
    enc = build.replace(enc, "                        let result = match string_array.data_type() {",
                        "                        let _fallback = probe::scope(Phase::EncodeFallback, string_array.len());\n"
                        "                        let result = match string_array.data_type() {")
    paths[text] = enc + "impl ScalarUDFImpl for SparkDecode" + dec
    scope(text, "fn null_byte_ranges_are_empty", "NullRanges", "array.len()")
    replace(text, "            let chunks = nulls.inner().bit_chunks();",
            "            let _sparse = probe::scope(Phase::SparseOffsets, nulls.null_count());\n            let chunks = nulls.inner().bit_chunks();")
    replace(text, "        // Monotone offsets make the endpoints sufficient",
            "        let _dense = probe::scope(Phase::DenseOffsets, nulls.null_count());\n        // Monotone offsets make the endpoints sufficient")
    return paths

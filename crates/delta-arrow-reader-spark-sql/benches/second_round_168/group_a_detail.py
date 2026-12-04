"""Detail five planning routines in an observed build of the #1390 driver."""
from pathlib import Path
import runpy
import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
BENCHES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHES / "macos_rounds"))
import planning_observer as observer

snapshot = observer.snapshot_hooks
SPAN = "crate::planning_attribution::Span::new"
SAIL = "vendor/sail/crates/sail-plan/src/"


def detail_sources(workspace, sources):
    def replace(path, old, new):
        text = sources[path] if path in sources else (workspace / path).read_text()
        sources[path] = observer.replace(text, old, new)

    errors = SAIL + "expression_errors.rs"
    start = "    let mut column_uses = std::collections::HashMap::new();\n    plan.apply_with_subqueries(|node| {\n        for expression in node.expressions() {"
    replace(errors, start, """    let mut column_uses = std::collections::HashMap::new();
    let count_clock = SPAN("detail.case_columns.count");
    plan.apply_with_subqueries(|node| {
        drop(SPAN("detail.case_columns.empty"));
        let owned = {
            let _materialization = SPAN("detail.case_columns.materialize");
            node.expressions()
        };
        for expression in owned {""".replace("SPAN", SPAN))
    replace(errors, "    // Each frame holds only the last child's output flags.",
            "    drop(count_clock);\n    // Each frame holds only the last child's output flags.")

    formatter = SAIL + "formatter.rs"
    start = '            "case" | "when" => {\n                let mut result = String::from("CASE");'
    replace(formatter, start, start.replace("let mut result", 'drop(SPAN("detail.case_name.empty"));\n                let _formatting = SPAN("detail.case_name.build");\n                let mut result').replace("SPAN", SPAN))

    query = SAIL + "resolver/query/mod.rs"
    marker = "        let mut has_hidden_columns = false;\n        for column in plan.schema().columns() {"
    replace(query, marker, """        let mut has_hidden_columns = false;
        drop(SPAN("detail.hidden.empty"));
        let _scan = SPAN("detail.hidden.check");
        let columns_to_check = {
            let _materialize = SPAN("detail.hidden.columns");
            plan.schema().columns()
        };
        for column in columns_to_check {""".replace("SPAN", SPAN))
    marker = "        if has_hidden_columns {\n            let plan = LogicalPlanBuilder::new(plan)"
    replace(query, marker, marker.replace("let plan", 'drop(SPAN("detail.hidden.removed"));\n            let plan').replace("SPAN", SPAN))

    project = SAIL + "resolver/query/project.rs"
    marker = "        let (input, expr) = self.rewrite_wildcard(input, expr, state)?;"
    replace(project, marker, marker + """
        let all_columns = expr.iter().all(|named| matches!(&named.expr, Expr::Column(_)));
        drop(SPAN("detail.rewriters.empty"));
        let rewriters = SPAN(if all_columns { "detail.rewriters.columns" } else { "detail.rewriters.other" });""".replace("SPAN", SPAN))
    marker = "        let (input, expr) = self.rewrite_projection::<WindowRewriter>(input, expr, state)?;"
    replace(project, marker, marker + "\n        drop(rewriters);")

    rename = "src/scan_rename_projections.rs"
    marker = "    let mut projections = Vec::with_capacity(width);"
    replace(rename, marker, """    drop(SPAN("detail.rename.empty"));
    let loop_clock = SPAN("detail.rename.ordinal_loop");
""".replace("SPAN", SPAN) + marker)
    marker = "    Projection::try_new_with_schema("
    replace(rename, marker, """    drop(loop_clock);
    if width >= 64 {
        {
            let _traversal = SPAN("detail.rename.fields_read");
            for index in 0..width {
                let fields = (
                    scan_schema.qualified_field(index).1.as_ref(),
                    table_rename.schema.qualified_field(index).1.as_ref(),
                    output.schema.qualified_field(index).1.as_ref(),
                );
                std::hint::black_box(fields);
            }
        }
        {
            let _comparisons = SPAN("detail.rename.fields_compare");
            for index in 0..width {
                let (scan, renamed, output) = std::hint::black_box((
                    scan_schema.qualified_field(index).1.as_ref(),
                    table_rename.schema.qualified_field(index).1.as_ref(),
                    output.schema.qualified_field(index).1.as_ref(),
                ));
                std::hint::black_box(scan.clone().with_name(renamed.name()) == *renamed);
                std::hint::black_box(scan.clone().with_name(output.name()) == *output);
            }
        }
    }
""".replace("SPAN", SPAN) + marker)
    return sources


def hooks(workspace, driver):
    sources, observed = snapshot(workspace, driver)
    return detail_sources(workspace, sources), observed


if __name__ == "__main__":
    with patch.object(observer, "snapshot_hooks", hooks), patch.object(observer, "__file__", __file__):
        runpy.run_path(str(Path(__file__).with_name("planning_group_b.py")), run_name="__main__")

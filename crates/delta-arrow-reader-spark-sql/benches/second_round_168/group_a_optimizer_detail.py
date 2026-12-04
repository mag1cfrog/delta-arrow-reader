"""Measure projection selection and distribution mapping inside the existing planning observer."""

from pathlib import Path
import runpy
import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
BENCHES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHES / "macos_rounds"))
import planning_observer as observer

snapshot = observer.snapshot_hooks
DEPS = "vendor/dependencies/"


def optimizer_sources(workspace, sources, driver):
    physical = DEPS + "datafusion-physical-optimizer/src/"
    root = physical + "lib.rs"
    sources[root] = (workspace / root).read_text() + "\n#[doc(hidden)]\npub mod planning_attribution;\n"
    sources[physical + "planning_attribution.rs"] = (workspace / "benches/planning_attribution/events.rs").read_text()
    for anchor, extra in (
        ("datafusion::optimizer::planning_attribution::reset();", "datafusion::physical_optimizer::planning_attribution::reset();"),
        ("events.extend(datafusion::optimizer::planning_attribution::take()?);", "events.extend(datafusion::physical_optimizer::planning_attribution::take()?);"),
    ):
        driver = observer.replace(driver, anchor, anchor + "\n    " + extra)

    path = physical + "enforce_distribution.rs"
    text = (workspace / path).read_text()
    start = "        let proj_exprs: Vec<_> = expr\n            .iter()"
    stop = "        let new_required = map_columns_before_projection(&requirements.data, &proj_exprs);"
    text = observer.replace(text, start, """        let no_keys = requirements.data.is_empty();
        drop(crate::planning_attribution::Span::new(if no_keys {
            "detail.distribution.empty_clock"
        } else { "detail.distribution.nonempty_clock" }));
        let mapping = crate::planning_attribution::Span::new(if no_keys {
            "detail.distribution.empty_mapping"
        } else { "detail.distribution.nonempty_mapping" });
""" + start)
    sources[path] = observer.replace(text, stop, stop + "\n        drop(proj_exprs);\n        drop(mapping);")

    path = DEPS + "datafusion-optimizer/src/optimize_projections/mod.rs"
    text = (workspace / path).read_text()
    anchor = "    let exprs_used = indices.get_at_indices(&expr);"
    sources[path] = observer.replace(text, anchor, """    let identity = indices.indices().iter().copied().eq(0..expr.len());
    drop(crate::planning_attribution::Span::new(if identity {
        "detail.selection.identity_clock"
    } else { "detail.selection.other_clock" }));
    let selection = crate::planning_attribution::Span::new(if identity {
        "detail.selection.identity_clone"
    } else { "detail.selection.other_clone" });
    let exprs_used = indices.get_at_indices(&expr);
    drop(selection);""")
    return sources, driver


def hooks(workspace, driver):
    sources, observed = snapshot(workspace, driver)
    return optimizer_sources(workspace, sources, observed)


if __name__ == "__main__":
    with patch.object(observer, "snapshot_hooks", hooks), patch.object(observer, "__file__", __file__):
        runpy.run_path(str(Path(__file__).with_name("planning_group_b.py")), run_name="__main__")

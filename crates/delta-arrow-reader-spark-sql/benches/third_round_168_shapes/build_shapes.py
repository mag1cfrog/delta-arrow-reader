"""Build a disposable plan-structure observer for the fixed #1807 product."""
import argparse
import json
import tarfile
import tempfile
import tomllib
from pathlib import Path
import sys
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "macos_baseline"))
import build

OPTIMIZER = "vendor/dependencies/datafusion-optimizer/src/"
SAIL = "vendor/sail/crates/sail-plan/src/physical_plan/mod.rs"
RECORD = "datafusion::optimizer::third_round_shape::record"
LOCAL = "crate::third_round_shape::record"


def patch_registry(workspace, scratch):
    package, = (row for row in tomllib.loads((workspace / "Cargo.lock").read_text())["package"]
                if row["name"] == "datafusion")
    name = "datafusion-" + package["version"]
    crate, = (Path.home() / ".cargo/registry/cache").glob(f"*/{name}.crate")
    assert build.digest(crate) == package["checksum"]
    with tarfile.open(crate) as source:
        source.extractall(scratch, filter="data")
    root = scratch / name
    lib = root / "src/lib.rs"
    lib.write_text(lib.read_text() + "\n/// Disposable physical shape observations.\npub mod third_round_physical;\n")
    lib.with_name("third_round_physical.rs").write_bytes((HERE / "physical_shape.rs").read_bytes())
    planner = lib.with_name("physical_planner.rs")
    code = planner.read_text()
    for anchor, statement in (
        ("        let plan = self\n            .create_initial_plan(logical_plan, session_state)",
         'datafusion_optimizer::third_round_shape::record("default.initial_physical_plan", logical_plan)?;'),
        ("        self.optimize_physical_plan(plan, session_state, |_, _| {})",
         'crate::third_round_physical::record("physical_optimizer", plan.as_ref());'),
        ("            new_plan = optimizer\n                .optimize_with_context",
         'crate::third_round_physical::record(&format!("physical_optimizer.rule/{}", optimizer.name()), new_plan.as_ref());'),
    ):
        code = build.replace(code, anchor, statement + "\n" + anchor)
    planner.write_text(code)
    return root


def inputs(workspace, paths):
    def add(path, anchor, code):
        target = workspace / path
        source = paths.get(target)
        if source is None:
            source = target.read_text()
        paths[target] = build.replace(source, anchor, code + "\n" + anchor)

    lib = workspace / OPTIMIZER / "lib.rs"
    paths[lib] = lib.read_text() + "\n/// Disposable plan structure observations.\npub mod third_round_shape;\n"
    paths[lib.with_name("third_round_shape.rs")] = (HERE / "logical_shape.rs").read_text()
    add(OPTIMIZER + "analyzer/mod.rs", "        // verify the logical plan required invariants",
        f'        {LOCAL}("analyzer", &plan)?;')
    add(OPTIMIZER + "analyzer/mod.rs", "            new_plan = rule\n                .analyze",
        f'            {LOCAL}(&format!("analyzer.rule/{{}}", rule.name()), &new_plan)?;')
    add(OPTIMIZER + "optimizer.rs", "        // verify LP is valid, before the first LP optimizer pass.",
        f'        {LOCAL}("logical_optimizer", &plan)?;')
    add(OPTIMIZER + "optimizer.rs", "                // If skipping failed rules, copy plan before attempting to rewrite",
        f'                {LOCAL}(&format!("logical_optimizer.rule/{{i}}/{{}}", rule.name()), &new_plan)?;')
    add(SAIL, "        let mut state = Cow::Borrowed(session_state);",
        f'        {RECORD}("sail.physical_planner", logical_plan)?;')
    add(SAIL, "        let runtime_plan = drop_declaration_inputs",
        f'        {RECORD}("sail.drop_declaration_inputs", &runtime_plan)?;')
    add(SAIL, "            align_result_metadata_for_execution(runtime_plan)?",
        f'            {RECORD}("sail.align_result_metadata", &runtime_plan)?;')
    add(SAIL, "        let physical =\n            DefaultPhysicalPlanner::",
        f'        {RECORD}("sail.default_planner_input", &runtime_plan)?;')
    add("src/lib.rs", "        let planning_input =\n            scan_rename_projections::",
        f'        {RECORD}("spark.resolver_output", &self.logical_plan)?;')
    add("src/lib.rs", "        let frame = DataFrame::new(state, planning_input);",
        f'        {RECORD}("spark.after_scan_rename_merge", &planning_input)?;')
    driver = "benches/planning_attribution/driver.rs"
    add(driver, "            let (physical, _, _, logical, _) =",
        "            datafusion::optimizer::third_round_shape::begin();")
    add(driver, '        let logical = trace\n            .then(|| logical_snapshot(frame.logical_plan(), None))',
        f'        {RECORD}("native.resolution_output", frame.logical_plan())?;')
    add("src/lib.rs", "        rename_physical_plan(physical, &self.column_names)",
        '        datafusion::third_round_physical::record("spark.output_rename", physical.as_ref());')
    return paths


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("checkout", "target", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    original = build.overlay
    with tempfile.TemporaryDirectory(dir=args.output.parent) as scratch:
        metadata = {}

        def overlay(workspace, targets):
            paths = inputs(workspace, original(workspace, targets))
            package = patch_registry(workspace, Path(scratch))
            config = workspace / ".cargo/config.toml"
            assert not config.exists()
            config.parent.mkdir(exist_ok=True)
            paths[config] = "paths = [" + json.dumps(str(package)) + "]\n"
            metadata.update({name: build.digest(package / "src" / name)
                             for name in ("lib.rs", "physical_planner.rs", "third_round_physical.rs")})
            return paths

        with patch.object(build, "overlay", overlay):
            build.build("af818a8681e3d3561a3b502351160c00824c5529", args.checkout.resolve(),
                        args.target.resolve(), args.output.resolve(), ("planning_attribution",))
    receipt = args.output / "receipt.json"
    data = json.loads(receipt.read_bytes())
    data["registry_observer"] = metadata
    receipt.write_text(json.dumps(data, indent=2) + "\n")

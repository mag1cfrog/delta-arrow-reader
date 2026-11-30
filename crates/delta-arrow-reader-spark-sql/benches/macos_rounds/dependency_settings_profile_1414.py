"""Measure argument preparation and kernel work in two locked DataFusion Spark UDFs."""
from pathlib import Path
import sys
import tarfile
from tempfile import TemporaryDirectory
from unittest.mock import patch

sys.dont_write_bytecode = True
import literal_settings_profile_1414 as literal

frozen = literal.frozen
sail_overlay = literal.overlay
NAME = "datafusion-spark-54.1.0"
SHA256 = "a1ccd16a6949503e56c084df1b90c8889db826ec9347d2f0f51a7837d6fa011e"
PHASES = ("invocation", "inner_kernel")


def overlay(workspace, targets, package):
    old, _ = sail_overlay(workspace, targets)
    driver = workspace / "benches/functions.rs"
    support = workspace / "tests/support/spark_results.rs"
    lib = workspace / "vendor/sail/crates/sail-function/src/lib.rs"
    replace = frozen.mac_build.replace
    paths = {driver: replace(old[driver], "use sail_function::dar_aggregate_probe;",
                             "use sail_plan::dar_aggregate_probe;"), support: old[support]}
    plan = workspace / "vendor/sail/crates/sail-plan/src/lib.rs"
    paths[plan] = plan.read_text() + "\npub use datafusion_spark::dar_aggregate_probe;\n"
    clocks = old[lib].removeprefix(lib.read_text()).replace("ScalarExpansion", "Invocation")
    package_lib = package / "src/lib.rs"
    package_lib.write_text(package_lib.read_text() + clocks)
    cargo, lock = (workspace / name for name in ("Cargo.toml", "Cargo.lock"))
    package_path = package.relative_to(workspace)
    paths[cargo] = replace(cargo.read_text(), "[patch.crates-io]",
                           f'[patch.crates-io]\ndatafusion-spark = {{ path = "{package_path}" }}')
    paths[cargo] = replace(paths[cargo], 'exclude = ["vendor/dependencies/*"]',
                           f'exclude = ["vendor/dependencies/*", "{package_path}"]')
    registry = 'source = "registry+https://github.com/rust-lang/crates.io-index"'
    paths[lock] = replace(lock.read_text(), f'name = "datafusion-spark"\nversion = "54.1.0"\n{registry}\nchecksum = "{SHA256}"',
                          'name = "datafusion-spark"\nversion = "54.1.0"')
    imports = "use crate::dar_aggregate_probe::{self as probe, Phase};\n"
    path = package / "src/function/json/json_tuple.rs"
    source = literal.add_import(path.read_text(), imports)
    source = replace(source, "        let arrays = ColumnarValue::values_to_arrays(&arg_values)?;",
                     """        let start = std::time::Instant::now();
        let arrays = ColumnarValue::values_to_arrays(&arg_values)?;
        let rows = arrays[0].len();""")
    source = replace(source, "let result = json_tuple_inner(&arrays, return_field.data_type())?;",
                     """let result = probe::time(Phase::InnerKernel, rows, || json_tuple_inner(&arrays, return_field.data_type()))?;
        probe::record(Phase::Invocation, start, rows);""")
    path.write_text(source)
    path = package / "src/function/math/width_bucket.rs"
    source = literal.add_import(path.read_text(), imports)
    source = replace(source, "        make_scalar_function(width_bucket_kern, vec![])(&args.args)",
                     """        probe::time(Phase::Invocation, args.number_rows, || {
            make_scalar_function(|arrays| probe::time(Phase::InnerKernel, arrays[0].len(),
                || width_bucket_kern(arrays)), vec![])(&args.args)
        })""")
    path.write_text(source)
    return paths, PHASES

def phase_result(records, rows):
    from statistics import median
    return {"invocation": median(r["invocation"][0] / rows for r in records),
            "inner_kernel": median(r["inner_kernel"][0] / rows for r in records),
            "argument_preparation": median((r["invocation"][0] - r["inner_kernel"][0]) / rows for r in records)}


def run(package=None):
    with patch.multiple(literal, overlay=lambda workspace, targets: overlay(workspace, targets, package),
                        phase_result=phase_result, __file__=__file__):
        literal.main()


if __name__ == "__main__":
    if sys.argv[1:2] == ["build"]:
        # build PROTOCOL WORKTREE TARGET OUTPUT ARCHIVE. The four preceding
        # arguments retain the common profile driver's order and checks.
        if len(sys.argv) != 7:
            raise SystemExit("build requires PROTOCOL WORKTREE TARGET OUTPUT ARCHIVE")
        archive = Path(sys.argv.pop()).resolve()
        p = frozen.cells.read(Path(sys.argv[2]))
        assert frozen.mac_build.digest(archive) == SHA256 == p["registry_archive_sha256"]
        scratch = Path(sys.argv[3]).resolve() / frozen.mac_build.WORKSPACE / "target"
        scratch.mkdir(exist_ok=True)
        with TemporaryDirectory(dir=scratch) as directory:
            with tarfile.open(archive) as source:
                source.extractall(directory, filter="data")
            run(Path(directory) / NAME)
    else:
        run()

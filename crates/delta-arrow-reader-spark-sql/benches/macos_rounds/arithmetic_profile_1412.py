"""Attribute native macOS checked integer and floating division work."""

import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import arithmetic_pair_1412 as arithmetic
import generator_pair_1411 as pair
from generator_profile_1411 import wrap_method
from literal_utc_profile_1409 import add_import, phase_result
import percentile_profile_1516 as profile

frozen = profile.frozen
base_overlay = profile.overlay
EXTRA = {
    **profile.EXTRA,
    "checked_integer": "CheckedInteger",
    "checked_integer_kernel": "CheckedIntegerKernel",
    "try_integer_fallback": "TryIntegerFallback",
    "physical_binary": "PhysicalBinary",
    "physical_cast": "PhysicalCast",
    "checked_divide": "CheckedDivide",
    "zero_divisor_check": "ZeroDivisorCheck",
    "nullif_kernel": "NullIfKernel",
}


def overlay(workspace, targets):
    instrumented, phases = base_overlay(workspace, targets)
    retained = ("benches/functions.rs", "tests/support/spark_results.rs",
                "vendor/dependencies/datafusion-physical-expr/src/aggregate.rs")
    paths = {workspace / name: instrumented[workspace / name] for name in retained}
    expr = workspace / "vendor/dependencies/datafusion-physical-expr/src"
    imports = "use crate::aggregate::dar_aggregate_probe::{self as probe, Phase};\n"
    replace = frozen.mac_build.replace
    for file, name, phase in (("binary.rs", "BinaryExpr", "PhysicalBinary"),
                              ("cast.rs", "CastExpr", "PhysicalCast")):
        source = expr / "expressions" / file
        paths[source] = wrap_method(
            add_import(source.read_text(), imports),
            f"impl PhysicalExpr for {name}", "fn evaluate(", phase, "batch.num_rows()",
        )

    dispatch = expr / "scalar_function.rs"
    source = add_import(dispatch.read_text(), imports)
    source = replace(source, "        let mut output = if retain_row_errors {",
                     """        let started = (self.name == "nullif").then(std::time::Instant::now);
        let mut output = if retain_row_errors {""")
    paths[dispatch] = replace(source, "        let rows = output\n",
                              """        if let Some(started) = started {
            probe::record(Phase::NullIfKernel, started, batch.num_rows());
        }
        let rows = output
""")

    integer = workspace / "vendor/sail/crates/sail-function/src/scalar/math/spark_checked_arithmetic.rs"
    source = add_import(integer.read_text(), profile.IMPORT)
    old = "apply(left, right, kernel)"
    assert source.count(old) == 2
    source = source.replace(old, "probe::time(Phase::CheckedIntegerKernel, args.number_rows, || {"
                            " apply(left, right, kernel) })")
    source = replace(source, "            return make_scalar_function(",
                     "            return probe::time(Phase::TryIntegerFallback, args.number_rows, || {\n"
                     "                make_scalar_function(")
    source = replace(source, "            )(&args.args);",
                     "                )(&args.args)\n            });")
    paths[integer] = wrap_method(
        source, "impl ScalarUDFImpl for SparkCheckedArithmetic", "fn invoke_with_args(",
        "CheckedInteger", "args.number_rows",
    )

    divide = workspace / "vendor/sail/crates/sail-plan/src/function/scalar/math.rs"
    source = add_import(divide.read_text(), profile.IMPORT)
    source = replace(source, "            check_float_divisor::<Float64Type>(left, right)?;",
                     """            probe::time(Phase::ZeroDivisorCheck, input.number_rows, || {
                check_float_divisor::<Float64Type>(left, right)
            })?;""")
    paths[divide] = wrap_method(
        source, "impl datafusion_expr::ScalarUDFImpl for SparkCheckedDivide", "fn invoke_with_args(",
        "CheckedDivide", "input.number_rows",
    )
    return paths, phases


def preflight(args, protocol, receipt, cases):
    args.output.mkdir()
    deadline = time.monotonic() + protocol["preflight_seconds"]
    prior = {}
    for name, sha in protocol["references"].items():
        source = frozen.BENCHES / "reports" / name
        assert frozen.mac_build.digest(source) == sha
        record = frozen.cells.read(source)
        assert record["releases"]["staging"]["source"] == protocol["source"]
        prior.update({key: row["staging"] for key, row in record["observations"].items()})
    observations = {}
    for case in cases:
        key = case["id"]
        row = pair.observe(
            args.release / "functions", arithmetic.MANIFEST, key, frozen.MODES, 1_000_000,
            args.output / key, deadline, protocol["preflight_process_seconds"],
        )
        assert pair.agrees(prior[key], row, frozen.MODES), key
        assert row["modes"] == prior[key]["modes"], key
        observations[key] = {**row, "status": "eligible", "types": row["modes"]["native"]["types"]}
    frozen.cells.write(args.output / "proof.json", {
        "protocol_sha256": frozen.mac_build.digest(args.protocol),
        "release": receipt, "cases": observations,
    })


if __name__ == "__main__":
    with (
        patch.multiple(profile, EXTRA=EXTRA, overlay=overlay, phase_result=phase_result, __file__=__file__),
        patch.multiple(frozen, MANIFEST=arithmetic.MANIFEST, preflight=preflight),
    ):
        profile.main()

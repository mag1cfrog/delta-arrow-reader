"""Attribute native macOS LIKE selection and comparison work."""

import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import arithmetic_null_selection_1412 as selection
import generator_pair_1411 as pair
from generator_profile_1411 import wrap_method
from literal_utc_profile_1409 import add_import, phase_result
import percentile_profile_1516 as profile
from remaining_pair_1413 import HISTORY

frozen = profile.frozen
MANIFEST = HISTORY / "manifest.json"
base_overlay = profile.overlay
EXTRA = {
    "first_null_selection": "FirstNullSelection",
    "input_filter": "InputFilter",
    "selected_right": "SelectedRight",
    "output_scatter": "OutputScatter",
    "spark_like": "SparkLike",
    "like_prepare": "LikePrepare",
    "spark_like_compare": "SparkLikeCompare",
    "native_like": "NativeLike",
    "native_like_compare": "NativeLikeCompare",
}


def base_paths(workspace, targets):
    instrumented, phases = base_overlay(workspace, targets)
    retained = ("benches/functions.rs", "tests/support/spark_results.rs",
                "vendor/dependencies/datafusion-physical-expr/src/aggregate.rs")
    paths = {workspace / name: instrumented[workspace / name] for name in retained}
    dispatch = workspace / "vendor/dependencies/datafusion-physical-expr/src/scalar_function.rs"
    imports = "use crate::aggregate::dar_aggregate_probe::{self as probe, Phase};\n"
    paths[dispatch] = add_import(dispatch.read_text(), imports)
    return paths, phases


def overlay(workspace, targets):
    with patch.object(selection.arithmetic, "overlay", base_paths):
        paths, phases = selection.overlay(workspace, targets)
    replace = frozen.mac_build.replace
    spark = workspace / "vendor/sail/crates/sail-function/src/scalar/predicate/spark_like.rs"
    source = add_import(spark.read_text(), profile.IMPORT)
    source = replace(
        source,
        "        let [source, pattern] = self.native_like_args(source, pattern, source_nulls.as_ref())?;",
        """        let [source, pattern] = probe::time(Phase::LikePrepare, args.number_rows, || {
            self.native_like_args(source, pattern, source_nulls.as_ref())
        })?;""",
    )
    source = replace(source, "        apply_cmp(Operator::LikeMatch, &source, &pattern)",
                     """        probe::time(Phase::SparkLikeCompare, args.number_rows, || {
            apply_cmp(Operator::LikeMatch, &source, &pattern)
        })""")
    paths[spark] = wrap_method(
        source, "impl ScalarUDFImpl for SparkLike", "fn invoke_with_args(",
        "SparkLike", "args.number_rows",
    )

    native = workspace / "vendor/dependencies/datafusion-physical-expr/src/expressions/like.rs"
    imports = "use crate::aggregate::dar_aggregate_probe::{self as probe, Phase};\n"
    source = add_import(native.read_text(), imports)
    source = replace(source, "            (false, false) => apply_cmp(Operator::LikeMatch, &lhs, &rhs),",
                     """            (false, false) => probe::time(Phase::NativeLikeCompare, batch.num_rows(), || {
                apply_cmp(Operator::LikeMatch, &lhs, &rhs)
            }),""")
    paths[native] = wrap_method(source, "impl PhysicalExpr for LikeExpr", "fn evaluate(",
                               "NativeLike", "batch.num_rows()")
    return paths, phases


def preflight(args, protocol, receipt, cases):
    args.output.mkdir()
    deadline = time.monotonic() + protocol["preflight_seconds"]
    reference = frozen.BENCHES / "reports/result-names-1413-macos-preflight.json"
    assert frozen.mac_build.digest(reference) == protocol["reference_sha256"]
    prior = frozen.cells.read(reference)
    assert prior["releases"]["staging"]["source"] == protocol["source"]
    observations = {}
    for case in cases:
        key = case["id"]
        old = prior["observations"][key]["staging"]
        new = pair.observe(args.release / "functions", MANIFEST, key, frozen.MODES,
                           1_000_000, args.output / key, deadline, protocol["preflight_process_seconds"])
        assert pair.agrees(old, new, frozen.MODES) and new["modes"] == old["modes"], key
        observations[key] = {**new, "status": "eligible", "types": new["modes"]["native"]["types"]}
    frozen.cells.write(args.output / "proof.json", {
        "protocol_sha256": frozen.mac_build.digest(args.protocol), "release": receipt, "cases": observations,
    })


if __name__ == "__main__":
    with (
        patch.multiple(profile, EXTRA=EXTRA, overlay=overlay, phase_result=phase_result, __file__=__file__),
        patch.multiple(frozen, MANIFEST=MANIFEST, preflight=preflight),
    ):
        profile.main()

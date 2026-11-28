"""Measure the NANVL argument and ENCODE buffer phases on macOS."""

import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import generator_pair_1411 as generator
from generator_profile_1411 import wrap_method
from literal_utc_profile_1409 import add_import, phase_result
import percentile_profile_1516 as profile

frozen = profile.frozen
base_overlay = profile.overlay
EXTRA = {
    **profile.EXTRA,
    "nanvl_right_arg": "NanvlRightArg",
    "nanvl_invoke": "NanvlInvoke",
    "nanvl_buffer_guard": "NanvlBufferGuard",
    "nanvl_native_fallback": "NanvlNativeFallback",
    "case_evaluate": "CaseEvaluate",
    "encode_invoke": "EncodeInvoke",
    "encode_null_ranges": "EncodeNullRanges",
    "encode_utf8_cast": "EncodeUtf8Cast",
}


def overlay(workspace, targets):
    instrumented, phases = base_overlay(workspace, targets)
    expr = workspace / "vendor/dependencies/datafusion-physical-expr/src"
    imports = "use crate::aggregate::dar_aggregate_probe::{self as probe, Phase};\n"
    retained = ("benches/functions.rs", "tests/support/spark_results.rs")
    paths = {workspace / name: instrumented[workspace / name] for name in retained}
    paths[expr / "aggregate.rs"] = instrumented[expr / "aggregate.rs"]
    replace = frozen.mac_build.replace

    eager = expr / "scalar_function.rs"
    source = add_import(eager.read_text(), imports)
    source = replace(source, """        for expr in &self.args {
            let prefix_batch;""", """        for (index, expr) in self.args.iter().enumerate() {
            let started = (self.name == "nanvl" && index == 1).then(std::time::Instant::now);
            let prefix_batch;""")
    source = replace(source, """            if retain_row_errors {
                output.validate(rows)?;
            }""", """            if let Some(started) = started {
                probe::record(Phase::NanvlRightArg, started, input.num_rows());
            }
            if retain_row_errors {
                output.validate(rows)?;
            }""")
    paths[eager] = replace(source, """        for expr in &self.args[1..] {
            args.push(expr.evaluate(batch)?);
        }
        self.invoke_evaluated(batch, args)""", """        for (index, expr) in self.args[1..].iter().enumerate() {
            let started = (self.name == "nanvl" && index == 0).then(std::time::Instant::now);
            let result = expr.evaluate(batch)?;
            if let Some(started) = started {
                probe::record(Phase::NanvlRightArg, started, batch.num_rows());
            }
            args.push(result);
        }
        self.invoke_evaluated(batch, args)""")

    case = expr / "expressions/case.rs"
    paths[case] = wrap_method(
        add_import(case.read_text(), imports), "impl PhysicalExpr for CaseExpr", "fn evaluate(",
        "CaseEvaluate", "batch.num_rows()",
    )
    nanvl = workspace / "vendor/sail/crates/sail-plan/src/function/scalar/conditional/nanvl.rs"
    source = add_import(nanvl.read_text(), profile.IMPORT)
    source = replace(
        source, "&& left_buffer_has_result(values)",
        "&& probe::time(Phase::NanvlBufferGuard, values.len(), || left_buffer_has_result(values))",
    )
    source = replace(source, "        self.native.invoke_with_args(args)",
                     """        probe::time(Phase::NanvlNativeFallback, args.number_rows, || {
            self.native.invoke_with_args(args)
        })""")
    paths[nanvl] = wrap_method(
        source, "impl ScalarUDFImpl for SparkNanvl", "fn invoke_with_args",
        "NanvlInvoke", "args.number_rows",
    )

    encode = workspace / "vendor/sail/crates/sail-function/src/scalar/string/spark_encode_decode.rs"
    source = add_import(encode.read_text(), profile.IMPORT)
    source = replace(source, """                                && let Ok(encoded) = cast(string_array.as_ref(), &binary_type)""",
                     """                                && let Ok(encoded) = probe::time(
                                    Phase::EncodeUtf8Cast, string_array.len(),
                                    || cast(string_array.as_ref(), &binary_type),
                                )""")
    source = replace(source, """    array.nulls().is_none_or(|nulls| {
        nulls.null_count() == 0
            || nulls
                .iter()
                .zip(array.value_offsets().windows(2))
                .all(|(valid, offsets)| valid || offsets[0] == offsets[1])
    })""", """    probe::time(Phase::EncodeNullRanges, array.len(), || {
        array.nulls().is_none_or(|nulls| {
            nulls.null_count() == 0
                || nulls
                    .iter()
                    .zip(array.value_offsets().windows(2))
                    .all(|(valid, offsets)| valid || offsets[0] == offsets[1])
        })
    })""")
    paths[encode] = wrap_method(
        source, "impl ScalarUDFImpl for SparkEncode", "fn invoke_with_args",
        "EncodeInvoke", "args.number_rows",
    )
    return paths, phases


def preflight(args, protocol, receipt, cases):
    args.output.mkdir()
    deadline = time.monotonic() + protocol["preflight_seconds"]
    prior = frozen.BENCHES / "reports/scalars-1411-macos-profile-reference.json"
    assert frozen.mac_build.digest(prior) == protocol["reference_sha256"]
    reference = frozen.cells.read(prior)
    assert reference["release"]["source"] == protocol["source"]
    observations = {}
    for case in cases:
        key = case["id"]
        row = generator.observe(
            args.release / "functions", generator.MANIFEST, key, frozen.MODES, 1_000_000,
            args.output / key, deadline, protocol["preflight_process_seconds"],
        )
        assert generator.agrees(reference["cases"][key], row, frozen.MODES), key
        assert row["modes"] == reference["cases"][key]["modes"], key
        observations[key] = {**row, "status": "eligible", "types": row["modes"]["native"]["types"]}
    frozen.cells.write(args.output / "proof.json", {
        "protocol_sha256": frozen.mac_build.digest(args.protocol),
        "release": receipt, "cases": observations,
    })


if __name__ == "__main__":
    with (
        patch.multiple(profile, EXTRA=EXTRA, overlay=overlay, phase_result=phase_result, __file__=__file__),
        patch.multiple(frozen, MANIFEST=generator.MANIFEST, preflight=preflight),
    ):
        profile.main()

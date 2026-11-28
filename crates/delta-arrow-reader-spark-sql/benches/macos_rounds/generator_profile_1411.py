"""Measure the executed INLINE and INLINE_OUTER phases on macOS."""

import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import generator_pair_1411 as generator
from literal_utc_profile_1409 import add_import, phase_result
import percentile_profile_1516 as profile

frozen = profile.frozen
base_overlay = profile.overlay
EXTRA = {
    **profile.EXTRA,
    "outer_empty": "OuterEmpty",
    "outer_case": "OuterCase",
    "struct_field": "StructField",
    "unnest_batch": "UnnestBatch",
    "list_lengths": "ListLengths",
    "flatten_list": "FlattenList",
    "repeat_indices": "RepeatIndices",
    "repeat_columns": "RepeatColumns",
}


def wrap_method(source, after, name, phase, rows):
    start = source.index(name, source.index(after))
    body = source.index(" {\n", start) + 3
    end = source.index("\n    }", body)
    return (
        source[:body] + f"        probe::time(Phase::{phase}, {rows}, || {{\n"
        + "".join(f"    {line}" if line.strip() else line
                  for line in source[body:end].splitlines(keepends=True))
        + "\n        })" + source[end:]
    )


def overlay(workspace, targets):
    instrumented, phases = base_overlay(workspace, targets)
    retained = ("benches/functions.rs", "tests/support/spark_results.rs",
                "vendor/dependencies/datafusion-physical-expr/src/aggregate.rs")
    paths = {workspace / name: instrumented[workspace / name] for name in retained}
    replace = frozen.mac_build.replace
    scalar = workspace / "vendor/sail/crates/sail-function/src/scalar"
    for file, udf, phase in (("explode.rs", "InlineOuterListEmpty", "OuterEmpty"),
                             ("array_struct_field.rs", "ArrayStructField", "StructField")):
        path = scalar / file
        paths[path] = wrap_method(
            add_import(path.read_text(), profile.IMPORT),
            f"impl ScalarUDFImpl for {udf}", "fn invoke_with_args", phase, "args.number_rows",
        )

    case = workspace / "vendor/dependencies/datafusion-physical-expr/src/expressions/case.rs"
    paths[case] = replace(
        add_import(case.read_text(), "use crate::aggregate::dar_aggregate_probe::{self as probe, Phase};\n"),
        "                self.case_column_or_null(batch)",
        """                probe::time(Phase::OuterCase, batch.num_rows(), || {
                    self.case_column_or_null(batch)
                })""",
    )
    unnest = workspace / "vendor/dependencies/datafusion-physical-plan/src/unnest.rs"
    source = add_import(
        unnest.read_text(),
        "use datafusion_physical_expr::aggregate::dar_aggregate_probe::{self as probe, Phase};\n",
    )
    source = replace(source, """                    let result = build_batch(
                        &batch,
                        &self.schema,
                        &self.list_type_columns,
                        &self.struct_column_indices,
                        &self.options,
                    )?;""", """                    let result = probe::time(Phase::UnnestBatch, batch.num_rows(), || {
                        build_batch(
                            &batch,
                            &self.schema,
                            &self.list_type_columns,
                            &self.struct_column_indices,
                            &self.options,
                        )
                    })?;""")
    for phase, before, after in (
        ("ListLengths", "find_longest_length(&arrs_to_unnest, options)?", True),
        ("FlattenList", "unnest_list_arrays(arrs_to_unnest.as_ref(), unnested_length, total_length)?", True),
        ("RepeatIndices", "create_take_indices(unnested_length, total_length)", False),
        ("RepeatColumns", "repeat_arrs_from_indices(batch, &take_indices, &repeat_mask)?", True),
    ):
        call = before.removesuffix("?")
        source = replace(
            source, before,
            f"probe::time(Phase::{phase}, batch[0].len(), || {{\n        {call}\n    }})"
            + ("?" if after else ""),
        )
    paths[unnest] = source
    return paths, phases


def preflight(args, protocol, receipt, cases):
    args.output.mkdir()
    deadline = time.monotonic() + protocol["preflight_seconds"]
    prior_path = frozen.BENCHES / "reports/inline-1411-macos-archived-preflight.json"
    assert frozen.mac_build.digest(prior_path) == protocol["reference_sha256"]
    prior = frozen.cells.read(prior_path)["observations"]
    observations = {}
    for case in cases:
        key = case["id"]
        reference = prior[key]["candidate"]
        row = generator.observe(
            args.release / "functions", generator.MANIFEST, key, frozen.MODES,
            reference["output_rows"], args.output / key, deadline, protocol["preflight_process_seconds"],
        )
        assert generator.agrees(reference, row, frozen.MODES), key
        assert row["modes"] == reference["modes"], key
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

"""Measure the checked arithmetic's first-NULL selection on macOS."""

import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
import arithmetic_profile_1412 as arithmetic
from literal_utc_profile_1409 import phase_result
import percentile_profile_1516 as profile

frozen = profile.frozen
EXTRA = {
    **arithmetic.EXTRA,
    "first_null_selection": "FirstNullSelection",
    "input_filter": "InputFilter",
    "selected_right": "SelectedRight",
    "output_scatter": "OutputScatter",
}


def overlay(workspace, targets):
    paths, phases = arithmetic.overlay(workspace, targets)
    dispatch = workspace / "vendor/dependencies/datafusion-physical-expr/src/scalar_function.rs"
    source = paths[dispatch]
    replace = frozen.mac_build.replace
    source = replace(source, """                        let mask = BooleanArray::new(nulls.inner().clone(), None);
                        let selected = filter_record_batch(batch, &mask)?;""", """                        let selection_started = std::time::Instant::now();
                        let mask = BooleanArray::new(nulls.inner().clone(), None);
                        let selected = probe::time(Phase::InputFilter, batch.num_rows(), || {
                            filter_record_batch(batch, &mask)
                        })?;""")
    source = replace(source, """                        for expr in &self.args[1..] {
                            args.push(expr.evaluate(&selected)?);
                        }""", """                        let right_started = std::time::Instant::now();
                        for expr in &self.args[1..] {
                            args.push(expr.evaluate(&selected)?);
                        }
                        probe::record(Phase::SelectedRight, right_started, selected.num_rows());""")
    paths[dispatch] = replace(source, """                        return Ok(ColumnarValue::Array(scatter(
                            &mask,
                            result.as_ref(),
                        )?));""", """                        let expanded = probe::time(Phase::OutputScatter, batch.num_rows(), || {
                            scatter(&mask, result.as_ref())
                        })?;
                        probe::record(Phase::FirstNullSelection, selection_started, batch.num_rows());
                        return Ok(ColumnarValue::Array(expanded));""")
    return paths, phases


if __name__ == "__main__":
    with (
        patch.multiple(profile, EXTRA=EXTRA, overlay=overlay, phase_result=phase_result, __file__=__file__),
        patch.multiple(frozen, MANIFEST=arithmetic.arithmetic.MANIFEST, preflight=arithmetic.preflight),
    ):
        profile.main()

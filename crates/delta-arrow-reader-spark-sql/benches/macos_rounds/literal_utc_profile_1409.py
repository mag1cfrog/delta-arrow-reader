"""Measure the literal UTC conversion and timestamp lambda phases on macOS."""

from statistics import median
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import paired_restricted_1516 as pair
import percentile_profile_1516 as profile

frozen = profile.frozen
EXTRA = {
    **profile.EXTRA,
    "utc_conversion": "UtcConversion",
    "utc_internal_tag": "UtcInternalTag",
    "timestamp_tag_cast": "TimestampTagCast",
    "timestamp_untag_cast": "TimestampUntagCast",
    "utc_lambda_setup": "UtcLambdaSetup",
    "utc_timestamp_lambda": "UtcTimestampLambda",
    "utc_lazy_result": "UtcLazyResult",
    "timestamp_to_ntz": "TimestampToNtz",
}
base_overlay = profile.overlay


def add_import(source, import_line):
    at = source.index("\nuse ") + 1
    return source[:at] + import_line + source[at:]


def overlay(workspace, targets):
    instrumented, phases = base_overlay(workspace, targets)
    expr = workspace / "vendor/dependencies/datafusion-physical-expr/src"
    imports = "use crate::aggregate::dar_aggregate_probe::{self as probe, Phase};\n"
    retained = ("benches/functions.rs", "tests/support/spark_results.rs")
    paths = {workspace / name: instrumented[workspace / name] for name in retained}
    paths[expr / "aggregate.rs"] = instrumented[expr / "aggregate.rs"]
    replace = frozen.mac_build.replace

    sail = workspace / "vendor/sail/crates/sail-function/src/scalar/datetime/convert_tz.rs"
    source = add_import(sail.read_text(), profile.IMPORT)
    source = replace(
        source,
        """        make_scalar_function(
            |args| convert_tz_inner(args, self),
            [Hint::AcceptsSingular].repeat(args.args.len()),
        )(args.args.as_slice())""",
        """        probe::time(Phase::UtcConversion, args.number_rows, || {
            make_scalar_function(
                |args| convert_tz_inner(args, self),
                [Hint::AcceptsSingular].repeat(args.args.len()),
            )(args.args.as_slice())
        })""",
    )
    source = replace(
        source,
        "    match strict_timestamp_cast(&local, &data_type) {",
        """    match probe::time(Phase::UtcInternalTag, local.len(), || {
        strict_timestamp_cast(&local, &data_type)
    }) {""",
    )
    paths[sail] = replace(
        source,
        """            let value = timestamp.evaluate(&[&dummy], |captures| Ok(captures.to_vec()))?;
            return Ok(ColumnarValue::Array(value.into_array(args.number_rows)?));""",
        """            let value = probe::time(Phase::UtcTimestampLambda, args.number_rows, || {
                timestamp.evaluate(&[&dummy], |captures| Ok(captures.to_vec()))
            })?;
            let array = probe::time(Phase::UtcLazyResult, args.number_rows, || {
                value.into_array(args.number_rows)
            })?;
            return Ok(ColumnarValue::Array(array));""",
    )

    cast = expr / "expressions/cast.rs"
    paths[cast] = replace(
        add_import(cast.read_text(), imports),
        "        value.cast_to(self.cast_type(), Some(&self.cast_options))",
        """        let cast = || value.cast_to(self.cast_type(), Some(&self.cast_options));
        let phase = match self.cast_type() {
            DataType::Timestamp(_, Some(_)) => Some(Phase::TimestampTagCast),
            DataType::Timestamp(_, None) => Some(Phase::TimestampUntagCast),
            _ => None,
        };
        phase.map_or_else(&cast, |phase| probe::time(phase, batch.num_rows(), &cast))""",
    )

    higher = expr / "higher_order_function.rs"
    source = add_import(higher.read_text(), imports)
    source = replace(
        source,
        "        let mut arg_fields = Vec::with_capacity(self.args.len());",
        """        let started = (self.name == "convert_tz_lazy").then(std::time::Instant::now);
        let mut arg_fields = Vec::with_capacity(self.args.len());""",
    )
    paths[higher] = replace(
        source, "        let input_empty = args.is_empty();",
        """        if let Some(started) = started {
            probe::record(Phase::UtcLambdaSetup, started, batch.num_rows());
        }
        let input_empty = args.is_empty();""",
    )

    scalar = expr / "scalar_function.rs"
    source = add_import(scalar.read_text(), imports)
    source = replace(
        source, "        let mut output = if retain_row_errors {",
        """        let started = (self.name == "spark_timestamp_to_ntz").then(std::time::Instant::now);
        let mut output = if retain_row_errors {""",
    )
    paths[scalar] = replace(
        source, "        let rows = output\n",
        """        if let Some(started) = started {
            probe::record(Phase::TimestampToNtz, started, batch.num_rows());
        }
        let rows = output
""",
    )
    return paths, phases


def preflight(args, protocol, receipt, cases):
    args.output.mkdir()
    deadline = time.monotonic() + protocol["preflight_seconds"]
    observations = {}
    for case in cases:
        key = case["id"]
        row = pair.verify_results(args.release / "functions", pair.FULL, key, "full",
                                  args.output / "plans", deadline, protocol)
        assert "reason" not in row
        modes = row["modes"]
        native = modes["native"]
        assert all(modes[mode][field] == native[field]
                   for mode in frozen.MODES[1:] for field in ("types", "rows_sha256"))
        observations[key] = {**row, "status": "eligible", "types": native["types"]}
    frozen.cells.write(args.output / "proof.json", {
        "protocol_sha256": frozen.mac_build.digest(args.protocol),
        "release": receipt, "cases": observations,
    })


def phase_result(records, rows):
    return {name: median(record[name][0] / rows for record in records) for name in records[0]}


if __name__ == "__main__":
    with (
        patch.multiple(profile, EXTRA=EXTRA, overlay=overlay, phase_result=phase_result, __file__=__file__),
        patch.multiple(frozen, MANIFEST=pair.FULL, preflight=preflight),
    ):
        profile.main()

"""Profile UTC metadata work for the source-only typed DATE_FORMAT statement."""

from statistics import median
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import paired_restricted_1516 as pair
import percentile_profile_1516 as profile

MODES = ("spark-off", "spark-on")
EXTRA = {**profile.EXTRA, "utc_metadata": "UtcMetadata", "typed_formatter": "TypedFormatter"}
SOURCE = "vendor/sail/crates/sail-function/src/scalar/datetime/spark_date_format.rs"
base_overlay = profile.overlay


def overlay(workspace, targets):
    instrumented, phases = base_overlay(workspace, targets)
    expr = workspace / "vendor/dependencies/datafusion-physical-expr/src"
    retained = ("benches/functions.rs", "tests/support/spark_results.rs")
    paths = {workspace / name: instrumented[workspace / name] for name in retained}
    paths[expr / "aggregate.rs"] = instrumented[expr / "aggregate.rs"]
    source = workspace / SOURCE
    text = source.read_text()
    replace = profile.frozen.mac_build.replace
    import_at = text.index("\nuse ") + 1
    text = text[:import_at] + profile.IMPORT + text[import_at:]
    text = replace(
        text,
        """                        format_timestamp_array_microsecond(&array, tz.as_ref(), &format)?""",
        """                        probe::time(Phase::TypedFormatter, array.len(), || {
                            format_timestamp_array_microsecond(&array, tz.as_ref(), &format)
                        })?""",
    )
    text = replace(
        text,
        """        Some(tz_str) => {
            let tz = tz_str""",
        """        Some(tz_str) => {
            let utc_started = (tz_str.as_ref() == "UTC").then(std::time::Instant::now);
            let tz = tz_str""",
    )
    text = replace(
        text,
        """            let abbreviation = named_abbreviation.or(fixed_name.as_deref());
            format.format(DateTimeFormatInput {""",
        """            let abbreviation = named_abbreviation.or(fixed_name.as_deref());
            if let Some(started) = utc_started {
                probe::record(Phase::UtcMetadata, started, 1);
            }
            format.format(DateTimeFormatInput {""",
    )
    paths[source] = text
    return paths, phases


def preflight(args, protocol, receipt, cases):
    case, = cases
    key = case["id"]
    args.output.mkdir()
    result = pair.verify_results(
        args.release / "functions", profile.frozen.MANIFEST, key, "full",
        args.output / "rows", time.monotonic() + protocol["preflight_seconds"], protocol,
    )
    assert "reason" not in result
    rows = result["input_rows"]
    assert rows == result["output_rows"] == 1_000_000
    modes = result["modes"]
    assert modes["spark-off"]["types"] == modes["spark-on"]["types"]
    assert modes["spark-off"]["rows_sha256"] == modes["spark-on"]["rows_sha256"]
    assert modes["native"]["rows_sha256"] != modes["spark-off"]["rows_sha256"]
    cell = {"status": "eligible", "input_rows": rows, "output_rows": rows,
            "types": modes["spark-off"]["types"], "modes": modes}
    profile.frozen.cells.write(args.output / "proof.json", {
        "protocol_sha256": profile.frozen.mac_build.digest(args.protocol),
        "release": receipt, "cases": {key: cell},
    })


def phase_result(records, rows):
    return {name: median(record[name][0] / rows for record in records) for name in records[0]}


if __name__ == "__main__":
    with patch.multiple(profile, EXTRA=EXTRA, overlay=overlay, phase_result=phase_result, __file__=__file__):
        if len(sys.argv) > 1 and sys.argv[1] == "measure":
            with patch.object(profile.frozen, "MODES", MODES):
                profile.main()
        else:
            with patch.object(profile.frozen, "preflight", preflight):
                profile.main()

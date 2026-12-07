"""Time the Utf8View parser and array collector once per batch in the disposable SF1 driver."""
from pathlib import Path
from unittest.mock import patch
import json
import sys

sys.dont_write_bytecode = True
import string_profile as clocks


def observed_sources(workspace, targets):
    build = clocks.build
    paths = clocks.base_overlay(workspace, targets)
    common = workspace / "vendor/dependencies/datafusion-common/src/lib.rs"
    clock = clocks.INSTRUMENT["CLOCKS"].replace("dar_aggregate_probe", "second_round_probe")
    paths[common] = common.read_text() + clock.replace("PHASES", "TimestampArray, EmptyClock").replace("PHASE_COUNT", "2")
    source = workspace / "vendor/sail/crates/sail-function/src/scalar/datetime/spark_timestamp.rs"
    code = clocks.INSTRUMENT["add_import"](source.read_text(), clocks.IMPORT)
    start = "DataType::Utf8View => as_string_view_array(&array)?"
    end = '                    _ => return exec_err!("expected string array for `timestamp`"),'
    assert code.count(start) == code.count(end) == 1
    left, tail = code.split(start)
    expr, right = tail.split(end)
    assert expr.rstrip().endswith(".collect::<Result<_>>()?,")
    paths[source] = (left + """DataType::Utf8View => {
                        probe::time(Phase::EmptyClock, array.len(), || ());
                        let started = std::time::Instant::now();
                        let result = as_string_view_array(&array)?"""
                     + expr.rstrip().removesuffix(",") + """;
                        probe::record(Phase::TimestampArray, started, array.len());
                        result
                    }
""" + end + right)
    ex = workspace / "benches/execution.rs"
    text = build.replace(paths[ex], "    let query_started = Instant::now();",
                         "    datafusion::common::second_round_probe::take();\n    let query_started = Instant::now();")
    paths[ex] = build.replace(text, '"planning_ns":planning_ns,',
                              '"timestamp_phases":datafusion::common::second_round_probe::take(),"planning_ns":planning_ns,')
    return paths


if __name__ == "__main__":
    source, workspace, target, output = sys.argv[1:]
    folder = Path(output)
    with patch.object(clocks.build, "overlay", observed_sources):
        clocks.build.build(source, Path(workspace), Path(target), folder, ("execution",))
    receipt = folder / "receipt.json"
    info = json.loads(receipt.read_bytes())
    info["timestamp_observer_sha256"] = clocks.build.digest(Path(__file__))
    receipt.write_text(json.dumps(info, indent=2) + "\n")

"""Measure scalar argument expansion in the six Spark SQL settings cases."""

import argparse
from pathlib import Path
import runpy
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import generator_pair_1411 as pair
import percentile_profile_1516 as profile
from literal_utc_profile_1409 import add_import, phase_result

frozen = profile.frozen
MODES = ("spark-off", "spark-on")
PHASES = ("scalar_expansion", "inner_kernel")
MANIFEST = frozen.BENCHES / "functions/manifest.json"


def overlay(workspace, targets):
    paths = frozen.restricted_overlay(workspace, targets)
    sail = workspace / "vendor/sail/crates/sail-function/src"
    instrument = runpy.run_path(str(workspace / "benches/window_aggregates_1408/instrument.py"))
    replace = instrument["replace"]
    lib = sail / "lib.rs"
    clocks = instrument["CLOCKS"].replace("PHASE_COUNT", "2").replace("PHASES", "ScalarExpansion, InnerKernel")
    paths[lib] = lib.read_text() + clocks

    # Copy the locked factory into the scratch module so the clock can surround
    # the actual scalar conversion without changing other UDFs or the input.
    utils = workspace / "vendor/dependencies/datafusion-functions/src/utils.rs"
    source = utils.read_text().split("pub fn make_scalar_function", 1)[1].split("/// Computes a binary", 1)[0]
    factory = "fn profiled_factory" + source
    factory = replace(factory, "                arg.to_array(expansion_len)", """                match arg {
                    ColumnarValue::Scalar(_) => probe::time(Phase::ScalarExpansion, expansion_len,
                        || arg.to_array(expansion_len)),
                    ColumnarValue::Array(_) => arg.to_array(expansion_len),
                }""")
    factory = replace(factory, "let result = (inner)(&args);",
                      "let result = probe::time(Phase::InnerKernel, inferred_length, || (inner)(&args));")
    helpers = sail / "functions_utils.rs"
    source = helpers.read_text()
    start = source.index("pub(super) fn make_scalar_function")
    end = source.index("/// Cap on memoized entries", start)
    wrapper = source[start:end].replace("fn make_scalar_function", "fn profiled_scalar_function")
    wrapper = replace(wrapper, "datafusion_functions::utils::make_scalar_function(", "profiled_factory(")
    paths[helpers] = (source + "\nuse datafusion_expr::ColumnarValue;\nuse datafusion_common::ScalarValue;\n"
                      + "use crate::dar_aggregate_probe::{self as probe, Phase};\n" + wrapper + factory)
    for name in ("csv/spark_from_csv", "json/from_json", "string/spark_to_number",
                 "url/parse_url", "url/spark_try_parse_url"):
        path = sail / "scalar" / (name + ".rs")
        paths[path] = replace(path.read_text(), "use crate::functions_utils::make_scalar_function;",
                              "use crate::functions_utils::profiled_scalar_function as make_scalar_function;")
    bench = workspace / "benches/functions.rs"
    text = add_import(paths[bench], "use sail_function::dar_aggregate_probe;\n")
    text = replace(text, "drain(context, physical).await?", "profile_query(context, physical).await?", 2)
    driver = instrument["driver"](bench.read_text(), True)
    paths[bench] = text + "\nasync fn profile_query(" + driver.split("\nasync fn profile_query(", 1)[1]
    return paths, PHASES


def preflight(args, protocol, receipt):
    args.output.mkdir()
    reference = args.reference / "functions"
    assert frozen.mac_build.digest(reference) == protocol["reference_binary_sha256"]
    deadline = time.monotonic() + protocol["preflight_seconds"]
    observations = {}
    for case in protocol["case_ids"]:
        results = {}
        for label, binary in (("reference", reference), ("profile", args.release / "functions")):
            results[label] = pair.observe(binary, MANIFEST, case, MODES, 1_000_000,
                                          args.output / case / label, deadline, protocol["preflight_process_seconds"])
        eligible = pair.agrees(results["reference"], results["profile"], MODES)
        observations[case] = {"results": results, "status": "eligible" if eligible else "excluded"}
        if eligible:
            result = results["profile"]
            assert result["modes"][MODES[0]]["types"] == result["modes"][MODES[1]]["types"]
            observations[case].update(input_rows=result["input_rows"], output_rows=result["output_rows"], types=result["modes"][MODES[0]]["types"])
    frozen.cells.write(args.output / "proof.json", {"release": receipt, "cases": observations,
                       "protocol_sha256": frozen.mac_build.digest(args.protocol)})


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="action", required=True)
    for name, fields in (("build", ("worktree", "target")), ("preflight", ("release", "reference")),
                         ("measure", ("release", "proof"))):
        command = commands.add_parser(name)
        for field in ("protocol", *fields, "output"):
            command.add_argument(field, type=lambda arg: Path(arg).resolve())
    args = cli.parse_args()
    assert not args.output.is_relative_to(frozen.REPO)
    assert frozen.mac_build.git(frozen.REPO, "show", f"HEAD:{args.protocol.relative_to(frozen.REPO)}") == args.protocol.read_text().strip()
    p = frozen.cells.read(args.protocol)
    assert p["manifest_sha256"] == frozen.mac_build.digest(MANIFEST)
    assert p["instrument_sha256"] == frozen.mac_build.digest(frozen.BENCHES / "window_aggregates_1408/instrument.py")
    assert p["schedule_sha256"] == frozen.mac_build.digest(frozen.SCHEDULE)
    assert p["blocks"] == 9 and p["samples"] == frozen.cells.read(frozen.SCHEDULE)["samples"]["functions"]
    with (patch.multiple(profile, overlay=overlay, phase_result=phase_result, __file__=__file__),
          patch.multiple(frozen, MODES=MODES, MANIFEST=MANIFEST)):
        if args.action == "build":
            profile.build(args, p)
        elif args.action == "preflight":
            preflight(args, p, profile.verify(args, p))
        else:
            proof = frozen.cells.read(args.proof)
            eligible = [case for case in p["case_ids"] if proof["cases"][case]["status"] == "eligible"]
            profile.measure(args, {**p, "case_ids": eligible}, profile.verify(args, p))


if __name__ == "__main__":
    main()

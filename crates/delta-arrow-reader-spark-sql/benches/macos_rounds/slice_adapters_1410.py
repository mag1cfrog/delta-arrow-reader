"""Isolate SLICE's field and ordered-error adapters in scratch Mac builds."""

import argparse
import json
from pathlib import Path
import re
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import paired_restricted_1516 as restricted_pair
import time_conversion_pair_1409 as conversion_pair

frozen = conversion_pair.frozen
MANIFEST = frozen.BENCHES / "array_functions_1410/manifest.json"
CASE = "scalar.array.slice"
SLICE = Path("vendor/sail/crates/sail-plan/src/function/scalar/array.rs")


def skip_field_adapter(source):
    replace = frozen.mac_build.replace
    return replace(
        source,
        """            args.args[2] = ColumnarValue::Scalar(ScalarValue::Int64(Some(end)));
            return Ok(EvaluatedRowPrefix {
                values: self.invoke_native_slice(args)?,
                failure: None,
            });""",
        """            args.args[2] = ColumnarValue::Scalar(ScalarValue::Int64(Some(end)));
            let values = if self.required_elements {
                self.invoke_native_slice(args)?
            } else {
                self.native.invoke_with_args(args)?
            };
            return Ok(EvaluatedRowPrefix {
                values,
                failure: None,
            });""",
    )


def skip_row_protocol(source):
    replace = frozen.mac_build.replace
    at = """    let required_elements =
        array_element_field(&output_type).is_some_and(|field| !field.is_nullable());"""
    source = replace(source, at, at + """
    let literal_bound = |bound: &expr::Expr| match bound {
        expr::Expr::Literal(ScalarValue::Int32(Some(value)), _) => Some(i64::from(*value)),
        expr::Expr::Literal(ScalarValue::Int64(Some(value)), _) => Some(*value),
        _ => None,
    };
    let skip_row_protocol = matches!(&array, expr::Expr::Column(_))
        && matches!(&output_type, DataType::List(_) | DataType::LargeList(_))
        && !required_elements
        && literal_bound(&start).zip(literal_bound(&length)).is_some_and(|(start, length)| {
            start > 0 && length > 0
                && start.checked_add(length - 1).is_some_and(|end| end <= i64::from(i32::MAX))
        });
""".rstrip())
    source = replace(source, """            required_elements,
        })""", """            required_elements,
            skip_row_protocol,
        })""")
    source = replace(source, """    native: Arc<ScalarUDF>,
    required_elements: bool,
}""", """    native: Arc<ScalarUDF>,
    required_elements: bool,
    skip_row_protocol: bool,
}""")
    boundary = source.index("impl ScalarUDFImpl for SparkArraySlice {")
    start = source[:boundary]
    end = source[boundary:]
    old = """    fn requires_row_ordered_errors(&self) -> bool {
        true
    }"""
    assert end.count(old) >= 1
    end = end.replace(old, """    fn requires_row_ordered_errors(&self) -> bool {
        !self.skip_row_protocol
    }""", 1)
    # The test constructors use the original ordered-error route.
    end, count = re.subn(
        r"(SparkArraySlice \{\s+native: [^\n]+,\n)(\s+)(required_elements: (?:false|true),)",
        r"\1\2\3\n\2skip_row_protocol: false,",
        end,
    )
    assert count == 3
    return start + end


VARIANTS = {"field": skip_field_adapter, "row-errors": skip_row_protocol}


def build(args, protocol):
    variant = protocol["variant"]
    original = frozen.restricted_overlay

    def overlay(workspace, targets):
        paths = original(workspace, targets)
        source = workspace / SLICE
        paths[source] = VARIANTS[variant](source.read_text())
        return paths

    with patch.object(frozen, "restricted_overlay", overlay):
        frozen.build_release(args, {"source": protocol["staging"]})
    path = args.output / "receipt.json"
    receipt = frozen.cells.read(path)
    receipt["slice_variant"] = variant
    receipt["slice_adapter_sha256"] = frozen.mac_build.digest(Path(__file__))
    frozen.cells.write(path, receipt)


def release_receipts(args, protocol):
    receipts = restricted_pair.release_receipts(args, {**protocol, "candidate": protocol["staging"]})
    stage, variant = (receipts[role] for role in ("staging", "candidate"))
    assert "slice_variant" not in stage
    assert variant["slice_variant"] == protocol["variant"]
    assert variant["slice_adapter_sha256"] == frozen.mac_build.digest(Path(__file__))
    overlays = variant["overlays"].copy()
    assert overlays.pop(str(SLICE))
    assert overlays == stage["overlays"]
    return receipts


def check_route(path, variant):
    results = [json.loads(line) for line in (path / "stdout.jsonl").read_text().splitlines()]
    record, = results
    proof = {}
    for row in record["results"]:
        mode = row["configuration"]
        if mode == "native":
            continue
        kernels = row["function_evidence"]["kernels"]
        assert re.findall(r"\brequired_elements: (true|false)", kernels) == ["false"]
        skips_row_protocol = variant == "row-errors"
        expected = ["true"] if skips_row_protocol else []
        assert re.findall(r"\bskip_row_protocol: (true|false)", kernels) == expected
        proof[mode] = {"required_element_restoration": False, "ordered_error_protocol": not skips_row_protocol}
    assert tuple(proof) == frozen.MODES[1:]
    return proof


def preflight(args, protocol, releases):
    args.output.mkdir()
    deadline = time.monotonic() + protocol["preflight_seconds"]
    observed, routes, excluded = {}, {}, {}
    for role, release in (("staging", args.staging), ("candidate", args.candidate)):
        location = args.output / role / CASE
        result = conversion_pair.observe(release / "functions", CASE, frozen.MODES, location,
                              deadline, protocol["preflight_process_seconds"])
        observed[role] = result
        if "reason" not in result:
            routes[role] = check_route(location, protocol["variant"] if role == "candidate" else "staging")
    if len(routes) != 2:
        excluded[CASE] = "SLICE preflight failed"
    elif any(observed["staging"]["modes"][mode][field] != observed["candidate"]["modes"][mode][field]
             for mode in frozen.MODES for field in ("types", "rows_sha256")):
        excluded[CASE] = "decoded SLICE rows or executed types differ between builds"
    proof = {"protocol_sha256": frozen.mac_build.digest(args.protocol), "releases": releases,
             "observations": {CASE: observed}, "routes": routes, "excluded": excluded}
    frozen.cells.write(args.output / "proof.json", frozen.safe_record(proof, restricted_pair.roots(args)))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="action", required=True)
    for action, fields in (
        ("build", ("worktree", "target")), ("preflight", ("staging", "candidate")),
        ("measure", ("staging", "candidate", "proof")),
    ):
        parser = commands.add_parser(action)
        for name in ("protocol", *fields, "output"):
            parser.add_argument(name, type=lambda name: Path(name).resolve())
    args = cli.parse_args()
    assert not args.output.is_relative_to(frozen.REPO)
    assert frozen.mac_build.git(frozen.REPO, "show", f"HEAD:{args.protocol.relative_to(frozen.REPO)}") == args.protocol.read_text().strip()
    protocol = frozen.cells.read(args.protocol)
    assert protocol["variant"] in VARIANTS
    assert protocol["manifest_sha256"] == frozen.mac_build.digest(MANIFEST)
    assert protocol["schedule_sha256"] == frozen.mac_build.digest(frozen.SCHEDULE)
    assert protocol["blocks"] == 9 and protocol["samples"] == frozen.cells.read(frozen.SCHEDULE)["samples"]["functions"]
    assert protocol["cells"] == {CASE: list(frozen.MODES)}
    if args.action == "build":
        build(args, protocol)
    else:
        releases = release_receipts(args, protocol)
        with patch.object(conversion_pair, "MANIFEST", MANIFEST):
            (preflight if args.action == "preflight" else conversion_pair.measure)(args, protocol, releases)


if __name__ == "__main__":
    main()

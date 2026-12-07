"""Pin an #1804 cost pair and certify its eligible cells against Spark."""

import argparse
import gzip
import hashlib
import json
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]
MODES = ("native", "spark-off", "spark-on")
ARROW_TYPES = {
    "Boolean": "boolean", "Int8": "tinyint", "Int16": "smallint", "Int32": "int",
    "Int64": "bigint", "UInt64": "uint64", "Float32": "float", "Float64": "double",
    "Date32": "date", "Utf8": "string", "LargeUtf8": "string", "Utf8View": "string",
    "Binary": "binary", "BinaryView": "binary",
}

def read(path):
    return json.loads(path.read_bytes())

def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()

def sql_type(arrow):
    if arrow in ARROW_TYPES:
        return ARROW_TYPES[arrow]
    element = re.fullmatch(r'(?:Large)?List\(Field \{ (?:name: "[^"]*", )?data_type: (Int32|Int64|Null)(?:, nullable: (?:true|false))? \}\)', arrow)
    if element:
        return "array<" + ARROW_TYPES.get(element[1], "void") + ">"
    if (arrow.startswith("Struct([") and 'name: "value", data_type: Binary' in arrow
            and 'name: "metadata", data_type: Binary' in arrow and '"variant"' in arrow):
        return "variant"
    return None

def check_spark(observed, ref, cause, case_id, predecessor):
    if ref["status"] != "ok":
        return "Spark 4.2.0 rejected the statement: " + ref.get("condition", ref["status"])
    if observed.get("status") != "ok" or observed.get("input_rows") != 1_000_000:
        return "Build did not return a complete result"
    if (observed["rows"], observed["rows_sha256"]) != (ref["rows"], ref["rows_sha256"]):
        return "Complete row count or row hash differs from Spark"
    expected = ref["spark_types"]
    types = [sql_type(t) for t in observed["types"]]
    if types == expected:
        return None
    # The cost of an authorized type correction compares the old documented
    # type and unchanged values with Spark's corrected values and type.
    old_type = None
    if predecessor and cause == 11 and case_id.endswith(".regr_count") and expected[-1:] == ["bigint"]:
        old_type = "uint64"
    if (predecessor and cause == 13 and expected[-1:] == ["int"]
            and case_id in ("scalar.string.regexp_count", "scalar.string.regexp_instr")):
        old_type = "bigint"
    if old_type and types == [*expected[:-1], old_type]:
        return None
    return "Executed type differs from Spark"

def prepare(args):
    cases = {r["id"]: r for r in read(HERE / "statements.json")["functions"]}
    selected = [r["id"] for r in read(HERE / "source-cases.json") if args.cause in r["causes"]]
    assert selected
    refs = {(r["id"], r["ansi"]): r for r in json.loads(gzip.decompress((HERE / "spark-4.2.0.json.gz").read_bytes()))}
    releases = {}
    for role, sha in (("before", args.before), ("after", args.after)):
        assert re.fullmatch("[a-f0-9]{40}", sha)
        receipt = read(args.work / "builds" / sha / "timing" / "receipt.json")
        assert receipt["source"] == sha
        releases[role] = receipt
    overlay, = {r["overlays"]["benches/functions.rs"] for r in releases.values()}
    files = ["statements.json", "source-cases.json", "spark-4.2.0.json.gz", "protocol.md",
             "prepare_pair.py", "prove.py", "run_pair.py", "encode_result.rs", "export_fixture.py",
             "capture_reference.py", "hash_reference.py", "fixture.json", "inventory.py"]
    prefix = str(HERE.relative_to(BENCHES)) + "/"
    cfg = dict(versions=dict(before=args.before, after=args.after), order=["before", "after"],
               pairs=[["before", "after"]], blocks=9, preflight_seconds=14400,
               session_seconds=43200, functions_overlay_sha256=overlay,
               groups=[dict(suite="functions", function_manifest=prefix+"statements.json", ids=selected,
                            modes=list(MODES), samples=9, process_timeout_seconds=300)],
               inputs={prefix+f: digest(HERE/f) for f in files})
    for source in ("macos_closing/function_history.py", "macos_closing/timeline.py",
                   "macos_baseline/native.py", "macos_baseline/cells.py", "functions.rs"):
        cfg["inputs"][source] = digest(BENCHES / source)
    cfg_path = HERE / f"cause-{args.cause:02}.json"
    content = json.dumps(cfg, indent=2) + "\n"
    if cfg_path.exists() and cfg_path.read_text() != content:
        raise SystemExit("Existing protocol binds a different comparison")
    cfg_path.write_text(content)
    functions, excluded, verdicts = {}, {}, []
    measured = {}
    for case_id in selected:
        observations = {}
        for role, sha in cfg["versions"].items():
            proof = read(args.work / "proofs" / sha / (case_id + ".json"))
            assert proof["source"] == sha and proof["id"] == case_id
            proof_source = args.work / "builds" / sha / "proof" / "receipt.json"
            assert proof["binary_sha256"] == read(proof_source)["binaries"]["functions"]
            observations[role] = proof
        a, b = observations["before"], observations["after"]
        functions[case_id] = {"original": a, "final": b}
        case = cases[case_id]
        problems = []
        for mode in MODES[1:]:
            ref = refs[case_id, mode == "spark-on"]
            for role, proof in observations.items():
                issue = check_spark(proof["outcomes"].get(mode, {}), ref, args.cause, case_id, role == "before")
                if issue:
                    problems.append(f"{role} {mode}: {issue}")
        projected = a["projection_outcomes"]
        if (set(projected) != set(MODES) or projected != b["projection_outcomes"]
                or not a.get("projections") or a.get("projections") != b.get("projections") or any(
                    r.get("status") != "ok" or r.get("input_rows") != 1_000_000 for r in projected.values())):
            problems.append("Input projection outputs or types differ or could not be verified")
        decisions = {}
        for mode in MODES:
            reasons = list(problems)
            if mode == "native" and case["native_sql"]:
                native = a["outcomes"].get("native", {})
                if native != b["outcomes"].get("native"):
                    reasons.append("Native query changed across the releases")
                issue = check_spark(native, refs[case_id, False], args.cause, case_id, False)
                if issue:
                    reasons.append("Native SQL is not an equivalent Spark reference: " + issue)
            statement = (case["native_sql"] or case["projection_sql"]) if mode == "native" else case["spark_sql"]
            identity = (mode, case["projection_sql"], statement)
            if not reasons and identity in measured:
                reasons.append("Identical query, projection and configuration scheduled as " + measured[identity])
            if reasons:
                excluded[f"functions/{case_id}/{mode}"] = " | ".join(reasons)
            else:
                measured[identity] = f"{case_id}/{mode}"
            decisions[mode] = reasons
        verdicts.append(dict(id=case_id, decisions=decisions))
    pair = args.work / f"cause-{args.cause:02}"
    pair.mkdir(exist_ok=True)
    proof_dir = pair / "certified" / "after"
    proof_dir.mkdir(exist_ok=True, parents=True)
    proof = dict(protocol_sha256=digest(cfg_path), builds={"original": releases["before"], "final": releases["after"]},
                 functions=functions, excluded=excluded, decisions=verdicts)
    (proof_dir / "proof.json").write_text(json.dumps(proof, sort_keys=True, separators=(",", ":")) + "\n")
    binding = {role: {kind: str((args.work / "builds" / sha / directory).resolve())
                      for kind, directory in (("timing","timing"),("proof","proof"),("planning","timing"))}
               for role, sha in cfg["versions"].items()}
    (pair / "binding.json").write_text(json.dumps(binding) + "\n")
    print("Cause", args.cause, "eligible cells", len(measured), "excluded or duplicate", len(excluded))

if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("cause", type=int)
    cli.add_argument("before")
    cli.add_argument("after")
    cli.add_argument("work", type=Path)
    prepare(cli.parse_args())

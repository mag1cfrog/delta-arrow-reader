"""Bind the binary REVERSE correction and verify both releases against the Spark captures."""
import argparse
import gzip
import importlib.util
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]
SPEC = importlib.util.spec_from_file_location("ordinary_cost", BENCHES / "fifth_order/ordinary_cost/prepare_pair.py")
ordinary = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ordinary)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cause", type=int, choices=(1,))
    parser.add_argument("before")
    parser.add_argument("after")
    parser.add_argument("builds", type=Path)
    parser.add_argument("work", type=Path)
    args = parser.parse_args()
    sources = dict(before=args.before, after=args.after)
    releases = {}
    for role, sha in sources.items():
        folder = args.builds / sha / "timing"
        release = ordinary.read(folder / "receipt.json")
        assert release["source"] == sha and release["binaries"]["functions"] == ordinary.digest(folder / "functions")
        releases[role] = release
    overlay, = {r["overlays"]["benches/functions.rs"] for r in releases.values()}
    prefix = HERE.relative_to(BENCHES).as_posix() + "/"
    manifest = ordinary.read(HERE / "statements.json")["functions"]
    cases = {r["id"]: r for r in manifest}
    ids = [r["id"] for r in ordinary.read(HERE / "source-cases.json") if args.cause in r["causes"]]
    refs = {(o["id"], o["ansi"]): o for o in json.loads(gzip.decompress((HERE / "spark-4.2.0.json.gz").read_bytes()))}
    assert len(refs) == 2 * len(manifest)
    inputs = [prefix + f for f in ("statements.json", "source-cases.json", "spark-4.2.0.json.gz", "fixture.json",
                                    "protocol.md", "bind.py", "run_pair.py")]
    inputs += ["fifth_order/generator_cost/prove-generator.py", "fifth_order/ordinary_cost/capture_reference.py",
               "fifth_order/ordinary_cost/hash_reference.py", "functions.rs", "macos_closing/function_history.py", "macos_closing/function_proof.py",
               "macos_closing/timeline.py", "macos_baseline/native.py", "macos_baseline/cells.py",
               "fifth_order/ordinary_cost/prepare_pair.py", "fifth_order/ordinary_cost/run_pair.py"]
    cfg = dict(versions=sources, order=list(sources), pairs=[list(sources)], blocks=9, preflight_seconds=14400,
               session_seconds=43200, functions_overlay_sha256=overlay,
               groups=[dict(suite="functions", function_manifest=prefix + "statements.json", ids=ids,
                            modes=list(ordinary.MODES), samples=9, process_timeout_seconds=300)],
               inputs={name: ordinary.digest(BENCHES / name) for name in inputs})
    cfg_path = HERE / f"cause-{args.cause:02}.json"
    content = json.dumps(cfg, indent=2) + "\n"
    if cfg_path.exists() and cfg_path.read_text() != content:
        raise ValueError("A different protocol already exists for this correction")
    cfg_path.write_text(content)
    functions, excluded, scheduled, verdicts = {}, {}, {}, []
    for name in ids:
        case = cases[name]
        proof = {}
        for label, source in sources.items():
            p = ordinary.read(args.work / "proofs" / source / (name + ".json"))
            receipt = ordinary.read(args.builds / source / "proof/receipt.json")
            assert p["source"] == source and p["statement"] == case and p["binary_sha256"] == receipt["binaries"]["functions"]
            proof[label] = p
        before, after = proof["before"], proof["after"]
        functions[name] = dict(original=before, final=after)
        errors = []
        for mode in ordinary.MODES[1:]:
            for role, observed in proof.items():
                reason = ordinary.check_spark(observed["outcomes"].get(mode, {}), refs[name, mode == "spark-on"], 0, name, False)
                if reason:
                    errors.append(f"{role} {mode} {reason}")
        projected = before["projection_outcomes"]
        if (set(projected) != set(ordinary.MODES) or projected != after["projection_outcomes"]
                or not before.get("projections") or before["projections"] != after.get("projections")
                or any(x.get("status") != "ok" or x.get("input_rows") != 1_000_000 for x in projected.values())):
            errors.append("Incomplete or different input projection")
        decisions = {}
        for mode in ordinary.MODES:
            reasons = errors.copy()
            if mode == "native" and case["native_sql"]:
                native = before["outcomes"].get(mode, {})
                if native != after["outcomes"].get(mode):
                    reasons.append("Native results differ between builds")
                reason = ordinary.check_spark(native, refs[name, False], 0, name, False)
                if reason:
                    reasons.append("Native SQL " + reason)
            sql = (case["native_sql"] or case["projection_sql"]) if mode == "native" else case["spark_sql"]
            identity = (mode, sql, case["projection_sql"])
            if not reasons and identity in scheduled:
                reasons.append("Identical control or query measured at " + scheduled[identity])
            cell = f"functions/{name}/{mode}"
            if reasons:
                excluded[cell] = " | ".join(reasons)
            else:
                scheduled[identity] = cell
            decisions[mode] = reasons
        verdicts.append(dict(id=name, decisions=decisions))
    pair = args.work / f"cause-{args.cause:02}"
    dest = pair / "certified/after"
    dest.mkdir(parents=True, exist_ok=True)
    cert = dict(protocol_sha256=ordinary.digest(cfg_path), builds=dict(original=releases["before"], final=releases["after"]),
                functions=functions, excluded=excluded, decisions=verdicts)
    (dest / "proof.json").write_text(json.dumps(cert, sort_keys=True, separators=(",", ":")) + "\n")
    binding = {role: {k: str((args.builds / sha / folder).resolve()) for k, folder in
                      (("timing", "timing"), ("proof", "proof"), ("planning", "timing"))} for role, sha in sources.items()}
    (pair / "binding.json").write_text(json.dumps(binding) + "\n")
    print("Correction", args.cause, "eligible", len(scheduled), "excluded or duplicate", len(excluded))

if __name__ == "__main__":
    main()

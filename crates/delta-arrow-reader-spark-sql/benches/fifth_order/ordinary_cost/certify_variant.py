"""Apply the logical VARIANT comparison to cause 8 while preserving all other checks."""

import argparse
import hashlib
import json
from pathlib import Path

from prepare_pair import MODES, sql_type
from variant_values import CASES, stage

HERE = Path(__file__).resolve().parent

def main(work):
    cfg = json.loads((HERE / "cause-08.json").read_bytes())
    cases = {r["id"]: r for r in json.loads((HERE / "statements.json").read_bytes())["functions"]}
    refs = {(r["id"], r["ansi"]): r for r in json.loads((HERE / "spark-variant-values.json").read_bytes())}
    directory = work / "cause-08"
    path = directory / "certified/after/proof.json"
    strict = directory / "physical-preflight.json"
    if not strict.exists():
        strict.write_bytes(path.read_bytes())
    proof = json.loads(strict.read_bytes())
    assert proof["protocol_sha256"] == hashlib.sha256((HERE / "cause-08.json").read_bytes()).hexdigest()
    complete = set(CASES)
    captures = {}
    for role, side in (("before", "original"), ("after", "final")):
        source = cfg["versions"][role]
        rows = stage(work, source)
        assert {(r["id"], r["ansi"]) for r in rows} == set(refs)
        captures[role] = dict(source=source, observations=rows)
        for row in rows:
            case, ansi = row["id"], row["ansi"]
            actual = proof["functions"][case][side]["outcomes"]["spark-on" if ansi else "spark-off"]
            assert actual["rows_sha256"] == row["physical_rows_sha256"]
            assert [sql_type(t) for t in actual["types"]] == ["bigint", "variant"]
            if any(row[k] != refs[case, ansi][k] for k in ("rows", "sql_nulls", "logical_sha256")):
                complete.discard(case)
    # Recompute only duplicates and the physical hash differences for the two
    # VARIANT results whose logical rows and executed types were independently checked.
    excluded = {}
    scheduled = {}
    for decision in proof["decisions"]:
        case_id = decision["id"]
        case = cases[case_id]
        for mode in MODES:
            reasons = [r for r in decision["decisions"][mode]
                       if not r.startswith("Identical query, projection and configuration scheduled as ")]
            if case_id in complete:
                approved = {f"{role} {spark_mode}: Complete row count or row hash differs from Spark"
                            for role in ("before", "after") for spark_mode in MODES[1:]}
                reasons = [r for r in reasons if r not in approved]
            query = (case["native_sql"] or case["projection_sql"]) if mode == "native" else case["spark_sql"]
            identity = mode, case["projection_sql"], query
            label = f"{case_id}/{mode}"
            if not reasons and identity in scheduled:
                reasons = ["Identical query, projection and configuration scheduled as " + scheduled[identity]]
            if reasons:
                excluded["functions/" + label] = " | ".join(reasons)
            else:
                scheduled[identity] = label
            decision["decisions"][mode] = reasons
    proof["excluded"] = excluded
    proof["variant_evidence"] = captures
    proof["variant_logical_matches"] = sorted(complete)
    files = ["cause-08-variant-protocol.md", "variant_values.py", "certify_variant.py", "spark-variant-values.json"]
    proof["variant_inputs"] = {f: hashlib.sha256((HERE / f).read_bytes()).hexdigest() for f in files}
    path.write_text(json.dumps(proof, sort_keys=True, separators=(",", ":")) + "\n")
    print("Cause 8:", len(complete), "VARIANT statements match every logical value in both releases and modes.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    main(parser.parse_args().work.resolve())

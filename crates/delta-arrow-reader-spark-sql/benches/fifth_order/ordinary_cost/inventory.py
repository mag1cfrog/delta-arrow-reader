"""Select existing ordinary benchmark cells whose Spark SQL visits a corrected function."""

import hashlib
import json
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]
CAUSES = {
    1: ("min_by", "max_by"),
    2: ("date_part", "datepart", "extract"),
    3: ("date_part", "datepart", "extract"),
    4: ("conv",),
    5: ("left",),
    6: ("overlay",),
    7: ("parse_url", "try_parse_url"),
    8: ("parse_json", "try_parse_json", "schema_of_variant", "schema_of_variant_agg",
        "variant_get", "try_variant_get"),
    11: ("regr_count",),
    12: ("bitmap_bit_position", "bitmap_bucket_number"),
    13: ("regexp_instr", "regexp_count"),
    14: ("make_date", "array_distinct", "shuffle", "slice", "reverse", "positive"),
}
MANIFESTS = (
    "functions/manifest.json", "array_functions_1410/manifest.json",
    "remaining_functions_1413/manifest.json", "window_aggregates_1408/manifest.json",
    "window_extrema_1408_round3/manifest.json", "spark_only_functions_1414/final-coverage-manifest.json",
    "second_round_168/1414-trailing-statements.json", "second_round_168/1414-extrema-statements.json",
    "functions_1516/manifest.json", "functions_1406/timing-manifest.json",
)

def main():
    original = json.loads((BENCHES / MANIFESTS[0]).read_bytes())["functions"]
    registered = {row["id"]: row for row in original}
    statements = {}
    used_ids = set()
    for filename in MANIFESTS:
        manifest = json.loads((BENCHES / filename).read_bytes())
        for row in [*manifest["functions"], *manifest.get("bitmap_functions", [])]:
            sql = row.get("spark_sql")
            if not sql or not row.get("projection_sql"):
                continue
            expression = re.sub(r"'(?:''|[^'])*'", "''", sql.lower())
            calls = set(re.findall(r"(?<![a-z0-9_])([a-z_][a-z0-9_]*)\s*\(", expression))
            causes = [cause for cause, names in CAUSES.items() if calls.intersection(names)]
            if "+" in expression and 14 not in causes:
                causes.append(14)
            if not causes:
                continue
            identity = tuple(row.get(field) for field in ("spark_sql", "native_sql", "projection_sql"))
            source = [filename, row["id"]]
            if identity in statements:
                statements[identity]["sources"].append(source)
                continue
            case_id = row["id"]
            if case_id in used_ids:
                suffix = hashlib.sha256(json.dumps(identity).encode()).hexdigest()[:8]
                case_id += "." + suffix
            assert case_id not in used_ids
            used_ids.add(case_id)
            base = registered.get(row["id"], {})
            case = dict(id=case_id, spark_sql=sql, native_sql=row.get("native_sql"),
                        projection_sql=row["projection_sql"])
            case["class"] = "paired" if case["native_sql"] else "Spark only"
            case["exclusion"] = row.get("exclusion", base.get("exclusion"))
            statements[identity] = dict(case=case, sources=[source], causes=causes)
    cases = [r["case"] for r in statements.values()]
    sources = [dict(id=r["case"]["id"], sources=r["sources"], causes=r["causes"])
               for r in statements.values()]
    for filename, data in (("statements.json", {"functions": cases}), ("source-cases.json", sources)):
        (HERE / filename).write_text(json.dumps(data, indent=2) + "\n")

if __name__ == "__main__":
    main()

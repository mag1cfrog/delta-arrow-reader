"""Join the actual registrations to the literal positions with recorded outcomes."""
import csv
import importlib.util
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
BENCH = HERE.parents[1]


def main():
    spec = importlib.util.spec_from_file_location("function_inventory", BENCH / "functions/inventory.py")
    registry = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(registry)
    entries, _, _ = registry.registry()
    table = (registry.FUNCTION / "table/mod.rs").read_text()
    tables = re.findall(r'\("([a-z_]+)",\s*Arc::new\(', table)
    assert tables == ["range"]
    entries.extend({"kind": "table", "category": "table", "name": name} for name in tables)
    reference = json.loads((HERE / "spark.json").read_text())
    by_name = {}
    for case in reference["cases"]:
        assert [m["ansi"] for m in case["modes"]] == [False, True]
        by_name.setdefault(case["name"], []).append((case["input"], case["position"]))
    with (HERE / "registration-coverage.csv").open("w", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["kind", "category", "name", "verified_argument_positions", "evidence"])
        for entry in sorted(entries, key=lambda e: (e["kind"], e["category"], e["name"])):
            kind, category, name = (entry[k] for k in ("kind", "category", "name"))
            positions = by_name.get(name, []) if kind == "scalar" else []
            if positions:
                covered = ", ".join(f"{t} {p}" for t, p in positions)
                evidence = "literal_scalar_results"
            elif kind == "scalar" and name in {"from_xml", "json_tuple"}:
                covered = "string 2"
                evidence = "fourth-1691-macos-cost"
            else:
                covered = ""
                evidence = ""
            writer.writerow([kind, category, name, covered, evidence])


if __name__ == "__main__":
    main()

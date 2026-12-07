"""Join each source registration to the reviewed forms and the independent evidence."""

from collections import Counter, defaultdict
import csv
import gzip
import json
from pathlib import Path
import re
import runpy
import sys

from arities import args
from cases import QUOTE

HERE = Path(__file__).resolve().parent
BENCH = HERE.parents[1]
ARCHIVE = {
    "from_csv": "functions-1414-macos-guarded-csv.md",
    "from_json": "functions-1414-macos-guarded-json.md",
    "parse_url": "functions-1414-macos-guarded-url.md",
    "try_parse_url": "functions-1414-macos-guarded-url.md",
    "to_number": "functions-1414-macos-guarded-number.md",
    "try_to_number": "functions-1414-macos-guarded-number.md",
}
CHAR_GROUP = {"to_char", "to_varchar"}
MATCH = {
    "rows_and_types_match",
    "unordered_set_and_types_match",
    "valid_mode_tie_and_types",
}


def main(root):
    lib = runpy.run_path(str(BENCH / "functions/inventory.py"))
    rows = lib["registry"]()[0]
    table = lib["FUNCTION"] / "table/mod.rs"
    lines = table.read_text().splitlines()
    (ln,) = [i for i, l in enumerate(lines, 1) if '"range"' in l and "Arc::new" in l]
    rows.append(
        dict(
            kind="table",
            category="table",
            name="range",
            registration="table",
            anchor=f"{table.relative_to(lib['ROOT'])}:{ln}",
        )
    )
    previous = {
        tuple(x[k] for k in ("kind", "category", "name")): x
        for x in csv.DictReader(
            (HERE.parent / "literal_coverage/registration-coverage.csv").open()
        )
    }
    descriptions = {
        x["registration"]: x for x in json.loads((root / "inventory.json").read_bytes())
    }
    measurements = json.loads(
        gzip.decompress((HERE / "ordinary-results.json.gz").read_bytes())
    )
    queries = {
        x["id"]: x["sql"] for x in json.loads((root / "queries.json").read_bytes())
    }
    grouped = defaultdict(list)
    for x in measurements:
        grouped[x["registration"]].append(x)
    listed = []
    for r in sorted(rows, key=lambda x: (x["kind"], x["category"], x["name"])):
        triple = r["kind"], r["category"], r["name"]
        name = r["name"]
        kind = r["kind"]
        reg = ".".join(triple)
        info = descriptions[reg]
        cases = grouped[reg]
        assert cases
        typed = sorted(
            {
                tuple(t["inputs"])
                for case in cases
                for m in case["modes"]
                for t in m.get("time_enabled_reference", {}).get(
                    "resolved", m["resolved"]
                )
            }
        )
        arities = set()
        for case in cases:
            parsed = args(queries[case["id"]], name, QUOTE)
            if parsed:
                arities.add(len(parsed[-1]))
        assert arities.issuperset(info["finite_arities"])
        previous_row = previous[triple]
        mode_counts = Counter(m["outcome"] for case in cases for m in case["modes"])
        product_rows = sum(
            m["staging_status"] == "ok" for case in cases for m in case["modes"]
        )
        source = r["registration"]
        if previous_row["evidence"]:
            boundary = "previous_verified_positions"
            ref = "../literal_coverage/README.md"
        elif kind == "aggregate" and name == "listagg":
            boundary = "verified_delimiter_argument_2"
            ref = "listagg-spark.json"
        elif kind == "scalar" and name in ARCHIVE:
            boundary = "archived_difference"
            ref = "../../reports/" + ARCHIVE[name]
        elif kind == "scalar" and name in CHAR_GROUP:
            boundary = "group_report_only"
            ref = "../../reports/functions-1414-macos-to-char.md"
        elif source.startswith("F::unknown") and not product_rows:
            boundary = "unimplemented_registration"
            ref = r["anchor"]
        elif source.startswith("F::nullary"):
            boundary = "no_argument_on_this_registration"
            ref = r["anchor"]
        else:
            boundary = "no_full_batch_verdict"
            ref = ""
        listed.append(
            dict(
                registration=reg,
                source=r["anchor"],
                handler=source.split("(", 1)[0]
                if re.match(r"^\w+(::\w+)?\(", source)
                else "custom",
                documented_usage=json.dumps(
                    info["documented_signatures"], ensure_ascii=False
                ),
                finite_arities=json.dumps(info["finite_arities"]),
                observed_typed_inputs=json.dumps(typed),
                ordinary_calls=len(cases),
                ansi_outcomes=json.dumps(dict(sorted(mode_counts.items()))),
                at_least_one_both_mode_match=any(
                    all(m["outcome"] in MATCH for m in case["modes"]) for case in cases
                ),
                previous_position_evidence=previous_row["verified_argument_positions"],
                boundary_disposition=boundary,
                evidence=ref,
            )
        )
    assert set(previous) == {tuple(row["registration"].split(".", 2)) for row in listed}
    with (HERE / "registrations.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, listed[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(listed)
    print(
        len(listed),
        "registrations",
        Counter(row["boundary_disposition"] for row in listed),
    )


if __name__ == "__main__":
    main(Path(sys.argv[1]))

"""Reconcile the committed ordinary type evidence with existing full-batch references."""
from collections import Counter, defaultdict
import csv
import gzip
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]
OLD = BENCHES / "fourth_order"
FIXTURES = BENCHES.parent / "tests/fixtures"
TYPES = {"string", "binary"}


def read(path):
    data = path.read_bytes()
    if path.suffix == ".gz":
        data = gzip.decompress(data)
    return json.loads(data)


def write_csv(name, rows):
    with (HERE / name).open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def full_batch(registrations):
    lookup = {r.rsplit(".", 1)[1]: r for r in registrations
              if registrations[r]["boundary_disposition"] == "previous_verified_positions"}
    results = []
    def add(reg, pos, kind, ansi, input_rows, rows, types, reference):
        results.append(dict(registration=reg, argument=pos, argument_type=kind, ansi=str(ansi).lower(),
                            input_rows=input_rows, output_rows=rows, executed_types=json.dumps(types, separators=(",", ":")),
                            outcome="rows", reference=reference.relative_to(BENCHES.parent).as_posix()))
    ref = OLD / "literal_coverage/spark.json"
    scalar = read(ref)
    assert scalar["spark_version"] == "4.2.0" and len(scalar["cases"]) == 33
    for case in scalar["cases"]:
        for mode in case["modes"]:
            add(lookup[case["name"]], case["position"], case["input"], mode["ansi"], scalar["rows"],
                scalar["rows"], mode["types"], ref)
    for name, folder, stem in (("from_xml", "from-xml-schema", "from-xml"), ("json_tuple", "json-tuple-fields", "json-tuple")):
        for ansi in (False, True):
            ref = FIXTURES / folder / f"{stem}-{str(ansi).lower()}.json.gz"
            captured = read(ref)
            assert captured["spark_version"] == "4.2.0" and captured["ansi"] == ansi
            fields = [f["type"] for f in captured["executed_schema"]["fields"]]
            add(lookup[name], 2, "string", ansi, 8192, len(captured["rows"]), fields, ref)
    ref = OLD / "registration_review/listagg-spark.json"
    aggregate = read(ref)
    assert aggregate["spark"] == "4.2.0"
    for mode in aggregate["modes"]:
        add("aggregate.aggregate.listagg", 2, "string", mode["ansi"], aggregate["input_rows"],
            len(mode["rows"]), mode["executed_types"], ref)
    keys = {(r["registration"], r["argument"], r["argument_type"], r["ansi"]) for r in results}
    assert len(keys) == len(results) == 72 and all(r["input_rows"] == 8192 for r in results)
    return sorted(results, key=lambda r: (r["registration"], r["argument"], r["argument_type"], r["ansi"]))


def main():
    with (OLD / "registration_review/registrations.csv").open() as fp:
        registrations = {r["registration"]: r for r in csv.DictReader(fp)}
    assert len(registrations) == 632
    previous = full_batch(registrations)
    write_csv("existing-full-batch.csv", previous)
    documented = read(OLD / "registration_review/ordinary-results.json.gz")
    current = read(BENCHES / "reports/fifth-1803-ordinary-nullability-coverage.json.gz")
    states = {(r["id"], r["ansi"]): r["staging_status"] for r in current}
    assert len(documented) == 1432 and len(states) == 2864

    # Spark's expression can contain default parameters or internally reordered
    # children. Keep its input ordinals separate from SQL argument positions.
    observations = defaultdict(lambda: {"calls": set(), "staging": set()})
    registrations_with_resolution = set()
    for case in documented:
        for mode in case["modes"]:
            for label, ref in (("primary", mode), ("TIME enabled", mode.get("time_enabled_reference", {}))):
                for expr in ref.get("resolved", []):
                    reg = case["registration"]
                    registrations_with_resolution.add(reg)
                    signature = tuple(expr["inputs"])
                    literal = set(expr["literal_positions"])
                    for i, kind in enumerate(signature, 1):
                        if kind not in TYPES:
                            continue
                        key = (reg, expr["expression"], signature, i, i in literal, label, mode["ansi"])
                        cell = observations[key]
                        cell["calls"].add(case["id"])
                        cell["staging"].add(states[case["id"], mode["ansi"]])
    positions = []
    for (reg, expr, sig, i, lit, label, ansi), counts in sorted(observations.items()):
        positions.append(dict(registration=reg, expression=expr, resolved_input_types=json.dumps(sig, separators=(",", ":")),
                              child_ordinal=i, input_type=sig[i-1], literal_in_example=str(lit).lower(),
                              reference=label, ansi=str(ansi).lower(), example_count=len(counts["calls"]),
                              example_ids=" ".join(sorted(counts["calls"])), staging_status=" ".join(sorted(counts["staging"]))))
    write_csv("ordinary-resolved-inputs.csv", positions)
    observed = defaultdict(set)
    for row in positions:
        observed[row["registration"]].add((row["resolved_input_types"], row["child_ordinal"], row["input_type"]))
    proved = Counter(r["registration"] for r in previous)
    summary = []
    for reg, old in sorted(registrations.items()):
        summary.append(dict(registration=reg, prior_disposition=old["boundary_disposition"],
                            ordinary_expression_resolved=str(reg in registrations_with_resolution).lower(),
                            observed_typed_string_binary_children=len(observed[reg]),
                            existing_full_batch_ansi_outcomes=proved[reg], source=old["source"]))
    write_csv("registrations.csv", summary)
    print("Registrations", len(summary), "with resolved expressions", len(registrations_with_resolution),
          "with STRING/BINARY children", sum(bool(x["observed_typed_string_binary_children"]) for x in summary),
          "ordinary rows", len(positions), "existing full-batch outcomes", len(previous))


if __name__ == "__main__":
    main()

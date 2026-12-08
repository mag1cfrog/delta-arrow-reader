"""Compare an executed documented-example replay with the original #1802 verdicts."""

import argparse
from collections import Counter
import gzip
import hashlib
import importlib.util
import json
from pathlib import Path

MATCH = {"rows_and_types_match", "valid_mode_tie_and_types", "unordered_set_and_types_match"}
FIELDS = ("staging_types", "staging_rows", "staging_rows_sha256", "spark_types",
          "spark_rows", "spark_rows_sha256")

def index_rows(path):
    rows = {}
    with path.open() as stream:
        for line in stream:
            row = json.loads(line)
            index = (row["id"], row["ansi"])
            assert index not in rows
            rows[index] = row
    return rows

def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("original_review", type=Path)
    cli.add_argument("reference", type=Path)
    cli.add_argument("execution", type=Path)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    spec = importlib.util.spec_from_file_location("original_comparator", args.original_review / "compare.py")
    comparator = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(comparator)
    history = json.loads(gzip.decompress((args.original_review / "ordinary-results.json.gz").read_bytes()))
    named = json.loads(gzip.decompress((args.original_review / "ordinary-differences.json.gz").read_bytes()))
    target = {(r["id"], r["ansi"]) for r in named}
    queries = json.loads((args.execution / "queries.json").read_bytes())
    old = {(row["id"], mode["ansi"]): mode for row in history for mode in row["modes"]}
    sql_hash = {row["id"]: row["sql_sha256"] for row in history}
    reference = index_rows(args.reference)
    staging = index_rows(args.execution / "staging.jsonl")
    assert len(queries) == len(history) == 1432 and len(target) == 90
    assert len(staging) == 2864 and staging.keys() == reference.keys() == old.keys()
    results = []
    for query in queries:
        assert comparator.sha(query["sql"]) == sql_hash[query["id"]]
        for ansi in (False, True):
            k = query["id"], ansi
            before = old[k]
            after = comparator.compare(args.execution, reference[k], staging[k], query, [])
            row = dict(id=k[0], ansi=ansi, target=k in target, registration=query["registration"],
                       sql_sha256=sql_hash[k[0]], before=before["outcome"], after=after["outcome"])
            for side, data in (("before", before), ("after", after)):
                for field in FIELDS:
                    if field in data:
                        row[side + "_" + field] = data[field]
            results.append(row)
    data = (json.dumps(results, sort_keys=True, separators=(",", ":")) + "\n").encode()
    args.output.write_bytes(gzip.compress(data, mtime=0))
    print("Matched before:", sum(r["before"] in MATCH for r in results))
    print("Previous matches lost:", sum(r["before"] in MATCH and r["after"] not in MATCH for r in results))
    print("Named results now matching:", sum(r["target"] and r["after"] in MATCH for r in results))
    print("Transitions:", dict(Counter((r["before"], r["after"]) for r in results if r["before"] != r["after"])))
    print("Uncompressed verdict SHA256:", hashlib.sha256(data).hexdigest())

if __name__ == "__main__":
    main()

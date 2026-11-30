"""Check digest bytes within each release graph, then check SQL outputs across graphs."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True

from cli_artifact_proof import QUERIES, artifact, digest


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("fixture", "builds", "receipt"):
        cli.add_argument(name, type=lambda value: Path(value).resolve())
    args = cli.parse_args()
    assert not args.receipt.exists()
    snapshot = args.fixture / "delta-snapshot"
    runner = Path(__file__).with_name("cli_artifact_proof.py")
    same_graph = {}
    records = {}
    with TemporaryDirectory() as tmp:
        directory = Path(tmp).resolve()
        for graph in ("stock", "linked"):
            binaries = [args.builds / graph / role / f"dar-{kind}"
                        for role in ("staging", "candidate") for kind in ("original", "startup")]
            receipt = directory / f"{graph}.json"
            subprocess.run([sys.executable, "-Bu", runner, snapshot, receipt, *binaries], check=True)
            same_graph[graph] = json.loads(receipt.read_bytes())
        for query in json.loads(QUERIES.read_bytes())["queries"]:
            rows = query["rows"]
            (directory / "query.sql").write_text(query["sql"] + "\n")
            for fmt in ("json", "arrow"):
                case = f"{fmt}-{rows}"
                outputs = []
                for graph in ("stock", "linked"):
                    binary = args.builds / graph / "staging/dar-original"
                    result, manifest, _ = artifact(binary, snapshot, directory, fmt, rows, True)
                    assert digest(result) == same_graph[graph]["cases"][case]["result_sha256"]
                    outputs.append(result.read_bytes())
                    result.unlink()
                    manifest.unlink()
                left, right = outputs
                check = {"identical_result_bytes": left == right}
                if fmt == "json":
                    stock, linked = map(json.loads, outputs)
                    assert stock == linked
                    check["decoded_documents_equal"] = True
                    check["schema_field_property_order"] = {
                        "stock": [list(field) for field in stock["schema"]["fields"]],
                        "linked": [list(field) for field in linked["schema"]["fields"]],
                    }
                else:
                    assert left == right
                records[case] = check
    data = {"queries_sha256": digest(QUERIES), "same_graph": same_graph,
            "cases": records, "cli_sha256": [entry for graph in same_graph.values() for entry in graph["cli_sha256"]]}
    args.receipt.write_text(json.dumps(data, indent=2) + "\n")
    print("Verified six exact artifact pairs in each graph and all six cross-graph SQL results.")


if __name__ == "__main__":
    main()

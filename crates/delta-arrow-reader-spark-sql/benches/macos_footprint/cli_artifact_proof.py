"""Check native CLI result artifacts and their replay manifests byte for byte."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory


QUERIES = Path(__file__).with_name("cli-artifact-queries.json")


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def artifact(binary, snapshot, directory, fmt, rows, with_manifest):
    result = directory / "result"
    sql = directory / "query.sql"
    command = [binary, "--diagnostics=json", "query", snapshot, "--sql-file", sql.name,
               "--format", fmt, "--max-rows", "65536", "--max-output-bytes", "67108864",
               "--output", result.name]
    if with_manifest:
        command.append("--manifest")
    completed = subprocess.run(command, cwd=directory, capture_output=True, timeout=180)
    assert completed.returncode == 0, (fmt, rows, completed.returncode)
    diagnostic, = map(json.loads, completed.stderr.splitlines())
    assert (diagnostic["kind"], diagnostic["command"]) == ("completion", "query")
    receipt = json.loads(completed.stdout)
    assert Path(receipt["result"]) == result
    if not with_manifest:
        assert "manifest" not in receipt
        assert not (directory / "result.manifest.json").exists()
        return result, None, completed.stdout
    manifest_path = Path(receipt["manifest"])
    manifest = json.loads(manifest_path.read_bytes())
    assert manifest["completion"] == "complete" and manifest["result"]["format"] == fmt
    assert int(manifest["rows"]) == rows and int(manifest["output_bytes"]) == result.stat().st_size
    assert manifest["result"]["sha256"] == digest(result)
    inputs = manifest["replay"]["inputs"]
    assert inputs == [{"argument": "--sql-file", "path": sql.name, "sha256": digest(sql)}]
    return result, manifest_path, completed.stdout


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("snapshot", "receipt"):
        cli.add_argument(name, type=lambda p: Path(p).resolve())
    cli.add_argument("builds", nargs="+", type=lambda p: Path(p).resolve())
    args = cli.parse_args()
    assert len(args.builds) >= 2 and not args.receipt.exists()
    evidence = {}
    with TemporaryDirectory() as tmp:
        work = Path(tmp).resolve()
        sql = work / "query.sql"
        for query in json.loads(QUERIES.read_bytes())["queries"]:
            rows = query["rows"]
            sql.write_text(query["sql"] + "\n")
            for fmt in ("json", "arrow"):
                reference = work / "reference"
                expected_receipts = {}
                for i, binary in enumerate(args.builds):
                    for with_manifest in (True, False):
                        result, manifest, receipt = artifact(binary, args.snapshot, work, fmt, rows, with_manifest)
                        if i == 0 and with_manifest:
                            shutil.copyfile(result, reference)
                            evidence[f"{fmt}-{rows}"] = {
                                "rows": rows, "format": fmt, "result_bytes": result.stat().st_size,
                                "result_sha256": digest(result), "sql_sha256": digest(sql),
                            }
                        assert reference.read_bytes() == result.read_bytes(), (fmt, rows)
                        publication = (manifest.read_bytes() if manifest else None, receipt)
                        if i == 0:
                            expected_receipts[with_manifest] = publication
                        else:
                            assert publication == expected_receipts[with_manifest], (fmt, rows, with_manifest)
                        result.unlink()
                        if manifest:
                            manifest.unlink()
                reference.unlink()
    proof = {"cli_sha256": [digest(b) for b in args.builds], "queries_sha256": digest(QUERIES),
             "cases": evidence}
    args.receipt.write_text(json.dumps(proof, indent=2) + "\n")
    print("Matched", len(evidence), "result artifacts and manifests per CLI release")


if __name__ == "__main__":
    main()

"""Verify the SF1 source and derived snapshot against the frozen Linux receipt."""

import argparse
import hashlib
import json
from pathlib import Path

BENCHES = Path(__file__).resolve().parents[1]
LOG = Path("_delta_log/00000000000000000000.json")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify(base, snapshot):
    receipt = json.loads((BENCHES / "reports/execution-1380-fixture.json").read_bytes())
    for path, field in (
        (base / "manifest.json", "source_manifest_sha256"),
        (base / "wide.clustered" / LOG, "base_delta_log_sha256"),
        (snapshot / LOG, "derived_delta_log_sha256"),
    ):
        if sha256(path) != receipt[field]:
            raise ValueError(f"SF1 checksum differs: {field}")
    if list(snapshot.glob("_delta_log/*.json")) != [snapshot / LOG]:
        raise ValueError("expected exactly the version 0 commit")
    files = receipt["files"]
    if {p.name for p in snapshot.glob("*.parquet")} != {r["path"] for r in files}:
        raise ValueError("snapshot file set differs")
    for row in files:
        file = snapshot / row["path"]
        if file.stat().st_size != row["bytes"] or sha256(file) != row["sha256"]:
            raise ValueError(f"snapshot file differs: {row['path']}")
        source = base / "wide.clustered" / row["path"]
        if not source.samefile(file) and sha256(source) != row["sha256"]:
            raise ValueError(f"base file differs: {row['path']}")
    return {"rows": receipt["rows"], "bytes": receipt["data_bytes"], "files": len(files),
            "version": receipt["snapshot_version"], "derived_log_sha256": receipt["derived_delta_log_sha256"]}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("base", type=Path)
    cli.add_argument("snapshot", type=Path)
    args = cli.parse_args()
    print(json.dumps(verify(args.base, args.snapshot)))

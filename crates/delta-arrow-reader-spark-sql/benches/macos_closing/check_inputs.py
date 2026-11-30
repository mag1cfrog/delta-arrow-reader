"""Bind the original fixture and replay the twelve untimed #1560 adapter checks."""

import argparse
from pathlib import Path
import subprocess
import sys

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "macos_baseline"))
from build import digest
import cells
from native import BENCHES
from run import source_receipt


def verify(args):
    cfg = cells.read(args.protocol)
    current = args.fixture / "fixture-proof.json"
    reference = BENCHES / "reports/macos-baseline-1560-fixture.json"
    assert digest(current) == digest(reference) == cfg["fixture_sha256"]
    receipt = cells.read(reference)
    assert receipt["snapshot_matches"] and receipt["rows"] == 6001215 and receipt["snapshot_columns"] == 81
    snapshot = args.fixture / "delta-snapshot"
    files = {}
    for row in receipt["checks"]["files"]:
        checksum = digest(snapshot / row["path"])
        assert checksum == row["macos"] == row["linux_reference"]
        files[row["path"]] = checksum
    assert len(files) == 6
    for name, path in (
        ("base", args.base_log),
        ("derived", snapshot / "_delta_log/00000000000000000000.json"),
    ):
        checks = receipt["checks"][f"{name}_delta_log_sha256"]
        checksum = digest(path)
        assert checksum == checks["macos"] == checks["linux_reference"]
        files[name + "_delta_log"] = checksum
    args.output.mkdir()
    for role in ("original", "final"):
        build, cli = getattr(args, role), getattr(args, role + "_cli")
        assert source_receipt(build)["source"] == cells.read(cli / "receipt.json")["source"] == cfg[role]
        subprocess.run(
            [
                sys.executable,
                "-B",
                BENCHES / "macos_baseline/self_check.py",
                build,
                args.output / role,
                args.fixture,
                cli,
            ],
            check=True,
        )
        result = cells.read(args.output / role / "self-check.json")
        assert result["source"] == cfg[role] and len(result["checks"]) == 12
        assert all(check["status"] == "passed" for check in result["checks"].values())
    cells.write(
        args.output / "receipt.json",
        {
            "protocol_sha256": digest(args.protocol),
            "files": files,
            "self_checks": {
                role: digest(args.output / role / "self-check.json") for role in ("original", "final")
            },
        },
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
        "protocol",
        "original",
        "final",
        "original_cli",
        "final_cli",
        "fixture",
        "base_log",
        "output",
    ):
        parser.add_argument(name, type=lambda value: Path(value).resolve())
    verify(parser.parse_args())

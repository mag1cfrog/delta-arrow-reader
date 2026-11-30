"""Bind the original fixture and replay the twelve untimed #1560 adapter checks."""

import argparse
import hashlib
from pathlib import Path
import subprocess
import sys

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "macos_baseline"))
from build import REPO, WORKSPACE, digest
import cells
from native import BENCHES
from run import source_receipt


def verify_overlays(builds):
    # Each build keeps its product manifest, including the #1675 dependency patch.
    # The measurement adapter appends the same three bench entries to both.
    entries = (
        ("pending_range_isolated", "benches/pending_range_1099_isolated/entry.rs"),
        ("planning_attribution", "benches/planning_attribution_entry.rs"),
        ("functions_1406_driver", "benches/functions_1406_driver.rs"),
    )
    suffix = "".join(
        f'\n[[bench]]\nname = "{name}"\npath = "{path}"\nharness = false\n' for name, path in entries
    ).encode()
    drivers = []
    for receipt in builds.values():
        overlays = dict(receipt["overlays"])
        manifest = subprocess.check_output(
            ["git", "show", f"{receipt['source']}:{WORKSPACE}/Cargo.toml"], cwd=REPO
        )
        assert hashlib.sha256(manifest + suffix).hexdigest() == overlays.pop("Cargo.toml")
        drivers.append(overlays)
    assert len(drivers) == 2 and drivers[0] == drivers[1]
    return {"driver_files": len(drivers[0]), "bench_entries_sha256": hashlib.sha256(suffix).hexdigest()}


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
    builds = {role: source_receipt(getattr(args, role)) for role in ("original", "final")}
    overlays = verify_overlays(builds)
    for role in ("original", "final"):
        build, cli = getattr(args, role), getattr(args, role + "_cli")
        assert builds[role]["source"] == cells.read(cli / "receipt.json")["source"] == cfg[role]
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
            "measurement_overlays": overlays,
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

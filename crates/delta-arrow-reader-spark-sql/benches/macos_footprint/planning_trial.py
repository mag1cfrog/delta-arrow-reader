"""Verify the identical planning bench addition against each product manifest."""

import hashlib
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "macos_rounds"))
import planning

MANIFEST = "crates/delta-arrow-reader-spark-sql/Cargo.toml"
BENCH = b'\n[[bench]]\nname = "planning_attribution"\npath = "benches/planning_attribution_entry.rs"\nharness = false\n'
source_receipt = planning.source_receipt


def planning_receipt(binaries):
    receipt = source_receipt(binaries)
    product = subprocess.check_output(
        ["git", "show", f"{receipt['source']}:{MANIFEST}"], cwd=planning.REPO
    )
    full_digest = receipt["overlays"]["Cargo.toml"]
    assert hashlib.sha256(product + BENCH).hexdigest() == full_digest
    return {
        **receipt,
        "product_manifest_sha256": hashlib.sha256(product).hexdigest(),
        "build_manifest_sha256": full_digest,
        "overlays": {**receipt["overlays"], "Cargo.toml": hashlib.sha256(BENCH).hexdigest()},
    }


if __name__ == "__main__":
    with patch.object(planning, "source_receipt", planning_receipt):
        planning.main()

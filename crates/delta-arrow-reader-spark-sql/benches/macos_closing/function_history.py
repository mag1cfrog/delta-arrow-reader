"""Compare frozen function drivers across the product changes in one source interval."""

import argparse
from pathlib import Path
import sys

sys.dont_write_bytecode = True
from timeline import cells, digest, measure, prove, source_receipt
from native import BENCHES


def verified_builds(cfg, paths):
    baseline = cfg["order"][0]
    builds = {role: source_receipt(paths[role]["timing"]) for role in cfg["order"]}
    for role, receipt in builds.items():
        assert receipt["source"] == cfg["versions"][role]
        assert receipt["binaries"]["functions"] == digest(paths[role]["timing"] / "functions")
        assert receipt["overlays"]["benches/functions.rs"] == cfg["functions_overlay_sha256"]
        for field in ("profile", "rustc", "recipe_sha256"):
            assert receipt[field] == builds[baseline][field]
    for name, expected in cfg["inputs"].items():
        assert digest(BENCHES / name) == expected
    assert set(builds) == set(cfg["versions"]) == set(paths)
    assert all(group["suite"] == "functions" for group in cfg["groups"])
    assert cfg["blocks"] == 9
    return builds


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "measure"))
    for name in ("protocol", "binding", "output"):
        parser.add_argument(name, type=lambda value: Path(value).resolve())
    parser.add_argument("--proof", type=lambda value: Path(value).resolve())
    args = parser.parse_args()
    config = cells.read(args.protocol)
    paths = {name: {role: Path(path) for role, path in entry.items()}
             for name, entry in cells.read(args.binding).items()}
    builds = verified_builds(config, paths)
    (prove if args.action == "preflight" else measure)(args, config, paths, builds)

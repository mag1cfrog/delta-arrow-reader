"""Compare typed closing functions across the integrated second-round changes."""

import argparse
import gzip
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time

sys.dont_write_bytecode = True
BENCHES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHES / "macos_closing"))
from function_history import verified_builds
from function_proof import observe
from native import legacy_runner
from timeline import cells, digest, measure, specs


def preflight(args, cfg, paths, builds):
    args.output.mkdir()
    with gzip.open(BENCHES / cfg["reference"]) as stream:
        expected = {r["id"]: r for line in stream if (r := json.loads(line))["manifest"] == "functions/manifest.json"}
    manifest = BENCHES / "functions/manifest.json"
    cases = {item["id"]: item for item in cells.read(manifest)["functions"]}
    selections = list(specs(cfg))
    deadline = time.monotonic() + cfg["preflight_seconds"]
    baseline = cfg["order"][0]
    first = {}
    with legacy_runner("functions/run.py") as runner:
        for role in cfg["order"]:
            functions = {}
            failed = {}
            for name in dict.fromkeys(c["id"] for c in selections):
                with TemporaryDirectory(dir=args.output) as temporary:
                    actual = observe(paths[role]["timing"] / "functions", cases[name], manifest,
                                     Path(temporary) / "observed", deadline, runner)
                functions[name] = actual
                assert expected[name]["time"] and expected[name]["equal"]
                if actual != expected[name]["original"]:
                    for c in selections:
                        if c["id"] == name:
                            failed[c["label"]] = "Frozen outcomes, executed types, eligibility or projections differ."
            if role == baseline:
                first, first_failed = functions, failed
            else:
                destination = args.output / role
                destination.mkdir()
                cells.write(destination / "proof.json", {
                    "protocol_sha256": digest(args.protocol),
                    "builds": {"original": builds[baseline], "final": builds[role]},
                    "functions": {name: {"original": first[name], "final": result}
                                  for name, result in functions.items()},
                    "excluded": {**first_failed, **failed},
                })
            print(f"Checked {role}: {len(functions)} functions, {len(failed)} excluded cells", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "measure"))
    for arg in ("protocol", "binding", "proof", "output"):
        parser.add_argument(arg, type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    cfg = cells.read(args.protocol)
    paths = {role: {"timing": Path(directory)} for role, directory in cells.read(args.binding).items()}
    builds = verified_builds(cfg, paths)
    if args.action == "preflight":
        assert args.proof == args.output
        preflight(args, cfg, paths, builds)
    else:
        measure(args, cfg, paths, builds)

"""Bind the ordinary closing driver to the complete typed proofs for each product."""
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
from native import bounded_timeout, call
from timeline import cells, digest, measure, specs


def preflight(args, cfg, paths, builds):
    args.output.mkdir()
    with gzip.open(BENCHES / cfg["reference"]) as stream:
        frozen = json.load(stream)
    selections = list(specs(cfg))
    checked = {}
    excluded = {}
    limit = time.monotonic() + cfg["preflight_seconds"]
    for role, release in builds.items():
        source = frozen["start" if role == "original" else role]
        side = "original" if role == "original" else "final"
        assert source["builds"][side]["source"] == release["source"]
        assert not source["excluded"]
        observed = {}
        for name in dict.fromkeys(c["id"] for c in selections):
            expected = source["functions"][name][side]
            assert expected == source["functions"][name]["original"]
            with TemporaryDirectory(dir=args.output) as temporary:
                work = Path(temporary) / "ordinary"
                status, rows = call(paths[role]["timing"] / "functions",
                                    ["preflight", BENCHES / "functions/manifest.json", name, work / "plans"],
                                    work, bounded_timeout(limit, 300))
            ok = status == "ok" and len(rows) == 1
            if ok:
                row = rows[0]
                for result in row["results"]:
                    mode = result["configuration"]
                    ref = expected["outcomes"].get(mode)
                    if ref is None:
                        ok = False
                        continue
                    ok &= (result["status"], result.get("rows"), result.get("types"), result.get("source_guard_rows")) == (
                           ref["status"], ref["rows"], ref["types"], ref["input_rows"])
                ok &= {v["configuration"] for v in row["results"]} == set(expected["outcomes"])
                ok &= {v["configuration"]: v for v in row["baselines"]} == expected["projections"]
            if not ok:
                for c in selections:
                    if c["id"] == name:
                        excluded[c["label"]] = "Ordinary preflight differs from its complete row-export proof."
            observed[name] = expected
        checked[role] = observed
    for role in cfg["order"][1:]:
        destination = args.output / role
        destination.mkdir()
        cells.write(destination / "proof.json", dict(protocol_sha256=digest(args.protocol),
                    builds={"original": builds["original"], "final": builds[role]},
                    functions={name: {"original": checked["original"][name], "final": entry}
                               for name, entry in checked[role].items()}, excluded=excluded))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("preflight", "measure"))
    for arg in ("protocol", "binding", "proof", "output"):
        cli.add_argument(arg, type=lambda p: Path(p).resolve())
    args = cli.parse_args()
    cfg = cells.read(args.protocol)
    paths = {n: {"timing": Path(v)} for n, v in cells.read(args.binding).items()}
    builds = verified_builds(cfg, paths)
    (preflight if args.action == "preflight" else measure)(args, cfg, paths, builds)

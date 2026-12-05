"""Run paired SF1 DATE statements against the committed output receipts."""
import argparse
import gzip
import json
from pathlib import Path
import sys
import time
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
from date_fallback_session import BENCHES, build, cells, measure, preflight, read_export


def check(args, cfg, releases):
    """Verify every reference before passing it to the common SF1 decoder."""
    with gzip.open(BENCHES / cfg["reference"]) as f:
        previous = json.load(f)["observed"]["candidate"]
    mixed = json.loads((BENCHES / cfg["mixed_reference"]).read_bytes())["observed"]["candidate"]
    limit = time.monotonic() + cfg["preflight_seconds"]
    with TemporaryDirectory(dir=args.output.parent) as tmp:
        directory = Path(tmp)
        combined = {}
        for cell in cfg["cells"]:
            suite, case, mode = (cell[k] for k in ("suite","id","configuration"))
            label = f"{suite}/{case}/{mode}"
            if label in previous:
                combined[label] = previous[label]
                src = args.reference / "candidate" / label / "result.arrow"
            else:
                assert suite == "casts-date" and case == "cast_strings"
                combined[label] = mixed[label]
                work = directory / "reproduced" / label
                row = read_export(args.before / "execution", [*cells.PREFIX[suite], "preflight",
                                  args.fixture / "delta-snapshot", work, mode, case], work, limit)
                src = Path(row["ipc_path"])
                assert src.resolve().is_relative_to(work.resolve())
            assert build.digest(src) == combined[label]["ipc_sha256"]
            dest = directory / "candidate" / label / "result.arrow"
            dest.parent.mkdir(parents=True)
            dest.hardlink_to(src)
        index = directory / "references.json.gz"
        index.write_bytes(gzip.compress(json.dumps({"observed":{"candidate":combined}}).encode(), mtime=0))
        args.reference = directory
        preflight(args, dict(cfg, reference=str(index)), releases)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("preflight","measure"))
    for name in ("protocol","before","after","fixture","reference","proof","output"):
        cli.add_argument(name, type=lambda p: Path(p).resolve())
    args = cli.parse_args()
    cfg = cells.read(args.protocol)
    assert args.protocol.read_text().strip() == build.git(BENCHES, "show", f"HEAD:{args.protocol.relative_to(BENCHES.parents[2])}")
    assert build.digest(args.fixture / "fixture-proof.json") == cfg["fixture_sha256"]
    assert build.digest(BENCHES / cfg["reference"]) == cfg["reference_sha256"]
    for name, sha in cfg["inputs"].items():
        assert build.digest(BENCHES / name) == sha
    assert cfg["blocks"] == cfg["samples"] == 9 and cfg["arms"] == ["before","after","a","b"]
    releases = {role: cells.read(getattr(args, role) / "receipt.json") for role in ("before","after")}
    for role, receipt in releases.items():
        assert receipt["source"] == cfg[role] and receipt["profile"] == "release"
        assert build.digest(getattr(args, role) / "execution") == receipt["binaries"]["execution"]
    (check if args.action == "preflight" else measure)(args, cfg, releases)

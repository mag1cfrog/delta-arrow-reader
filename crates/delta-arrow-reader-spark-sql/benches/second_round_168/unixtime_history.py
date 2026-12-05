"""Build and compare historical FROM_UNIXTIME releases with the same suffix."""

import argparse
import gzip
import json
from pathlib import Path
import sys
import hashlib
import subprocess
from unittest.mock import patch

sys.dont_write_bytecode = True
BENCHES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHES / "macos_closing"))
from function_history import verified_builds
from function_proof import build, build_proof
from timeline import cells, measure, prove

FORMATTER = "vendor/sail/crates/sail-function/src/scalar/datetime/spark_date_format.rs"
PREFIX = "fn format_default_second_array("
SUFFIX = "56bff03250d732b1f025b0794253c4a98dd75622"


def with_empty_suffix(source):
    path = "crates/delta-arrow-reader-spark-sql/" + FORMATTER
    original = build.git(BENCHES, "show", f"{SUFFIX}^:{path}")
    patched = build.git(BENCHES, "show", f"{SUFFIX}:{path}")
    start = patched.index("// Formatting has already written the row's bytes.")
    addition = patched[start:patched.index(PREFIX, start)]
    old = 'output.append_value("");'
    new = "output.append_value(EmptyTimestampSuffix);"

    def apply(text):
        before, after = text.split(PREFIX)
        head, tail = after.split("\n}", 1)
        assert head.count(old) == 1 and new not in head and addition not in before
        return before + addition + PREFIX + head.replace(old, new) + "\n}" + tail

    assert apply(original) == patched
    return apply(source)


def compile_release(args):
    base_overlay = build.overlay

    def overlay(workspace, targets):
        paths = base_overlay(workspace, targets)
        file = workspace / FORMATTER
        assert file not in paths
        paths[file] = with_empty_suffix(file.read_text())
        return paths

    with patch.object(build, "overlay", overlay if args.suffix else base_overlay):
        if args.kind == "proof":
            build_proof(args)
        else:
            build.build(args.source, args.worktree, args.target, args.output, ("functions",))


def check(protocol, cfg, paths):
    assert protocol.read_text().strip() == build.git(
        BENCHES, "show", f"HEAD:{protocol.relative_to(BENCHES.parents[2])}"
    )
    builds = verified_builds(cfg, paths)
    for role, digest in cfg["formatter_sha256"].items():
        source = subprocess.check_output(
            ["git", "show", cfg["versions"][role] + ":crates/delta-arrow-reader-spark-sql/" + FORMATTER],
            cwd=BENCHES,
        )
        if role in cfg["apply_suffix"]:
            source = with_empty_suffix(source.decode()).encode()
        assert hashlib.sha256(source).hexdigest() == digest
        for kind in ("proof", "timing"):
            receipt = cells.read(paths[role][kind] / "receipt.json")
            assert receipt["source"] == cfg["versions"][role]
            recorded = receipt["overlays"].get(FORMATTER)
            if role in cfg["apply_suffix"]:
                assert recorded == digest
            else:
                assert recorded is None
            if kind == "proof":
                assert receipt["binaries"]["functions"] == build.digest(paths[role][kind] / "functions")
    return builds


def verify_reference(args, cfg, builds):
    with gzip.open(BENCHES / cfg["reference"]) as stream:
        old = json.load(stream)["functions"]
    baseline = cfg["order"][0]
    for name in cfg["order"][1:]:
        proof = cells.read(args.proof / name / "proof.json")
        assert proof["builds"] == {"original": builds[baseline], "final": builds[name]}
        for case, record in proof["functions"].items():
            for role in ("original", "final"):
                expected = old[case]["original"]
                if any(record[role][key] != expected[key] for key in ("outcomes", "projections")):
                    for mode in cfg["groups"][0]["modes"]:
                        proof["excluded"][f"functions/{case}/{mode}"] = "Frozen row or type mismatch."
        cells.write(args.proof / name / "proof.json", proof)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    compiler = commands.add_parser("build")
    compiler.add_argument("source")
    for name in ("worktree", "target", "output"):
        compiler.add_argument(name, type=lambda p: Path(p).resolve())
    compiler.add_argument("kind", choices=("proof", "timing"))
    compiler.add_argument("--suffix", action="store_true")
    for command in ("preflight", "measure"):
        run = commands.add_parser(command)
        for name in ("protocol", "binding", "proof", "output"):
            run.add_argument(name, type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    if args.action == "build":
        compile_release(args)
    else:
        cfg = cells.read(args.protocol)
        paths = {k: {t: Path(p) for t, p in v.items()} for k, v in cells.read(args.binding).items()}
        builds = check(args.protocol, cfg, paths)
        if args.action == "preflight":
            assert args.output == args.proof
            prove(args, cfg, paths, builds)
            verify_reference(args, cfg, builds)
        else:
            measure(args, cfg, paths, builds)

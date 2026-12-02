#!/usr/bin/env python3
"""Compile standalone drivers using the existing functions bench's release dependencies."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import subprocess
import sys

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
BENCHES = HERE.parent
sys.path.insert(0, str(BENCHES / "macos_baseline"))
import build as recipe

SPECIAL = {
    "pending_range_isolated": "pending_range_1099_isolated/entry.rs",
    "planning_attribution": "planning_attribution_entry.rs",
}
WORKSPACE = "crates/delta-arrow-reader-spark-sql"


def mirror(source, dest, overlays):
    """Link untouched source; materialize only changed benchmark adapter files in scratch."""
    dest.mkdir()
    for name in sorted({p.name for p in source.iterdir()} | {p.parts[0] for p in overlays}):
        src, out = source / name, dest / name
        children = {Path(*p.parts[1:]): v for p, v in overlays.items() if p.parts[0] == name}
        if Path(".") in children:
            out.write_text(children[Path(".")])
        elif children:
            mirror(src, out, children)
        else:
            out.symlink_to(src)


def prepare(source, dest, names):
    # Keep the frozen selection and sample-count adapters. Linux threads inherit
    # sched affinity, and both function drivers retain their original VmHWM read.
    recipe.async_main = recipe.sync_main = recipe.worker_callback = lambda body: body
    targets = list(dict.fromkeys("functions" if name == "functions_proof" else name for name in names))
    support_edits = {}
    if names == ["functions_restricted"]:
        overlay = runpy.run_path(str(BENCHES / "macos_rounds/restricted_1516.py"))["restricted_overlay"]
        edits = overlay(source, ("functions",))
        support = Path("support/spark_results.rs")
        support_edits[support] = edits.pop(source / "tests" / support)
        assert set(edits) == {source / "benches/functions.rs"}
    else:
        edits = recipe.overlay(source, targets)
    edits.pop(source / "Cargo.toml", None)
    original = (source / "benches/functions.rs").read_text()
    rss = re.search(r'    let status = fs::read_to_string\("/proc/self/status"\)\?;.*?(?=    Ok\()', original, re.S)[0]
    overlays = {}
    for path, code in edits.items():
        if path.name in ("functions.rs", "functions_1406_driver.rs"):
            code = recipe.replace(code, "    let peak_rss: Option<u64> = None;\n", rss)
        overlays[path.relative_to(source / "benches")] = code
    if "functions_proof" in names:
        proof = runpy.run_path(str(BENCHES / "window_aggregates_1408/instrument.py"))["driver"]
        overlays[Path("functions_proof.rs")] = proof(overlays[Path("functions.rs")], False)
    if support_edits:
        overlays[Path("functions_restricted.rs")] = overlays.pop(Path("functions.rs"))
    dest.mkdir(parents=True)
    if support_edits:
        mirror(source / "tests", dest / "tests", support_edits)
    else:
        (dest / "tests").symlink_to(source / "tests")
    mirror(source / "benches", dest / "benches", overlays)
    adapted = {Path("benches") / p: s for p, s in overlays.items()}
    adapted.update({Path("tests") / p: s for p, s in support_edits.items()})
    return {str(p): hashlib.sha256(s.encode()).hexdigest() for p, s in adapted.items()}


def compile_drivers(compiler, args):
    if "x86_confirmation_build" not in args:
        os.execvp(compiler, [compiler, *args])
    # Cargo supplies precisely the locked crate graph and the native linker
    # options for this checkout. Do not serialize the compiler invocation.
    out = Path(os.environ["DAR_BUILD_DEST"])
    config = json.loads((out / "sources.json").read_text())
    original = next(a for a in args if a.endswith("benches/functions.rs"))
    args = args.copy()
    for flag in ("--out-dir", "--crate-name"):
        i = args.index(flag)
        del args[i:i + 2]
    for i in reversed(range(len(args) - 1)):
        if args[i] == "-C" and args[i + 1].startswith("extra-filename="):
            del args[i:i + 2]
    args = [a for a in args if not a.startswith("--emit=")]
    for name in config["drivers"]:
        entry = out / "sources/benches" / SPECIAL.get(name, name + ".rs")
        command = [str(entry) if a == original else a for a in args]
        with subprocess.Popen([compiler, *command, "--emit=link", "--crate-name", name, "-o", out / name],
                              stderr=subprocess.PIPE, text=True) as child:
            for line in child.stderr:
                try:
                    message = json.loads(line)
                except ValueError:
                    continue
                if message.get("level") == "error":
                    print(message["message"], file=sys.stderr)
            if child.wait():
                raise SystemExit(f"could not compile {name}")
    os.execvp(compiler, [compiler, *sys.argv[2:]])


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("checkout", type=Path)
    cli.add_argument("destination", type=Path)
    cli.add_argument("target_dir", type=Path)
    cli.add_argument("drivers", nargs="*", metavar="DRIVER")
    args = cli.parse_args()
    repo, dest, target = [p.resolve() for p in (args.checkout, args.destination, args.target_dir)]
    assert not recipe.git(repo, "branch", "--show-current") and not recipe.git(repo, "status", "--porcelain")
    assert not dest.is_relative_to(repo) and not dest.exists()
    names = args.drivers or recipe.TARGETS
    if "functions_restricted" in names and names != ["functions_restricted"]:
        cli.error("the restricted fixture uses its own test support and needs a separate build")
    if set(names) - {*recipe.TARGETS, "functions_proof", "functions_restricted"}:
        cli.error("unknown benchmark driver")
    workspace = repo / WORKSPACE
    overlays = prepare(workspace, dest / "sources", names)
    record = {"source": recipe.git(repo, "rev-parse", "HEAD"), "drivers": names, "adapters": overlays}
    (dest / "sources.json").write_text(json.dumps(record, indent=2) + "\n")
    rustc = shutil.which("rustc")
    cargo = shutil.which("cargo")
    settings = {"HOME": str(Path.home()), "PATH": os.pathsep.join([str(Path(cargo).parent), os.defpath]),
                "TZ": "UTC", "DAR_BUILD_DEST": str(dest), "RUSTC_WORKSPACE_WRAPPER": str(Path(__file__).resolve())}
    # Fresh rustc arguments force the final driver invocation even on a shared target cache.
    nonce = hashlib.sha256(str(dest).encode()).hexdigest()[:12]
    subprocess.run([cargo, "rustc", "--locked", "--release", "-j", "5", "--config", "profile.release.debug=1",
                    "--bench", "functions", "--target-dir", target, "--", "--cfg", "x86_confirmation_build",
                    "--cfg", "build_" + nonce], cwd=workspace, env=settings, check=True)
    receipt = {**record, "profile": "release", "rustc": subprocess.check_output([rustc, "--version"], text=True).strip(),
               "binaries": {n: recipe.digest(dest / n) for n in names}}
    (dest / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")


if __name__ == "__main__":
    if "DAR_BUILD_DEST" in os.environ and len(sys.argv) > 2:
        compile_drivers(sys.argv[1], sys.argv[2:])
    else:
        main()

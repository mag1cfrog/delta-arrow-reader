"""Collect ordinary native release build receipts and normalized Cargo graphs."""

import argparse
import gzip
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from time import monotonic_ns

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "macos_baseline"))
from build import digest
from native import session


def command(source, *args):
    return subprocess.check_output(args, cwd=source, stderr=subprocess.DEVNULL, text=True)


def selected_graph(source, toolchain, target):
    args = ["cargo", "+" + toolchain, "tree", "--locked", "--offline", "-p",
            "delta-arrow-reader-cli", "--target", target, "-e", "normal,build",
            "--prefix", "none", "--format", "{p}\t{f}"]
    packages = {}
    for line in command(source, *args).splitlines():
        match = re.fullmatch(r"(\S+) v([^\s]+)(?: \(proc-macro\))?(?: \(([^)]*)\))?\t(.*?)(?: \(\*\))?", line)
        if not match:
            if re.match(r"\S+ v\d", line):
                raise ValueError("unparsed package in selected graph")
            continue
        name, version, location, features = match.groups()
        path = str(Path(location).resolve().relative_to(source)) if location else None
        entry = packages.setdefault((name, version, path), set())
        entry.update(filter(None, features.split(",")))
    assert packages
    return [dict(name=name, version=version, path=path, features=sorted(features))
            for (name, version, path), features in sorted(packages.items(),
                key=lambda item: (item[0][0], item[0][1], item[0][2] or ""))]


def release_settings():
    settings = {key: os.environ[key] for key in ("PATH", "HOME") if key in os.environ}
    settings["MACOSX_DEPLOYMENT_TARGET"] = "12.0"
    return settings


def clean(source, work, name, config, graph):
    target = work / "target"
    assert not target.exists()
    work.mkdir()
    cargo = ["cargo", "+" + config["toolchain"], "build", "--offline", "--locked",
             "--release", "-p", "delta-arrow-reader-cli", "--bin", "dar",
             "--target", config["target"], "--target-dir", str(target), "-j", str(config["jobs"])]
    start = monotonic_ns()
    result = subprocess.run(cargo, cwd=source, env=release_settings(), capture_output=True,
                            timeout=config["build_seconds"])
    elapsed = monotonic_ns() - start
    if result.returncode:
        diagnostics = [line for line in result.stderr.decode(errors="replace").splitlines()
                       if re.match(r"^error(?:\[E\d+\])?:", line)]
        print(f"{name} failed with {len(diagnostics)} compiler diagnostics", flush=True)
        raise RuntimeError("clean release build failed")
    binary = target / config["target"] / "release" / "dar"
    stripped = work / "dar-stripped"
    subprocess.run(["/usr/bin/strip", "-o", str(stripped), str(binary)], check=True)
    return dict(build=name, source=config["sources"][name], clean_elapsed_ns=elapsed,
                packages=len(graph), original_bytes=binary.stat().st_size,
                original_sha256=digest(binary), stripped_bytes=stripped.stat().st_size,
                stripped_sha256=digest(stripped), lock_sha256=digest(source / "Cargo.lock"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("protocol", "output", "stock", "forks_only", "linked"):
        parser.add_argument(field, type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    config = json.loads(args.protocol.read_text())
    sources = {"stock": args.stock, "forks-only": args.forks_only, "linked": args.linked}
    graphs = {}
    for name, source in sources.items():
        assert command(source, "git", "rev-parse", "HEAD").strip() == config["sources"][name]
        assert not command(source, "git", "status", "--porcelain").strip()
        graphs[name] = selected_graph(source, config["toolchain"], config["target"])
        assert ("delta-arrow-reader-spark-sql" in {p["name"] for p in graphs[name]}) == (name == "linked")
    args.output.mkdir()
    with session(args.protocol) as receipt, gzip.open(args.output / "samples.jsonl.gz", "xt") as raw:
        raw.write(json.dumps(dict(kind="session", **receipt)) + "\n")
        for name, source in sources.items():
            print("Building", name, flush=True)
            row = clean(source, args.output / name, name, config, graphs[name])
            raw.write(json.dumps(row) + "\n")
            raw.flush()
            (args.output / name / "receipt.json").write_text(json.dumps(row, indent=2) + "\n")
            print(name, "finished", row["packages"], "packages", flush=True)
    with gzip.open(args.output / "graphs.json.gz", "xt") as stream:
        json.dump(graphs, stream, sort_keys=True)


if __name__ == "__main__":
    main()

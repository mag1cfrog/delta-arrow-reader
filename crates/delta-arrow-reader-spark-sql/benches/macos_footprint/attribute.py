"""Measure retained code and read-only data in the forks-only and linked Mach-O releases."""

import argparse
from collections import Counter
import csv
import gzip
import json
import re
from pathlib import Path
import subprocess
import sys

sys.dont_write_bytecode = True
from clean import command, digest, release_settings
from map_model import macho_sections, read_map
from generic_model import inventory
from startup import save


def capture(source, builds, name, output, config):
    work = builds / name
    frozen = work / "dar-original"
    receipt = json.loads((work / "receipt.json").read_text())
    assert digest(frozen) == receipt["original_sha256"]
    assert command(source, "git", "rev-parse", "HEAD").strip() == config["sources"][name]
    assert not command(source, "git", "status", "--porcelain").strip()
    linker_map = output / (name + ".map")
    commandline = ["cargo", "+" + config["toolchain"], "rustc", "--offline", "--locked", "--release",
                   "-p", "delta-arrow-reader-cli", "--bin", "dar", "--target", config["target"],
                   "--target-dir", str(work / "target"), "-j", str(config["jobs"]), "--",
                   "-C", "link-arg=-Wl,-map," + str(linker_map)]
    result = subprocess.run(commandline, cwd=source, capture_output=True,
                            env=release_settings(), timeout=config["build_seconds"])
    assert result.returncode == 0, name + " link map build failed"
    binary = work / "target" / config["target"] / "release/dar"
    original = macho_sections(frozen)
    mapped = macho_sections(binary)
    differences = {}
    for section in sorted(set(original) | set(mapped)):
        lhs = original[section].size if section in original else 0
        rhs = mapped[section].size if section in mapped else 0
        if lhs != rhs:
            differences[",".join(section)] = dict(ordinary=lhs, mapped=rhs)
    return binary, linker_map, dict(original_sha256=digest(frozen), map_binary_sha256=digest(binary),
        section_sizes_different=differences,
        sections={",".join(s):v.size for s,v in original.items()})


def crate_owners(graph, deps, source):
    owners = {p["name"].replace("-", "_"): p["name"] + " " + p["version"] for p in graph}
    by_folder = {p["name"] + "-" + p["version"]: p["name"] + " " + p["version"] for p in graph}
    by_local = sorted(((str((source / p["path"]).resolve()) + "/", p["name"] + " " + p["version"])
                       for p in graph if p["path"] is not None), key=lambda row: -len(row[0]))
    for library in deps.glob("lib*.rlib"):
        stem = library.stem[3:]
        depfile = deps / (stem + ".d")
        if not depfile.is_file():
            continue
        with depfile.open(errors="replace") as stream:
            line = stream.readline()
        dependencies = line.partition(": ")[2]
        registry = re.search(r"/registry/src/[^/]+/([^/]+)/", dependencies)
        if registry and registry[1] in by_folder:
            owners[library.name] = by_folder[registry[1]]
        else:
            for directory, owner in by_local:
                if dependencies.startswith(directory):
                    owners[library.name] = owner
                    break
    return owners


def write_csv(path, header, rows):
    with path.open("w", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for field in ("protocol", "builds", "output", "forks", "linked"):
        p.add_argument(field, type=lambda x: Path(x).resolve())
    args = p.parse_args()
    config = json.loads(args.protocol.read_text())
    args.output.mkdir()
    with gzip.open(args.builds / "graphs.json.gz", "rt") as f:
        graphs = json.load(f)
    totals = {}
    for name, source in (("forks-only", args.forks), ("linked", args.linked)):
        binary, linker_map, receipt = capture(source, args.builds, name, args.output, config)
        packages = crate_owners(graphs[name], binary.parent / "deps", source)
        rows, symbols, dead = read_map(linker_map, binary, packages)
        totals[name] = rows
        save(args.output / (name+"-receipt.json"), receipt)
        save(args.output / (name+"-dead-bytes.json"), dict(sorted(dead.items())))
        with gzip.open(args.output / (name+"-text-symbols.jsonl.gz"), "xt") as out:
            for owner, symbol, size in symbols:
                assert "/Users/" not in owner + symbol and "/private/tmp/" not in owner + symbol
                out.write(json.dumps(dict(crate=owner, symbol=symbol, bytes=size))+"\n")
        write_csv(args.output / (name+"-repeated.csv"), ["family","copies","text_bytes","owners"],
                  ((family,n,size," ".join(owners)) for family,n,size,owners in inventory(symbols)))
        print(name, len(symbols), "retained text symbols", flush=True)
    names = set(totals["forks-only"]) | set(totals["linked"])
    result = []
    for name in names:
        before, after = [totals[build].get(name, Counter()) for build in ("forks-only", "linked")]
        result.append([name,before["text"],after["text"],after["text"]-before["text"],
                       before["readonly"],after["readonly"],after["readonly"]-before["readonly"]])
    write_csv(args.output / "crate-sizes.csv",["crate","forks_text","linked_text","text_change",
              "forks_readonly","linked_readonly","readonly_change"],sorted(result,key=lambda r:(-r[3]-r[6],r[0])))


if __name__ == "__main__":
    main()

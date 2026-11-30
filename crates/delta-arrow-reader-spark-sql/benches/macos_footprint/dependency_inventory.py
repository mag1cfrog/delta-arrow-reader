"""List duplicate constraints and changed Cargo features for the selected CLI graph."""

import argparse
from collections import defaultdict
import csv
import gzip
import json
from pathlib import Path
import re
import sys

sys.dont_write_bytecode = True
from clean import command


def edges(source, config):
    args = ["cargo", "+" + config["toolchain"], "tree", "--offline", "--locked",
            "-p","delta-arrow-reader-cli","--target",config["target"],
            "-e","normal,build","--prefix","depth","--format","{p}"]
    path = []
    links = defaultdict(set)
    for line in command(source, *args).splitlines():
        match = re.match(r"^(\d+)([\w-]+) v([^\s]+)",line)
        if not match:
            continue
        depth = int(match[1])
        item = match[2],match[3]
        assert depth <= len(path)
        if depth:
            links[item].add(path[depth-1])
        path[depth:] = [item]
    return links


def versions(packages):
    result = defaultdict(list)
    for p in packages:
        result[p["name"]].append(p["version"])
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for field in ("protocol","builds","linked","output"):
        parser.add_argument(field,type=lambda p:Path(p).resolve())
    args=parser.parse_args()
    config=json.loads(args.protocol.read_text())
    graphs=json.loads(gzip.decompress((args.builds/"graphs.json.gz").read_bytes()))
    linked=versions(graphs["linked"])
    base=versions(graphs["forks-only"])
    incoming=edges(args.linked,config)
    meta=json.loads(command(args.linked,"cargo","+"+config["toolchain"],"metadata","--locked",
                            "--offline","--format-version","1","--filter-platform",config["target"]))
    packages={(p["name"],p["version"]):p for p in meta["packages"]}
    historical=args.protocol.resolve().parents[1]/"reports/footprint-1381-duplicate-versions.csv"
    old={r["package"]:r for r in csv.DictReader(historical.open())}
    rows=[]
    for name in sorted(set(k for k,vs in linked.items() if len(vs)>1)|set(old)):
        requests={}
        for version in linked.get(name,[]):
            parents={}
            for parent in sorted(incoming[name,version]):
                req=sorted({r["req"] for r in packages[parent]["dependencies"]
                            if r["name"]==name and r["kind"] in (None,"build")})
                assert req,(name,parent)
                parents[" ".join(parent)]=req
            requests[version]=parents
        rows.append(dict(package=name,historical=old.get(name),forks_only=base.get(name,[]),
                         linked=linked.get(name,[]),incoming=requests))
    added_features=[]
    base_features={(p["name"],p["version"]):set(p["features"]) for p in graphs["forks-only"]}
    for p in graphs["linked"]:
        n,v=p["name"],p["version"]
        if n.startswith(("arrow","datafusion","parquet")):
            features=set(p["features"])-base_features.get((n,v),set())
            if features:
                added_features.append(dict(package=n,version=v,added=sorted(features),
                                           added_package=(n,v) not in base_features))
    args.output.write_text(json.dumps(dict(duplicate_families=rows,additional_features=added_features),indent=2)+'\n')


if __name__=="__main__":
    main()

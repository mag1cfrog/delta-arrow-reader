"""Check mapped section bytes and write the duplicate, family and generic inventories."""

import argparse
from collections import Counter, defaultdict
import csv
import gzip
import hashlib
import json
import mmap
from pathlib import Path
import struct
import sys

sys.dont_write_bytecode = True
from dependency_inventory import edges
from generic_model import family, legacy_name
from startup import save

GENERIC = {
    "core::ptr::drop_in_place<...>": "generic Rust drop glue",
    "<&T as core::fmt::Debug>::fmt": "blanket Debug implementation for a reference to T",
    "chumsky::Parser::parse_with_state": "Parser trait parameterized by input, output, extra and parser type",
    "<sqlparser::ast::Statement as core::hash::Hash>::hash": "derived Hash::hash<H: Hasher>",
    "<alloc::vec::Vec<...> as alloc::vec::spec_from_iter::SpecFromIter<...>>::from_iter": "generic Vec iterator specialization",
    "<alloc::vec::into_iter::IntoIter<...> as core::iter::traits::iterator::Iterator>::try_fold": "generic element, accumulator, operation and result",
    "datafusion_common::tree_node::Transformed<...>::transform_sibling": "generic transformed node and callback",
    "<sqlparser::ast::ddl::CreateTable as core::hash::Hash>::hash": "derived Hash::hash<H: Hasher>",
    "core::iter::adapters::try_process": "generic iterator, residual and processing callback",
    "arrow_array::array::print_long_array": "generic array and item-formatting callback",
}
FAMILY_ROOTS = {
    "XML and XPath": {"xee-xpath", "xot"},
    "sketches": {"datasketches"},
    "JSON and VARIANT": {"jiter", "parquet-variant", "parquet-variant-json", "parquet-variant-compute"},
}


def section_hashes(path):
    values = {}
    with path.open("rb") as stream, mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as data:
        count, = struct.unpack_from("<I", data, 16)
        pos = 32
        for _ in range(count):
            cmd, length = struct.unpack_from("<II", data, pos)
            if cmd == 0x19:
                for n in range(struct.unpack_from("<I", data, pos + 64)[0]):
                    loc = pos + 72 + n * 80
                    sect, seg, _, size, offset = struct.unpack_from("<16s16sQQI", data, loc)
                    if size and offset:
                        label = ",".join(k.partition(b"\0")[0].decode() for k in (seg,sect))
                        values[label] = hashlib.sha256(data[offset:offset+size]).hexdigest()
            pos += length
    return values


def generic_counts(path):
    counts = {key: [0, 0, set()] for key in GENERIC}
    with gzip.open(path, "rt") as rows:
        for line in rows:
            r = json.loads(line)
            name = legacy_name(r["symbol"])
            if name is None:
                continue
            key = family(name)
            if key in counts:
                entry = counts[key]
                entry[0] += 1
                entry[1] += r["bytes"]
                entry[2].add(r["symbol"])
    return {k:dict(bodies=v[0],bytes=v[1],unique_symbols=len(v[2])) for k,v in counts.items()}


def reachable(root, children, omit):
    todo = [root]
    found = set()
    while todo:
        node = todo.pop()
        if node not in found and node[0] not in omit:
            found.add(node)
            todo.extend(children[node])
    return found


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("protocol","builds","maps","linked"):
        parser.add_argument(field,type=lambda p:Path(p).resolve())
    args = parser.parse_args()
    config = json.loads(args.protocol.read_text())
    graphs = json.loads(gzip.decompress((args.builds/"graphs.json.gz").read_bytes()))
    sums = list(csv.DictReader((args.maps/"crate-sizes.csv").open()))
    sizes = {r["crate"]:(int(r["linked_text"]),int(r["linked_readonly"])) for r in sums}
    hashes = {}
    counts = {}
    for build in ("forks-only","linked"):
        work = args.builds/build
        ordinary = section_hashes(work/"dar-original")
        mapped = section_hashes(work/"target"/config["target"]/"release/dar")
        assert ordinary == mapped, build + " mapped sections differ from the ordinary release"
        hashes[build] = ordinary
        counts[build] = generic_counts(args.maps/(build+"-text-symbols.jsonl.gz"))
    save(args.maps/"section-hashes.json",hashes)
    save(args.maps/"generic-families.json",[
        dict(family=k,definition=GENERIC[k],forks_only=counts["forks-only"][k],linked=counts["linked"][k])
        for k in sorted(GENERIC,key=lambda k:-counts["linked"][k]["bytes"])])
    stock = {(p["name"],p["version"]) for p in graphs["forks-only"]}
    linked = {(p["name"],p["version"]) for p in graphs["linked"]}
    cli, = [pair for pair in linked if pair[0]=="delta-arrow-reader-cli"]
    children = defaultdict(set)
    for child,parents in edges(args.linked,config).items():
        for parent in parents:
            children[parent].add(child)
    assert reachable(cli,children,set()) == linked
    families = {}
    for label, roots in FAMILY_ROOTS.items():
        exclusive = linked - reachable(cli,children,roots) - stock
        total = Counter()
        packages = []
        for pkg,version in sorted(exclusive):
            name = pkg+" "+version
            text,readonly = sizes.get(name,(0,0))
            total.update(text=text,readonly=readonly)
            packages.append(dict(package=pkg,version=version,text=text,readonly=readonly))
        families[label] = dict(packages=packages,**total)
    save(args.maps/"family-dependencies.json",families)


if __name__=="__main__":
    main()

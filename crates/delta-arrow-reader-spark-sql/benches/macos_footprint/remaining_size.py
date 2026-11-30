"""Reconcile all stripped file bytes with the final linked and forks-only maps."""

import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
import csv
import gzip
import json
from pathlib import Path
import re
import struct
import sys

sys.dont_write_bytecode = True

from attribute import crate_owners, write_csv
from map_model import macho_sections, object_crate


def disk_sections(binary):
    sections = macho_sections(binary)
    retained = {}
    with binary.open("rb") as stream:
        _, _, _, _, commands, _, _, _ = struct.unpack("<8I", stream.read(32))
        for _ in range(commands):
            cmd, size = struct.unpack("<II", stream.read(8))
            data = stream.read(size - 8)
            if cmd != 0x19:
                continue
            count, = struct.unpack_from("<I", data, 56)
            for index in range(count):
                pos = 64 + index * 80
                name, segment, address, length, offset, _, _, _, flags = struct.unpack_from("<16s16sQQ5I", data, pos)
                if not length:
                    continue
                if flags & 0xff in (1, 0x0c, 0x12):
                    assert offset == 0
                    continue
                assert offset > 0 and offset + length <= binary.stat().st_size
                key = tuple(x.rstrip(b"\0").decode() for x in (segment, name))
                section = sections[key]
                assert (section.address, section.size) == (address, length)
                retained[key] = section
    return retained


def extra_bytes(linker_map, sections, packages):
    ordered = sorted(sections.values(), key=lambda s: s.address)
    starts = [s.address for s in ordered]
    records = defaultdict(list)
    objects = {}
    mode = ""
    headings = {"# Object files:", "# Sections:", "# Symbols:", "# Dead Stripped Symbols:"}
    for line in linker_map.open(errors="replace"):
        if line.startswith("#") and line.rstrip() in headings:
            mode = line.rstrip()
        elif mode == "# Object files:" and (m := re.fullmatch(r"\[\s*(\d+)\]\s+(.+)", line.rstrip())):
            objects[int(m[1])] = object_crate(m[2], packages)
        elif mode == "# Symbols:" and (m := re.match(r"^(0x\w+)\s+(0x\w+)\s+\[\s*(\d+)\]", line)):
            address, size, owner = int(m[1], 16), int(m[2], 16), objects[int(m[3])]
            i = bisect_right(starts, address) - 1
            if size and i >= 0 and address < ordered[i].address + ordered[i].size:
                section = ordered[i]
                assert address + size <= section.address + section.size
                if section.kind == "other":
                    records[section].append((address, size, owner))
    result = Counter()
    for section in ordered:
        if section.kind != "other":
            continue
        cursor = section.address
        for address, size, owner in sorted(records[section]):
            fresh = address + size - max(cursor, address)
            if fresh > 0:
                result["unattributed bytes and padding"] += max(0, address - cursor)
                result[owner] += fresh
                cursor = address + size
        result["unattributed bytes and padding"] += section.address + section.size - cursor
    assert sum(result.values()) == sum(s.size for s in ordered if s.kind == "other")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("builds", "maps", "protocol", "forks", "linked"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    cfg = json.loads(args.protocol.read_bytes())
    with gzip.open(args.builds / "graphs.json.gz", "rt") as stream:
        graphs = json.load(stream)
    with (args.maps / "crate-sizes.csv").open() as stream:
        first = {r["crate"]: r for r in csv.DictReader(stream)}
    totals = {}
    sizes = {}
    section_sizes = {}
    for graph, checkout, label in (("forks-only", args.forks, "forks"), ("linked", args.linked, "linked")):
        directory = args.builds / graph
        stripped = directory / "dar-stripped"
        sections = disk_sections(stripped)
        assert sections == disk_sections(directory / "dar-original")
        deps = directory / "target" / cfg["target"] / "release/deps"
        owners = crate_owners(graphs[graph], deps, checkout.resolve())
        other = extra_bytes(args.maps / (graph + ".map"), sections, owners)
        section_sizes[graph] = {",".join(key): s.size for key, s in sections.items()}
        extra = stripped.stat().st_size - sum(s.size for s in sections.values())
        assert extra >= 0
        other["file headers, inter-section gaps and link-edit data"] = extra
        totals[graph] = {owner: (int(first.get(owner, {}).get(label + "_text", 0)),
                                int(first.get(owner, {}).get(label + "_readonly", 0)), other[owner])
                         for owner in first.keys() | other.keys()}
        sizes[graph] = stripped.stat().st_size
        assert sum(sum(parts) for parts in totals[graph].values()) == sizes[graph]
    rows = []
    for name in totals["forks-only"].keys() | totals["linked"].keys():
        left, right = [totals[g].get(name, (0, 0, 0)) for g in ("forks-only", "linked")]
        changes = [r - l for l, r in zip(left, right, strict=True)]
        rows.append((name, *left, *right, *changes, sum(changes)))
    assert sum(row[-1] for row in rows) == sizes["linked"] - sizes["forks-only"]
    header = ["crate_or_owner", "forks_code", "forks_readonly", "forks_other", "linked_code", "linked_readonly",
              "linked_other", "code_change", "readonly_change", "other_change", "total_change"]
    write_csv(args.maps / "all-file-by-owner.csv", header, sorted(rows, key=lambda r: (-r[-1], r[0])))
    l, r = section_sizes["forks-only"], section_sizes["linked"]
    write_csv(args.maps / "file-sections.csv", ["section", "forks_bytes", "linked_bytes", "change"],
              [(name, l.get(name, 0), r.get(name, 0), r.get(name, 0) - l.get(name, 0)) for name in sorted(l.keys() | r.keys())])
    print("Reconciled", sizes["linked"] - sizes["forks-only"], "stripped linked-minus-forks bytes.")


if __name__ == "__main__":
    main()

"""Account for linked Mach-O text and read-only data using the native linker map."""

from bisect import bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass
import gzip
import json
from pathlib import Path
import re
import struct


@dataclass(frozen=True)
class Section:
    segment: str
    section: str
    address: int
    size: int

    @property
    def kind(self):
        if (self.segment, self.section) == ("__TEXT", "__text"):
            return "text"
        if self.segment in ("__DATA_CONST", "__AUTH_CONST"):
            return "readonly"
        if self.segment == "__TEXT" and self.section not in (
            "__stubs", "__stub_helper", "__auth_stubs", "__unwind_info", "__eh_frame",
            "__init_offsets", "__gcc_except_tab"):
            return "readonly"
        return "other"


def macho_sections(executable):
    result = {}
    with executable.open("rb") as stream:
        fields = struct.unpack("<8I", stream.read(32))
        assert fields[0] == 0xfeedfacf and fields[1] == 0x0100000c
        for _ in range(fields[4]):
            cmd, size = struct.unpack("<II", stream.read(8))
            data = stream.read(size - 8)
            if cmd != 0x19:
                continue
            count, = struct.unpack_from("<I", data, 56)
            for n in range(count):
                pos = 64 + 80 * n
                sect, seg, addr, length = struct.unpack_from("<16s16sQQ", data, pos)
                seg, sect = [x.split(b"\0", 1)[0].decode() for x in (seg, sect)]
                if length:
                    result[seg, sect] = Section(seg, sect, addr, length)
    return result


def object_crate(descriptor, packages):
    # Apple's linker accepts both libname.rlib(member.o) and the indexed form.
    if match := re.search(r"(?:^|/)lib([^/()]+?)(?:-[0-9a-f]{8,})?\.rlib(?:\[|\(|$)", descriptor):
        name = match[1]
        archive = re.search(r"(?:^|/)(lib[^/()]+?\.rlib)(?:\[|\(|$)", descriptor)
        return packages.get(archive[1], packages.get(name, name))
    if match := re.search(r"(?:^|/)([^/()]+?)\.[^/]*\.rcgu\.o$", descriptor):
        name = match[1].split("-")[0]
        return "delta-arrow-reader-cli" if name == "dar" else packages.get(name, name)
    if ".a(" in descriptor or ".a[" in descriptor:
        name = re.search(r"(?:^|/)lib([^/]+?)\.a[\[(]", descriptor)
        return "native archive " + (name[1] if name else "other")
    return "system or linker"


def read_map(path, executable, packages):
    sections = macho_sections(executable)
    ordered = sorted(sections.values(), key=lambda section: section.address)
    starts = [s.address for s in ordered]
    objects = {}
    mode = ""
    map_sections = {}
    groups = defaultdict(list)
    dead = Counter()
    headings = {"# Object files:": "objects", "# Sections:": "sections",
                "# Symbols:": "symbols", "# Dead Stripped Symbols:": "dead"}
    with path.open(errors="replace") as lines:
        for line in lines:
            line = line.rstrip()
            if line in headings:
                mode = headings[line]
                continue
            if mode == "objects" and (m := re.fullmatch(r"\[\s*(\d+)\]\s+(.+)", line)):
                objects[int(m[1])] = object_crate(m[2], packages)
            elif mode == "sections" and (m := re.match(r"^(0x\w+)\s+(0x\w+)\s+(\S+)\s+(\S+)", line)):
                map_sections[m[3],m[4]] = (int(m[1],16),int(m[2],16))
            elif mode == "symbols" and (m := re.match(r"^(0x\w+)\s+(0x\w+)\s+\[\s*(\d+)\]\s+(.*)", line)):
                addr, length = int(m[1], 16), int(m[2], 16)
                if length == 0:
                    continue
                idx = bisect_right(starts, addr) - 1
                assert idx >= 0
                sect = ordered[idx]
                assert addr + length <= sect.address + sect.size, (sect.segment, sect.section)
                groups[sect].append((addr, length, objects[int(m[3])], m[4]))
            elif mode == "dead" and (m := re.match(r"^<<dead>>\s+(0x\w+)\s+\[\s*(\d+)\]", line)):
                dead[objects[int(m[2])]] += int(m[1], 16)
    for (seg, name), (addr, length) in map_sections.items():
        if length:
            actual = sections[seg,name]
            assert (actual.address, actual.size) == (addr, length)
    rows = defaultdict(Counter)
    text_symbols = []
    for sect in ordered:
        kind = sect.kind
        if kind == "other":
            continue
        cursor = sect.address
        for addr, length, crate, symbol in sorted(groups[sect]):
            fresh = addr + length - max(cursor, addr)
            if fresh <= 0:
                continue
            rows["unattributed bytes and padding"][kind] += max(0, addr - cursor)
            rows[crate][kind] += fresh
            if kind == "text":
                text_symbols.append((crate, symbol, fresh))
            cursor = max(cursor, addr + length)
        rows["unattributed bytes and padding"][kind] += sect.address + sect.size - cursor
    for kind in ("text","readonly"):
        assert sum(r[kind] for r in rows.values()) == sum(s.size for s in ordered if s.kind == kind)
    return rows, text_symbols, dead

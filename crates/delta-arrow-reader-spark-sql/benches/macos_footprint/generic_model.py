"""Group retained legacy Rust text symbols by their source-level generic family."""

import re
from collections import defaultdict

ESCAPES = {"SP":"@", "BP":"*", "RF":"&", "LT":"<", "GT":">", "LP":"(", "RP":")", "C":","}


def legacy_name(raw):
    match = re.fullmatch(r"_+ZN(.+?)E(?:[.$].*)?", raw)
    if not match:
        return None
    fields = []
    rest = match[1]
    while rest:
        digits = re.match(r"\d+", rest)
        if not digits:
            return None
        length = int(digits[0])
        rest = rest[digits.end():]
        if not 0 < length <= len(rest):
            return None
        part, rest = rest[:length], rest[length:]
        if re.fullmatch(r"h[0-9a-f]{16}", part):
            break
        if part.startswith("_$"):
            part = part[1:]
        def expand(m):
            code = m[1]
            return ESCAPES.get(code, chr(int(code[1:],16)) if re.fullmatch(r"u[0-9a-f]{2,6}",code) else m[0])
        fields.append(re.sub(r"\$([^$]+)\$", expand, part).replace("..","::"))
    return "::".join(fields) if fields else None


def family(path):
    parts = []
    i = 0
    while i < len(path):
        if path[i] != "<":
            parts.append(path[i])
            i += 1
            continue
        depth = 1
        j = i + 1
        while depth and j < len(path):
            depth += (path[j] == "<") - (path[j] == ">")
            j += 1
        if depth:
            return path
        inside = path[i+1:j-1]
        if (i == 0 or path[:i].endswith("::<")) and " as " in inside:
            parts.append("<" + family(inside) + ">")
        else:
            parts.append("<...>")
        i = j
    return "".join(parts)


def inventory(symbols):
    found = defaultdict(list)
    for owner, name, size in symbols:
        parsed = legacy_name(name)
        if parsed:
            key = family(parsed)
            found[key].append((owner, parsed, size))
    # Multiple retained function bodies can share the same demangled spelling.
    # Source checks distinguish generic definitions from ordinary repeated names.
    return sorted(((key, len(rows), sum(x[2] for x in rows), sorted(set(x[0] for x in rows)))
                   for key,rows in found.items() if len(rows)>1), key=lambda r:(-r[2],r[0]))

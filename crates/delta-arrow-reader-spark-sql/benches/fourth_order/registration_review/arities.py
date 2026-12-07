"""Read unambiguous positional arities from Spark's own documented usage notation."""

import re


def documented(name, usages):
    sizes = set()
    for text in usages:
        for form in text.split(" / "):
            m = re.fullmatch(re.escape(name) + r"\((.*)\)", form, re.I)
            if not m:
                continue
            body = m[1].strip()
            if not body:
                sizes.add(0)
                continue
            # SQL keyword grammars, variadics and embedded type notation are kept verbatim in the ledger.
            if re.search(
                r"[(){}|*+.]|\b(?:FROM|IN|AS|DISTINCT|OVER|FOR)\b", body, re.I
            ):
                continue
            if body.count("[") != body.count("]"):
                continue
            if not re.fullmatch(r"[a-zA-Z_0-9 ,\[\]]+", body):
                continue
            required = 1
            depth = 0
            for ch in body:
                if ch == "[":
                    depth += 1
                if ch == "]":
                    depth -= 1
                if ch == "," and depth == 0:
                    required += 1
            if body.startswith("["):
                required = 0
            sizes.update(range(required, body.count(",") + 2))
    return sorted(sizes)


def args(sql, name, mask):
    masked = mask.sub(lambda m: " " * len(m[0]), sql)
    call = re.search(r"(?<![a-zA-Z_0-9])" + re.escape(name) + r"\s*\(", masked, re.I)
    if not call:
        return None
    begin = call.end()
    depth = 0
    commas = []
    for i in range(begin, len(sql)):
        char = masked[i]
        if char == ")" and depth == 0:
            cuts = [begin, *[c + 1 for c in commas]]
            ends = [*commas, i]
            actual = (
                [sql[a:b].strip() for a, b in zip(cuts, ends, strict=True)]
                if sql[begin:i].strip()
                else []
            )
            return begin, i, actual
        if char in "([":
            depth += 1
        if char in ")]":
            depth -= 1
        if char == "," and depth == 0:
            commas.append(i)
    return None


def documented_extras(name):
    if name == "approx_count_distinct":
        return ["0.05"]
    if name == "percentile":
        return ["1"]
    if name.startswith("kll_merge_agg_"):
        return ["200"]
    if name in {"hll_union"}:
        return ["TRUE"]
    if name in {"theta_union", "theta_union_agg"}:
        return ["12"]
    if name.startswith("tuple_union"):
        return ["12", "'sum'"]
    if name.startswith(("tuple_intersection", "tuple_sketch_summary")):
        return ["'sum'"]
    if name in {"lag", "lead"}:
        return ["1", "NULL"]
    return []

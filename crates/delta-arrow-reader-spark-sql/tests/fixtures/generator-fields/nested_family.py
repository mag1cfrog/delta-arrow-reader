"""Nullable structs with fields nested inside arrays and maps."""
from family import array, field, mapping, struct

INNER = struct(field("code", "string", False))
DETAIL = struct(field("tags", array(INNER, False), False),
                field("quantities", mapping(array("long", False), False), False))
ITEM = struct(field("detail", DETAIL, False))
SCHEMA = struct(field("id", "long", False),
                field("required_records", array(ITEM, False), True),
                field("optional_records", array(ITEM, True), True))
value = (([("a",), ("b",)], {"x": [1, 2]}),)
ROWS = [(0, None, None), (1, [value], [value, None]), (2, [], [])]


def queries():
    out = {}
    for col in ("required_records", "optional_records"):
        for fn in ("inline", "inline_outer"):
            out[f"{fn}-{col}"] = f"SELECT id,{fn}({col}) FROM bench"
            out[f"{fn}-expr-{col}"] = f"SELECT id,{fn}(slice({col},1,2)) FROM bench"
        out[f"explode-{col}"] = f"SELECT id,explode({col}) AS element FROM bench"
        out[f"project-{col}"] = f"SELECT id,{col}.detail AS detail FROM bench"
    return out

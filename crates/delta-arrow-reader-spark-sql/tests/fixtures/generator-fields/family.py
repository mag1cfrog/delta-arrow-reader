"""Input and statement inventory for Spark generator field comparisons."""

def field(name, dtype, nullable):
    return dict(name=name, type=dtype, nullable=nullable, metadata={})


def struct(*fields):
    return dict(type="struct", fields=list(fields))


def array(dtype, nullable):
    return dict(type="array", elementType=dtype, containsNull=nullable)


def mapping(dtype, nullable):
    return dict(type="map", keyType="string", valueType=dtype, valueContainsNull=nullable)


RECORD = struct(field("n", "long", False), field("items", array("string", False), True))
SCHEMA = struct(
    field("id", "long", False),
    field("required_elements", array("long", False), True),
    field("optional_elements", array("long", True), True),
    field("m", mapping("long", True), True),
    field("required_values", mapping("long", False), True),
    field("records", array(RECORD, False), True),
    field("optional_records", array(RECORD, True), True),
    field("json_s", "string", True),
)
ROWS = [
    (0, None, None, None, None, None, None, None),
    (1, [4, 7], [4, None], {"a": 4, "b": None}, {"a": 4, "b": 7},
     [(4, ["a", "b"]), (7, None)], [(4, ["a", "b"]), None], '{"a":4,"b":null}'),
    (2, [], [], {}, {}, [], [], "{}"),
    (3, [9], [9], {"c": 9}, {"c": 9}, [(9, [])], [(9, [])], '[9,null]'),
]
COLLECTIONS = [f["name"] for f in SCHEMA["fields"][1:-1]]


def queries():
    cases = {}
    for col in COLLECTIONS:
        for name in ("explode", "posexplode"):
            for suffix in ("", "_outer"):
                fields = (["pos"] if name == "posexplode" else []) + (
                    ["k", "v"] if col in ("m", "required_values") else ["v"]
                )
                alias = "(" + ",".join(fields) + ")" if len(fields) > 1 else fields[0]
                cases[f"{name}{suffix}-{col}"] = f"SELECT id,{name}{suffix}({col}) AS {alias} FROM bench"
        for suffix in ("", "_outer"):
            cases[f"inline{suffix}-{col}"] = f"SELECT id,inline{suffix}({col}) FROM bench"
    for col in ("m", "required_values"):
        for suffix in ("", "_outer"):
            cases[f"inline{suffix}-entries-{col}"] = f"SELECT id,inline{suffix}(map_entries({col})) FROM bench"
    for col in COLLECTIONS:
        for name in ("stack", "json_tuple"):
            call = f"stack(2,{col},{col})" if name == "stack" else f"json_tuple(to_json({col}),'a')"
            cases[f"{name}-{col}"] = f"SELECT id,{call} AS v FROM bench"
            cases[f"{name}-outer-{col}"] = f"SELECT id,v FROM bench LATERAL VIEW OUTER {call} g AS v"
    cases["stack-padded"] = "SELECT id,stack(2,id,json_s,id) AS (n,s) FROM bench"
    cases["json_tuple-two"] = "SELECT id,json_tuple(json_s,'a','b') AS (a,b) FROM bench"
    cases["stack-padded-outer"] = "SELECT id,n,s FROM bench LATERAL VIEW OUTER stack(2,id,json_s,id) g AS n,s"
    cases["json_tuple-two-outer"] = "SELECT id,a,b FROM bench LATERAL VIEW OUTER json_tuple(json_s,'a','b') g AS a,b"
    for name in ("variant_explode", "variant_explode_outer"):
        for shape, lit in (("array", "[4,null]"), ("object", '{"a":4,"b":null}'), ("empty", "[]"), ("scalar", "1"), ("sql-null", None)):
            arg = "CAST(NULL AS VARIANT)" if lit is None else f"parse_json('{lit}')"
            cases[f"{name}-{shape}"] = f"SELECT * FROM {name}({arg})"
            cases[f"{name}-select-{shape}"] = f"SELECT {name}({arg})"
    return cases

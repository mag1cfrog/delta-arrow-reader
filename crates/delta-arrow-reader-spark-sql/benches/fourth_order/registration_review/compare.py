"""Compare complete ordinary rows as multisets and preserve both executed type descriptions."""

import base64
from collections import Counter
import datetime
import decimal
import gzip
import hashlib
import json
from pathlib import Path
import sys
import re
from pyspark.sql.types import VariantVal

import pyarrow as pa

HERE = Path(__file__).resolve().parent
BENCH = HERE.parents[1]


def canonical(x):
    return json.dumps(x, sort_keys=True, ensure_ascii=True, separators=(",", ":"))


def sha(x):
    return hashlib.sha256(canonical(x).encode()).hexdigest()


def spark_type(t):
    if isinstance(t, str):
        return {
            "void": "null",
            "integer": "int",
            "long": "bigint",
            "byte": "tinyint",
            "short": "smallint",
        }.get(t, t)
    if t["type"] == "array":
        return ["array", spark_type(t["elementType"])]
    if t["type"] == "map":
        return ["map", spark_type(t["keyType"]), spark_type(t["valueType"])]
    if t["type"] == "struct":
        return ["struct", [[f["name"], spark_type(f["type"])] for f in t["fields"]]]
    return t


def arrow_type(t):
    T = pa.types
    if T.is_dictionary(t):
        return arrow_type(t.value_type)
    if T.is_list(t) or T.is_large_list(t) or T.is_fixed_size_list(t):
        return ["array", arrow_type(t.value_type)]
    if T.is_map(t):
        return ["map", arrow_type(t.key_type), arrow_type(t.item_type)]
    if T.is_struct(t):
        return ["struct", [[f.name, arrow_type(f.type)] for f in t]]
    if T.is_string(t) or T.is_large_string(t) or T.is_string_view(t):
        return "string"
    if (
        T.is_binary(t)
        or T.is_large_binary(t)
        or T.is_binary_view(t)
        or T.is_fixed_size_binary(t)
    ):
        return "binary"
    if T.is_timestamp(t):
        return "timestamp" if t.tz else "timestamp_ntz"
    if T.is_date(t):
        return "date"
    if T.is_decimal(t):
        return f"decimal({t.precision},{t.scale})"
    if T.is_time(t):
        return "time" if t.unit == "us" else str(t)
    return {
        "int8": "tinyint",
        "int16": "smallint",
        "int32": "int",
        "int64": "bigint",
        "bool": "boolean",
        "halffloat": "half",
        "float": "float",
        "double": "double",
        "null": "null",
    }.get(str(t), str(t))


def arrow_value(v, t):
    if v is None:
        return None
    T = pa.types
    if T.is_dictionary(t):
        return arrow_value(v, t.value_type)
    if T.is_map(t):
        pairs = [
            [arrow_value(k, t.key_type), arrow_value(x, t.item_type)] for k, x in v
        ]
        return sorted(pairs, key=lambda a: json.dumps(a[0], sort_keys=True))
    if T.is_struct(t):
        return [arrow_value(v[f.name], f.type) for f in t]
    if T.is_list(t) or T.is_large_list(t) or T.is_fixed_size_list(t):
        return [arrow_value(x, t.value_type) for x in v]
    if isinstance(v, (bytes, bytearray)):
        return base64.b64encode(v).decode()
    if isinstance(v, datetime.datetime):
        if v.tzinfo:
            v = v.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        return v.isoformat()
    if isinstance(v, (datetime.date, datetime.time)):
        return v.isoformat()
    if isinstance(v, datetime.timedelta):
        return (v.days * 86400 + v.seconds) * 1000000 + v.microseconds
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, float):
        return v.hex()
    if isinstance(v, (str, int, bool)):
        return v
    raise TypeError("No value codec for the Arrow result type")


def field_type(field):
    if (field.metadata or {}).get(b"ARROW:extension:name") == b"arrow.parquet.variant":
        return "variant"
    return arrow_type(field.type)


def field_value(scalar, field):
    v = scalar.as_py()
    if field_type(field) == "variant" and v is not None:
        return json.loads(VariantVal(v["value"], v["metadata"]).toJson())
    return arrow_value(v, field.type)


def interval_values(table, expected, typ, months):
    if table.num_columns != 1:
        return None
    datatype = str(table.schema.field(0).type)
    if datatype == "month_interval":
        if not months.is_file():
            return None
        observed = json.loads(months.read_bytes())

        def convert(v):
            if v is None:
                return None
            m = re.fullmatch(
                r"INTERVAL '([+-]?)(\d+)(?:-(\d+))?' (YEAR TO MONTH|YEAR|MONTH)", v
            )
            if not m:
                raise ValueError
            n = int(m[2]) * (1 if m[4] == "MONTH" else 12) + int(m[3] or 0)
            return -n if m[1] == "-" else n
    elif datatype == "month_day_nano_interval" and typ == "interval":
        arr = table.column(0).combine_chunks()
        observed = [None if not v.is_valid else list(v.as_py()) for v in arr]

        def convert(v):
            if v is None:
                return None
            scales = {
                "year": (0, 12),
                "month": (0, 1),
                "week": (1, 7),
                "day": (1, 1),
                "hour": (2, 3600000000000),
                "minute": (2, 60000000000),
                "second": (2, 1000000000),
                "millisecond": (2, 1000000),
                "microsecond": (2, 1000),
            }
            parts = [0, 0, 0]
            pattern = r"([+-]?(?:\d+\.)?\d+)\s+(years?|months?|weeks?|days?|hours?|minutes?|seconds?|milliseconds?|microseconds?)"
            if re.sub(pattern, "", v).strip():
                raise ValueError
            for n, unit in re.findall(pattern, v):
                pos, factor = scales[unit.rstrip("s")]
                parts[pos] += int(decimal.Decimal(n) * factor)
            return parts
    else:
        return None
    try:
        return sorted(map(canonical, observed)) == sorted(
            canonical(convert(v[0])) for v in expected
        )
    except (TypeError, ValueError):
        return None


def compare(root, ref, native, query, differences):
    st, rt = native["status"], ref["status"]
    record = {"spark_status": rt, "staging_status": st}
    if "condition" in ref:
        record["spark_condition"] = ref["condition"]
    if "types" in ref:
        record["spark_types"] = [spark_type(t) for t in ref["types"]]
    if st != "ok":
        same_failure = rt == "error" and ref.get("condition") not in {
            "TypeError",
            "ValueError",
            "NOT_IMPLEMENTED",
            "Py4JError",
            "UNSUPPORTED_TIME_TYPE",
        }
        record["outcome"] = (
            "both_report_error" if same_failure else "staging_has_no_result"
        )
        return record
    with pa.memory_map(str(root / "arrow" / native["file"]), "r") as mapped:
        table = pa.ipc.open_stream(mapped).read_all()
    actual = [field_type(f) for f in table.schema]
    record.update(
        staging_types=actual,
        staging_rows=table.num_rows,
        staging_arrow_types=[str(f.type) for f in table.schema],
        source_sql_types=ref.get("types", []),
    )
    if rt not in {"ok", "spark_json_encoding"}:
        record["outcome"] = "spark_has_no_comparable_result"
        return record
    rows = ref.get("rows", ref.get("json_rows"))
    record["spark_rows"] = len(rows)
    different_types = actual != record["spark_types"]
    if different_types:
        record["outcome"] = "type_representation_needs_review"
    if rt == "spark_json_encoding":
        equal = interval_values(
            table,
            rows,
            record["spark_types"][0] if len(record["spark_types"]) == 1 else None,
            (root / "arrow" / native["file"]).with_suffix(".months.json"),
        )
        if equal is not None:
            record["values_match"] = equal
            if equal:
                record["outcome"] = "interval_values_match_qualifier_unverified"
            else:
                record["outcome"] = "interval_value_difference_needs_review"
            return record
        if not different_types:
            record["outcome"] = "spark_value_encoding_needs_review"
        return record
    try:
        values = [
            [
                field_value(col[i], f)
                for col, f in zip(table.columns, table.schema, strict=True)
            ]
            for i in range(table.num_rows)
        ]
        observed = sorted(canonical(row) for row in values)
    except (TypeError, ValueError, OverflowError, pa.ArrowException):
        if not different_types:
            record["outcome"] = "arrow_value_encoding_needs_review"
        return record
    expected = sorted(canonical(row) for row in rows)
    record.update(spark_rows_sha256=sha(expected), staging_rows_sha256=sha(observed))
    if different_types and observed == expected:
        record["values_match"] = True
    if not different_types:
        record["outcome"] = (
            "rows_and_types_match"
            if observed == expected
            else "value_difference_needs_review"
        )
    name = query["registration"].split(".")[-1]
    if re.search(r"(?i)unix_timestamp\(\s*\)", query["sql"]):
        record["outcome"] = "wall_clock_value_not_comparable"
    elif name == "collect_set" and not different_types:
        normalize = lambda rr: sorted(
            canonical(
                [sorted(v, key=canonical) if isinstance(v, list) else v for v in row]
            )
            for row in rr
        )
        if normalize(rows) == normalize(values):
            record["outcome"] = "unordered_set_and_types_match"
    elif (
        name == "mode"
        and "mode(col, false)" in query["sql"]
        and "(-10), (0), (10)" in query["sql"]
    ):
        allowed = {canonical([v]) for v in (-10, 0, 10)}
        if (
            len(observed) == len(expected)
            and set(observed + expected) <= allowed
            and not different_types
        ):
            record["outcome"] = "valid_mode_tie_and_types"
    if record["outcome"] in (
        "value_difference_needs_review",
        "type_representation_needs_review",
    ):
        differences.append(
            dict(
                id=query["id"],
                ansi=ref["ansi"],
                sql=query["sql"],
                spark_types=record["spark_types"],
                staging_types=actual,
                spark_rows=rows,
                staging_rows=values,
            )
        )
    return record


def main(root):
    queries = json.loads((root / "queries.json").read_bytes())
    reference = {
        (r["id"], r["ansi"]): r
        for r in map(json.loads, (root / "reference.jsonl").read_bytes().splitlines())
    }
    staging = {
        (r["id"], r["ansi"]): r
        for r in map(json.loads, (root / "staging.jsonl").read_bytes().splitlines())
    }
    assert (
        len(reference) == len(staging) == 2 * len(queries)
        and reference.keys() == staging.keys()
    )
    time_ref = {
        (r["id"], r["ansi"]): r
        for r in map(
            json.loads, (root / "time-reference.jsonl").read_bytes().splitlines()
        )
    }
    evidence = []
    differences = []
    for query in queries:
        modes = []
        for ansi in (False, True):
            k = query["id"], ansi
            row = compare(root, reference[k], staging[k], query, differences)
            if k in time_ref:
                row["time_enabled_reference"] = dict(
                    resolved=time_ref[k].get("resolved", []),
                    **compare(root, time_ref[k], staging[k], query, []),
                )
            modes.append(
                dict(ansi=ansi, resolved=reference[k].get("resolved", []), **row)
            )
        evidence.append(
            dict(
                id=query["id"],
                registration=query["registration"],
                sql_sha256=sha(query["sql"]),
                modes=modes,
            )
        )

    # Publish fully comparable values and clear SQL type differences. Interval
    # qualifiers and extension representations are kept in the main evidence.
    def comparable(t):
        if t in (
            "string",
            "binary",
            "int",
            "bigint",
            "tinyint",
            "smallint",
            "uint64",
            "null",
            "date",
        ):
            return True
        return (
            isinstance(t, list) and len(t) == 2 and t[0] == "array" and comparable(t[1])
        )

    confirmed = [
        v
        for v in differences
        if v["spark_types"] == v["staging_types"]
        or all(comparable(t) for t in v["spark_types"] + v["staging_types"])
    ]
    (root / "comparison-review.json").write_text(canonical(differences))
    report = canonical(confirmed).encode()
    assert all(v not in report for v in (b"/Users/", b"/home/", b"/private/"))
    (HERE / "ordinary-differences.json.gz").write_bytes(gzip.compress(report, mtime=0))
    data = canonical(evidence).encode()
    assert all(v not in data for v in (b"/Users/", b"/home/", b"/private/"))
    (HERE / "ordinary-results.json.gz").write_bytes(gzip.compress(data, mtime=0))
    print(
        "Ordinary calls",
        len(evidence),
        Counter(mode["outcome"] for row in evidence for mode in row["modes"]),
    )


if __name__ == "__main__":
    main(Path(sys.argv[1]))

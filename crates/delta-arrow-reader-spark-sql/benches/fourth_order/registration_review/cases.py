"""Select bounded ordinary examples from the Spark catalog for each registry role."""

from collections import Counter
import csv
import json
from pathlib import Path
import re
import sys

from arities import args, documented, documented_extras
from forms import forms

HERE = Path(__file__).resolve().parent
SKIP = re.compile(
    r"\b(?:reflect|try_reflect|java_method|aes_\w+|try_aes_\w+|secret|password|current_user|session_user|user|current_database|current_schema|current_catalog|input_file_\w+|rand|randn|random|uniform|randstr|uuid|shuffle|current_timestamp|localtimestamp|now|current_date|curdate|current_timezone|version|spark_version|monotonically_increasing_id|spark_partition_id|session_window|raise_error|assert_true|read_files|read_csv|read_parquet|http|https|file|java|static_invoke|system_property)\b",
    re.I,
)
QUOTE = re.compile(r"'(?:[^'\\]|\\.|'')*'|\"(?:[^\"\\]|\\.)*\"|`[^`]*`")


def window(sql, match):
    if re.search(r"\bOVER\s*\(", sql, re.I):
        return sql
    depth = 1
    masked = QUOTE.sub(lambda m: " " * len(m[0]), sql)
    for i in range(match.end(), len(sql)):
        depth += (masked[i] == "(") - (masked[i] == ")")
        if depth == 0:
            return sql[: i + 1] + " OVER ()" + sql[i + 1 :]
    return None


def select(catalog, ledger):
    queries, inventory = [], []
    for entry in ledger:
        name, kind, category = (entry[k] for k in ("name", "kind", "category"))
        reg = f"{kind}.{category}.{name}"
        doc = catalog[name]
        reasons = Counter()
        usage = []
        for line in doc["usage"].splitlines():
            line = line.strip().split(" - ", 1)
            if len(line) == 2 and len(line[0]) < 250:
                usage.append(line[0])
        for i, sql in enumerate(doc["examples"], 1):
            if SKIP.search(sql) or SKIP.search(name):
                reasons["context_or_private"] += 1
                continue
            if (
                len(sql) > 1600
                or not re.match(r"(?i)^select\b", sql)
                or ";" in QUOTE.sub(" ", sql)
            ):
                reasons["outside_fixed_examples"] += 1
                continue
            pattern = re.compile(
                r"(?<![a-zA-Z0-9_])" + re.escape(name) + r"\s*\(", re.I
            )
            match = pattern.search(QUOTE.sub(lambda m: " " * len(m[0]), sql))
            if not match:
                # A number of Spark entries document a SQL keyword without parentheses.
                if kind != "scalar" or not re.fullmatch(
                    r"(?i)SELECT\s+" + re.escape(name), sql.strip()
                ):
                    reasons["different_spelling_or_syntax"] += 1
                    continue
            if kind == "window" and match:
                sql = window(sql, match)
                if not sql:
                    reasons["no_window_form"] += 1
                    continue
            if kind == "aggregate" and re.search(r"\bOVER\s*\(", sql, re.I):
                reasons["window_form"] += 1
                continue
            queries.append(dict(id=f"{reg}/{i:02d}", registration=reg, sql=sql))
        for i, sql in enumerate(forms(name, kind), 1):
            queries.append(
                dict(id=f"{reg}/ordinary-{i:02d}", registration=reg, sql=sql)
            )
        sizes = documented(name, usage)
        available = [
            (q, parsed)
            for q in queries
            if q["registration"] == reg and (parsed := args(q["sql"], name, QUOTE))
        ]
        seen = {len(v[2]) for _, v in available}
        for size in sorted(set(sizes) - seen):
            for example, (start, end, values) in available:
                if len(values) < size:
                    extras = documented_extras(name)
                    reference = max(sizes)
                    if not extras or len(values) < reference - len(extras):
                        continue
                    values = values + extras[len(values) - (reference - len(extras)) :]
                if len(values) < size:
                    continue
                sql = (
                    example["sql"][:start]
                    + ", ".join(values[:size])
                    + example["sql"][end:]
                )
                queries.append(
                    dict(id=f"{reg}/arity-{size}", registration=reg, sql=sql)
                )
                break
        inventory.append(
            dict(
                registration=reg,
                documented=doc["documented"],
                documented_signatures=list(dict.fromkeys(usage)),
                finite_arities=sizes,
                example_count=len(doc["examples"]),
                skipped=dict(reasons),
            )
        )
    assert len({x["registration"] for x in inventory}) == len(ledger) == 632
    return queries, inventory


if __name__ == "__main__":
    catalog = json.loads(Path(sys.argv[1]).read_bytes())
    ledger = list(
        csv.DictReader(
            (HERE.parent / "literal_coverage/registration-coverage.csv").open()
        )
    )
    queries, inventory = select(catalog, ledger)
    root = Path(sys.argv[2])
    (root / "queries.json").write_text(json.dumps(queries))
    (root / "inventory.json").write_text(json.dumps(inventory))
    print(len(inventory), "registrations,", len(queries), "ordinary calls")

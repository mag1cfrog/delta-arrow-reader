"""Read the ordinary SQL examples shipped in the local Spark 4.2.0 distribution."""

import csv
import json
from pathlib import Path
import re
import sys

from pyspark.sql import SparkSession

HERE = Path(__file__).resolve().parent
LEDGER = HERE.parent / "literal_coverage/registration-coverage.csv"
PRIVATE = re.compile(
    r"\b(?:aes_\w+|try_aes_\w+|secret|password|reflect|java_method|current_user|session_user|user|current_catalog|input_file_name|hadoop_file|environment|system_property)\b",
    re.I,
)


def capture(output):
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("ordinary-registry-catalog")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        assert spark.version == "4.2.0"
        session = spark._jsparkSession.sessionState()
        lookup = session.functionRegistry()
        tables = session.tableFunctionRegistry()
        catalog = {}
        for registry in (tables, lookup):
            entries = registry.listFunction().iterator()
            while entries.hasNext():
                identifier = entries.next()
                catalog[identifier.funcName().lower()] = (registry, identifier)
        names = sorted({row["name"] for row in csv.DictReader(LEDGER.open())})
        result = {}
        for name in names:
            if name not in catalog:
                result[name] = {"usage": "", "examples": [], "documented": False}
                continue
            registry, identifier = catalog[name]
            try:
                item = registry.lookupFunction(identifier).get()
            except Exception as exc:
                result[name] = {
                    "usage": "",
                    "examples": [],
                    "documented": False,
                    "lookup_error": type(exc).__name__,
                }
                continue
            usage = item.getUsage() or ""
            usage = usage.replace("_FUNC_", name)
            queries = []
            if not PRIVATE.search(name):
                examples = item.getExamples() or ""
                for match in re.finditer(
                    r"(?ims)^\s*>\s*(SELECT\s+.+?);(?=\s*(?:\n|$))", examples
                ):
                    sql = match.group(1).replace("_FUNC_", name).strip()
                    if not PRIVATE.search(sql):
                        queries.append(sql)
            result[name] = dict(
                usage=usage,
                examples=list(dict.fromkeys(queries)),
                documented=True,
                expression_class=item.getClassName(),
            )
        output.write_text(json.dumps(result, ensure_ascii=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    capture(Path(sys.argv[1]))

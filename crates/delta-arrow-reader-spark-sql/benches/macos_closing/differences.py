"""List each closing comparison that needs attribution under rule 14."""

import argparse
import csv
from pathlib import Path
import sys

sys.dont_write_bytecode = True
from statements import ARMS, MANIFEST, cells
from table import series_result


def differences(args):
    flagged = []

    def check(session, label, result):
        if result.get("decision") == "slower":
            flagged.append(
                {
                    "session": session,
                    "cell": label,
                    "original": result["before"],
                    "final": result["after"],
                    "paired_change": result["delta"],
                    "floor": result["floor"],
                }
            )

    for name, path in (("function sweep", args.sweep), ("function repeat", args.repeat)):
        for key, decision in cells.read(path).items():
            check(name, key, decision)
    statement = cells.read(args.statements)["measurements"]
    for key, decision in statement.items():
        check("statements", key, decision)
    for row in cells.read(MANIFEST)["cells"]:
        if "reference_id" not in row:
            continue
        base = f"{row['suite']}/{row['reference_id']}/{row['reference']}/primary"
        cast = f"{row['suite']}/{row['id']}/{row['configuration']}/primary"
        if base in statement and cast in statement:
            left, right = (statement[k]["arms"] for k in (base, cast))
            change = series_result(
                {arm: [r - l for l, r in zip(left[arm], right[arm], strict=True)] for arm in ARMS}
            )
            check("projection-subtracted statements", row["label"], change)
    with args.table.open() as inp:
        for row in csv.DictReader(inp):
            if row["case"] == "paired/logical_median" and row["closing_decision"] == "slower":
                flagged.append(
                    {
                        "session": "25-statement logical median",
                        "cell": f"{row['case']}/{row['configuration']}",
                        "original": row["paired_original"],
                        "final": row["paired_final"],
                        "paired_change": row["final_minus_original"],
                        "floor": row["closing_floor"],
                    }
                )
    with args.output.open("x", newline="") as out:
        writer = csv.DictWriter(
            out,
            fieldnames=["session", "cell", "original", "final", "paired_change", "floor"],
            lineterminator="\n",
        )
        writer.writeheader()
        writer.writerows(flagged)
    print(len(flagged), "above-floor comparisons require attribution")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("sweep", "repeat", "statements", "table", "output"):
        cli.add_argument(name, type=lambda p: Path(p).resolve())
    differences(cli.parse_args())

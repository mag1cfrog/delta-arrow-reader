"""Run the closing repeat with every listed function admitted by preflight."""

import csv
from pathlib import Path
import sys

sys.dont_write_bytecode = True
BENCHES = Path(__file__).resolve().parents[1]
CLOSING = BENCHES / "macos_closing"


def listed_cases():
    with (BENCHES / "reports/second-round-168-macos-list.csv").open() as stream:
        rows = [row for row in csv.DictReader(stream)
                if row["suite"] == "functions" and row["session"] != "statements"]
    ids = {row["case"] for row in rows}
    assert len(rows) == 81 and len(ids) == 44
    return ids


if __name__ == "__main__":
    sys.path.insert(0, str(CLOSING))
    original = CLOSING / "function_sweep.py"
    source = original.read_text()
    anchor = '        selected = {case: proof for case, proof in selected.items() if case in repeat_ids}'
    assert source.count(anchor) == 1 and "--first" in sys.argv
    source = source.replace(anchor, "        repeat_ids.update(listed_cases())\n" + anchor)
    exec(compile(source, str(original), "exec"),
         {"__name__": "__main__", "__file__": str(original), "listed_cases": listed_cases})

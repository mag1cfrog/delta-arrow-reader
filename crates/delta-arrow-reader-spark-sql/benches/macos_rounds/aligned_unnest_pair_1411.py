"""Pair the #1411 generator statements and the native singleton UNNEST control."""

from pathlib import Path
import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
import generator_pair_1411 as generator


if __name__ == "__main__":
    manifest = Path(__file__).with_name("1411-aligned-unnest-statements.json")
    prior = {case["id"]: case for case in generator.frozen.cells.read(generator.MANIFEST)["functions"]}
    rows = generator.frozen.cells.read(manifest)["functions"]
    assert len(rows) == 4 and len({case["id"] for case in rows}) == 4
    assert all(case == prior[case["id"]] for case in rows if case["id"] in prior)
    with patch.object(generator, "MANIFEST", manifest):
        generator.main()

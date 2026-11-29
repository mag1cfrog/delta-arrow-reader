"""Pair Mac release builds against the frozen #1413 SQL manifest."""

import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
import generator_pair_1411 as pair

HISTORY = pair.frozen.BENCHES / "remaining_functions_1413"

if __name__ == "__main__":
    with patch.multiple(pair, HISTORY=HISTORY, MANIFEST=HISTORY / "manifest.json"):
        pair.main()

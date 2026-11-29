"""Pair the #1413 literal LIKE path and its two controls."""

import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
import generator_pair_1411 as pair

MANIFEST = pair.frozen.BENCHES / "macos_rounds" / "1413-like-selection-statements.json"

if __name__ == "__main__":
    with patch.object(pair, "MANIFEST", MANIFEST):
        pair.main()

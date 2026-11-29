"""Pair frozen Spark-only statements under the #1560 macOS schedule."""

import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
import generator_pair_1411 as pair

if __name__ == "__main__":
    with patch.object(pair, "MANIFEST", pair.frozen.BENCHES / "functions/manifest.json"):
        pair.main()

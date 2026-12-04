"""Compare binary UTF-8 entry points and malformed inputs with the committed #1411 outcomes."""

import argparse
import json
from pathlib import Path
import sys

sys.dont_write_bytecode = True
benches = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(benches / "macos_rounds"))
import utf8_pair_1411 as utf8


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("protocol", "staging", "candidate", "paired_proof", "output"):
        cli.add_argument(arg, type=lambda value: Path(value).resolve())
    args = cli.parse_args()
    prior = json.loads((benches / "macos_rounds/1411-utf8-null-ranges.json").read_bytes())
    reference = json.loads((benches / "reports/utf8-1411-macos-null-ranges-preflight.json").read_bytes())
    builds = json.loads(args.paired_proof.read_bytes())["builds"]
    utf8.preflight(args, {**prior, "cells": {}}, builds)
    result = json.loads((args.output / "proof.json").read_bytes())
    assert not result["excluded"]
    for case, roles in result["validation"].items():
        for role, measured in roles.items():
            for mode, outcome in measured["modes"].items():
                expected = reference["validation"][case]["candidate"]["modes"][mode]
                assert all(outcome[k] == expected[k] for k in ("types", "rows_sha256", "names"))
            assert result["invalid_utf8"][role] == reference["invalid_utf8"]["candidate"]


if __name__ == "__main__":
    main()

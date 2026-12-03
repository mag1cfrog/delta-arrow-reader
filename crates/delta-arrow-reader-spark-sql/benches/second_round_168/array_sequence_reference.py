"""Compute full canonical row digests for three SEQUENCE shapes on the frozen function input."""

import hashlib
import json
from pathlib import Path

MASK = (1 << 64) - 1


def positive(row):
    value = (row + 0x13915EED20261119) & MASK
    value = ((value ^ (value >> 30)) * 0xBF58476D1CE4E5B9) & MASK
    value = ((value ^ (value >> 27)) * 0x94D049BB133111EB) & MASK
    return (value ^ (value >> 31)) % 15 + 1


def digests():
    hashes = {shape: hashlib.sha256(b"[") for shape in ("ascending", "descending", "nonnull")}
    # The driver sorts encoded row strings, whose first field is the decimal id.
    for index, row in enumerate(sorted(range(1_000_000), key=str)):
        p = positive(row) if row % 16 else None
        for shape, hasher in hashes.items():
            start = (0 if p is None else p) if shape == "nonnull" else p
            step = -1 if shape == "descending" else 1
            values = None if start is None else [str(start + step * n) for n in range(3)]
            encoded = json.dumps([str(row), values], separators=(",", ":"))
            if index:
                hasher.update(b",")
            hasher.update(json.dumps(encoded).encode())
    for h in hashes.values():
        h.update(b"]")
    return {shape: h.hexdigest() for shape, h in hashes.items()}


if __name__ == "__main__":
    import argparse
    import gzip
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("closing_reference", type=Path)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    results = digests()
    with gzip.open(args.closing_reference) as stream:
        known = next(r["final"]["outcomes"] for l in stream if (r := json.loads(l))["id"] == "scalar.array.sequence")
    assert all(v["rows_sha256"] == results["ascending"] for v in known.values())
    args.output.write_text(json.dumps(results, indent=2) + "\n")

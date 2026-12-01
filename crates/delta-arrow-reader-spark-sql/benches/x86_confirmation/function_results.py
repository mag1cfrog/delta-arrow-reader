"""Gate each function on full typed outputs before admitting it to paired timing."""

import importlib.util
from itertools import zip_longest
from pathlib import Path
import runpy
import sys
import tempfile
import time

from cells_linux import frozen
from linux_session import BENCHES, invoke

spec = importlib.util.spec_from_file_location("closing_proof", BENCHES / "macos_closing/function_proof.py")
closing = importlib.util.module_from_spec(spec)
spec.loader.exec_module(closing)
sys.path.insert(0, str(BENCHES / "functions"))
try:
    original = runpy.run_path(str(BENCHES / "functions/run.py"))
finally:
    sys.path.pop(0)


def linux_call(binary, args, work, timeout):
    work.mkdir(parents=True)
    status, records, _, _ = invoke(binary, args, timeout)
    return status, records


closing.call = linux_call


def observe(binary, case, manifest, work):
    return closing.observe(binary, case, manifest, work, time.monotonic() + 300, original)


def proof_for_case(before, after, case, manifest, scratch):
    with tempfile.TemporaryDirectory(dir=scratch) as temp:
        root = Path(temp)
        left = observe(before, case, manifest, root / "before")
        right = observe(after, case, manifest, root / "after")
        repeatable = True
        if case["id"] == "scalar.array.shuffle":
            for name, binary, initial in (("before", before, left), ("after", after, right)):
                second = observe(binary, case, manifest, root / (name + "-repeat"))
                repeatable &= initial["outcomes"] == second["outcomes"]
        equal = left["outcomes"] == right["outcomes"] and left.get("projections") == right.get("projections")
        examples = {}
        for mode in left["outcomes"].keys() & right["outcomes"].keys():
            old, new = left["outcomes"][mode], right["outcomes"][mode]
            if old.get("rows_sha256") == new.get("rows_sha256") or "rows_sha256" not in old or "rows_sha256" not in new:
                continue
            arrays = [frozen.read(root / side / "plans" / f"{mode}.rows.json") for side in ("before", "after")]
            for index, (a, b) in enumerate(zip_longest(*arrays)):
                if a != b:
                    examples[mode] = {"sorted_rank": index, "before": a, "after": b}
                    break
        eligible = {"eligible", "same_verified"}
        return {"id": case["id"], "manifest": str(manifest.relative_to(BENCHES)), "equal": equal,
                "repeatable": repeatable, "before": left, "after": right, "first_differences": examples,
                "time": repeatable and equal and all(r["eligibility"]["status"] in eligible for r in (left, right))}


def proof_self_check(binary, scratch):
    case, = [r for r in frozen.read(frozen.FUNCTIONS)["functions"] if r["id"] == "scalar.string.left"]
    evidence = proof_for_case(binary, binary, case, frozen.FUNCTIONS, scratch)
    assert evidence["time"] and evidence["equal"]
    assert all(r["rows_sha256"] and r["types"] and r["rows"] == 1_000_000
               for r in evidence["after"]["outcomes"].values())
    return evidence

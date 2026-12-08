"""Capture rule inputs and verify each observed plan against the canonical trace."""
import argparse
from collections import Counter
import csv
import gzip
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "third_round_168"))
from floor_study import BASE, SUITES, cells, selected, statements
from native import archive, emit


def capture(binary, fixture, case, mode, reference):
    proc = subprocess.run([binary, "trace", fixture, mode, "shape", reference, case],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=180)
    if proc.returncode:
        raise RuntimeError(f"trace failed for {case}/{mode}, exit {proc.returncode}")
    shapes = []
    traces = []
    for line in proc.stdout.splitlines():
        if line.startswith(b"{"):
            traces.append(json.loads(line))
        elif line.startswith((b"SHAPE\t", b"PHYSICAL\t")):
            kind, stage, roots, expressions, widths, *opaque = line.decode().split("\t")
            assert re.fullmatch(r"[a-zA-Z0-9_. /:()-]+", stage)
            widths = json.loads(widths)
            assert widths and all(isinstance(n, int) and n >= 0 for n in widths)
            item = dict(stage=stage, plan="logical" if kind == "SHAPE" else "physical",
                        nodes=len(widths), widths=widths, root_expressions=int(roots),
                        expression_nodes=int(expressions))
            if opaque:
                names = json.loads(opaque[0])
                assert all(re.fullmatch(r"[A-Za-z0-9_() :.-]+", name) for name in names)
                item["opaque_operators"] = names
            shapes.append(item)
    trace, = traces
    assert trace["id"] == case and trace["configuration"] == mode
    return trace, shapes


def collect(canonical, observed, proof, output):
    binary = SUITES[0]
    baseline = statements.source_receipt(canonical)
    instrumented = statements.source_receipt(observed)
    assert baseline["source"] == instrumented["source"] == BASE
    assert cells.read(proof / "proof.json")["build"] == baseline
    specs = selected(binary)
    assert len(specs) == 120
    output.mkdir()
    summary = []
    with archive(output / "shapes.jsonl.gz") as stream, tempfile.TemporaryDirectory() as tmp:
        emit(stream, dict(kind="builds", canonical=baseline, observed=instrumented))
        reference = Path(tmp) / "canonical.jsonl"
        for spec in specs:
            case, mode = spec["id"], spec["configuration"]
            before, empty = capture(canonical / binary, proof / "delta", case, mode, "-")
            assert not empty
            reference.write_text(json.dumps(before, separators=(",", ":")) + "\n")
            _, shapes = capture(observed / binary, proof / "delta", case, mode, reference)
            stages = Counter(s["stage"] for s in shapes)
            assert all(stages[s] for s in ("analyzer", "logical_optimizer",
                       "default.initial_physical_plan", "physical_optimizer"))
            if mode.startswith("spark"):
                assert all(stages[s] for s in ("spark.output_rename", "spark.resolver_output",
                           "spark.after_scan_rename_merge", "sail.align_result_metadata"))
            else:
                assert stages["native.resolution_output"]
            emit(stream, dict(kind="trace", case=case, configuration=mode,
                              canonical_trace_matches=True, shapes=shapes))
            for i, item in enumerate(shapes):
                widths = item["widths"]
                summary.append(dict(case=case, configuration=mode, visit=i, stage=item["stage"],
                               plan=item["plan"], nodes=len(widths), root_fields=widths[0],
                               field_slots=sum(widths), expression_roots=item["root_expressions"],
                               expression_nodes=item["expression_nodes"],
                               opaque_operators=",".join(item.get("opaque_operators", []))))
    with gzip.open(output / "stages.csv.gz", "wt", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=summary[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(summary)
    print(f"Verified {len(specs)} structural traces and {len(summary)} stage visits.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("canonical", "observed", "proof", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    collect(args.canonical, args.observed, args.proof, args.output)

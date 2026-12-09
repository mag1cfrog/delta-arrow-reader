"""Reduce planning phase observations without counting nested timers twice."""

import argparse
from collections import Counter, defaultdict
import csv
import gzip
import json
from pathlib import Path
from statistics import median

# Each group lists inclusive siblings; nested spans are only used via split().
LOGICAL = {
    "substitution": ("logical.substitution",),
    "ast conversion": ("logical.ast_conversion",),
    "timezone normalization": ("logical.timezone",),
    "resolver preparation": ("logical.resolver_preparation",),
    "resolution": ("logical.resolution", "native.resolution"),
}
PARSER = {
    "lexing": ("logical.parsing.fast_lexing", "logical.parsing.lexing"),
    "parser construction": ("logical.parsing.fast_construction", "logical.parsing.parser_construction"),
    "grammar": ("logical.parsing.fast_grammar", "logical.parsing.parse"),
}
PHYSICAL = {
    "planning preparation": ("physical.preparation",),
    "analyzer": ("physical.analyzer",),
    "metadata alignment": ("physical.planner.align_result_metadata",),
    "runtime lowering": ("physical.planner.spark_lowering",),
    "extension order scan": ("physical.planner.extension_order_scan",),
    "declaration handling": ("physical.planner.drop_declaration_inputs",),
    "random seed binding": ("physical.planner.seeded_rand_binding",),
    "physical optimizer": ("default.optimization",),
    "output rename": ("physical.rename",),
}
LOWERING = {
    "projection expression construction": ("default.projection.expressions",),
    "projection construction": ("default.projection.build",),
}


def split(total, components, residual):
    return {**components, residual: total - sum(components.values())}


def sample_parts(sample, logical, physical):
    spans = Counter()
    for name, duration in sample:
        _, span = name.split("/", 1)
        spans[span] += duration

    def read(groups):
        return {stage: sum(spans[key] for key in keys) for stage, keys in groups.items()}

    parse = spans["logical.parsing"] + spans["native.parsing"]
    source = {**read(LOGICAL), **split(parse, read(PARSER), "remaining parse")}
    logic = split(logical, source, "logical residual")
    projection = sum(value for key, value in spans.items() if key.endswith("/optimize_projections/body"))
    optimization = split(spans["physical.optimizer"], {"logical projection rule": projection},
                         "other logical optimizer")
    lower = split(spans["default.lowering"], read(LOWERING), "other initial physical planning")
    compiled = split(physical, {**read(PHYSICAL), **optimization, **lower}, "physical residual")
    assert sum(logic.values()) == logical and sum(compiled.values()) == physical
    return logic, compiled


def average(parts):
    n = len(parts)
    all_keys = set().union(*(p.keys() for p in parts))
    return {key: sum(p.get(key, 0) for p in parts) / n for key in all_keys}


def process(row, phase):
    wall = row[phase + "_ns"]
    ranked = sorted(range(len(wall)), key=wall.__getitem__)
    mid = len(ranked) // 2
    center = ranked[mid:mid + 1] if len(ranked) % 2 else ranked[mid - 1:mid + 1]
    if not row["events"][center[0]]:
        return median(wall), {}
    vectors = []
    for i in center:
        logical, physical = sample_parts(row["events"][i], row["logical_ns"][i], row["physical_ns"][i])
        vectors.append({"logical": logical, "physical": physical, "total": {**logical, **physical}}[phase])
    parts = average(vectors)
    assert sum(parts.values()) == median(wall)
    return median(wall), parts


def noise(a, b):
    return max(abs(median(a) - median(b)), (max(a) - min(a)) / 2, (max(b) - min(b)) / 2)


def paired(records, case, mode, phase, count, role):
    pairs = {}
    for cfg in (mode, "native-configured"):
        pairs[cfg] = [[records[case, cfg, count, f"{role}-{arm}", block, phase]
                       for block in range(1, 10)] for arm in ("a", "b")]

    def series(cfg, stage=None):
        return [[wall if stage is None else parts[stage] for wall, parts in arm] for arm in pairs[cfg]]

    def compare(stage=None):
        spark, native = (series(cfg, stage) for cfg in pairs)
        delta = [sum(right) / 2 - sum(left) / 2 for right, left in zip(zip(*spark), zip(*native))]
        return delta, noise(*spark) + noise(*native)

    delta, floor = compare()
    block = sorted(range(9), key=delta.__getitem__)[4]
    components = {}
    for stage in sorted(pairs[mode][0][block][1]):
        series_delta, stage_floor = compare(stage)
        components[stage] = [series_delta[block], median(series_delta), stage_floor]
    if components:
        assert sum(r[0] for r in components.values()) == delta[block]
    return delta[block], floor, block + 1, components


def reduce(samples, schedules, definition):
    records = {}
    files = sorted(samples.glob("block-*.jsonl.gz"))
    assert len(files) == 9
    for block, raw in enumerate(files, 1):
        with gzip.open(raw, "rt") as stream:
            header = json.loads(next(stream))
            assert header["kind"] == "session" and header["block"] == block
            for line in stream:
                row = json.loads(line)
                assert row["status"] == "ok" and row["block"] == block
                record, = row["records"]
                key = record["id"], record["configuration"], row["count"], row["arm"], block
                for phase in ("logical", "physical", "total"):
                    slot = (*key, phase)
                    assert slot not in records
                    records[slot] = process(record, phase)
    with schedules.open() as stream:
        chosen = [r for r in csv.DictReader(stream)
                  if r["chosen"] == "True" and r["configuration"].startswith("spark-")]
    derived = json.loads(definition.read_text())["derived"]["paired/logical_median"]["members"]
    output = []
    for row in chosen:
        case, mode, phase, count = (row["case"], row["configuration"],
                                    row["metric"].removesuffix("_ns"), int(row["retained"]))
        if case == "paired/logical_median":
            for cfg in (mode, "native-configured"):
                for arm in ("canonical-a", "canonical-b", "observed-a", "observed-b"):
                    for block in range(1, 10):
                        data = [records[name, cfg, count, arm, block, phase] for name in derived]
                        center = sorted(data, key=lambda item: item[0])[len(data) // 2]
                        records[case, cfg, count, arm, block, phase] = center
        canonical, floor, _, _ = paired(records, case, mode, phase, count, "canonical")
        observed, observed_floor, block, parts = paired(records, case, mode, phase, count, "observed")
        signal = "slower" if canonical > floor else "faster" if canonical < -floor else "within floor"
        output.append(dict(case=case, mode=mode, phase=phase, count=count, canonical_gap_ns=canonical,
                           canonical_floor_ns=floor, state=signal, observer_gap_ns=observed,
                           observer_floor_ns=observed_floor,
                           observer_shift=abs(observed - canonical) > floor + observed_floor,
                           observer_median_block=block, components=parts))
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("samples", "schedules", "definition", "output"):
        parser.add_argument(field, type=Path)
    args = parser.parse_args()
    data = reduce(args.samples, args.schedules, args.definition)
    with args.output.open("x") as stream:
        json.dump(data, stream, indent=2)
        stream.write("\n")

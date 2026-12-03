"""Measure Spark-only window extrema and check every output against Spark 4.2.0."""

import argparse
import gzip
import hashlib
import json
from pathlib import Path
import runpy
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
BENCHES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHES / 'macos_rounds'))
import percentile_profile_1516 as profile
from generator_profile_1411 import wrap_method
from native import archive, call, check_host, emit, session
from run import source_receipt

frozen = profile.frozen
build = frozen.mac_build
cells = frozen.cells
MODES = ('spark-off', 'spark-on')
EXTRA = ('operand_setup', 'inner_update', 'inner_retract', 'inner_evaluate', 'empty_probe', 'update_arguments', 'retract_arguments')
NAMES = 'OperandSetup InnerUpdate InnerRetract InnerEvaluate EmptyProbe UpdateArguments RetractArguments'
SAIL = Path('vendor/sail/crates/sail-function/src/aggregate/max_min_by.rs')


def observer(work, paths, recipe):
    expr = work / recipe['EXPR']
    phases = (*recipe['PHASES'], *EXTRA)
    names = recipe['NAMES'] + ' ' + NAMES
    factory = recipe['aggregate_factory']
    with patch.dict(factory.__globals__, {'NAMES': names, 'PHASES': phases}):
        for path, transform in (
            (expr / 'aggregate.rs', factory), (expr / 'window/sliding_aggregate.rs', recipe['sliding']),
            (expr / 'window/window_expr.rs', recipe['window_output']),
        ):
            paths[path] = transform(path.read_text())
    window = expr / 'window/sliding_aggregate.rs'
    for var, phase in [('update','UpdateArguments'), ('retract','RetractArguments')]:
        anchor = f'accumulator.{var}_batch(&{var})?'
        paths[window] = build.replace(paths[window], anchor,
            f'probe::record(Phase::{phase}, {var}_clock, {var}_bound);\n                ' + anchor)
    src = work / SAIL
    text = recipe['add_import'](src.read_text(), profile.IMPORT)
    marker = 'impl Accumulator for SlidingInt64ByKeyAccumulator'
    before, part = text.split(marker)
    for old, new in [
        ('        let values = as_int64_array(&arrays[0])?;',
         '        probe::record(Phase::EmptyProbe, std::time::Instant::now(), 0);\n'
         '        let started = std::time::Instant::now();\n        let values = as_int64_array(&arrays[0])?;'),
        ('        for (offset, (key, value)) in keys.iter().zip(values.iter()).enumerate() {',
         '        probe::record(Phase::OperandSetup, started, keys.len());\n'
         '        for (offset, (key, value)) in keys.iter().zip(values.iter()).enumerate() {'),
    ]:
        part = build.replace(part, old, new)
    text = before + marker + part
    for name, phase, nr in [('update_batch', 'InnerUpdate', 'arrays[0].len()'),
                            ('retract_batch', 'InnerRetract', 'arrays[1].len()'),
                            ('evaluate', 'InnerEvaluate', '1')]:
        text = wrap_method(text, marker, 'fn ' + name + '(', phase, nr)
    paths[src] = text


def build_release(args, cfg):
    base_overlay = build.overlay
    def with_proof(work, targets):
        paths = base_overlay(work, targets)
        recipe = runpy.run_path(str(work / 'benches/window_aggregates_1408/instrument.py'))
        driver = work / 'benches/functions.rs'
        paths[driver] = recipe['driver'](paths[driver], args.role == 'observed')
        if args.role == 'observed':
            observer(work, paths, recipe)
        return paths
    with patch.object(build, 'overlay', with_proof):
        build.build(cfg['source'], args.worktree, args.target, args.output, ('functions',))
    receipt = cells.read(args.output / 'receipt.json')
    receipt.update(extrema_driver=build.digest(Path(__file__)), role=args.role)
    cells.write(args.output / 'receipt.json', receipt)


def receipts(args, cfg):
    builds = {r: source_receipt(getattr(args, r)) for r in ('ordinary', 'observed')}
    assert all(b['source'] == cfg['source'] and b['role'] == r and b['extrema_driver'] == build.digest(Path(__file__))
               for r, b in builds.items())
    return builds


def preflight(args, cfg, builds):
    oracle_file = BENCHES / 'reports/second-round-1414-spark42.json'
    oracle = cells.read(oracle_file)
    assert oracle['spark'] == '4.2.0' and len(oracle['comparisons']) == 4
    references = {(r['case'], r['ansi']): r for r in oracle['comparisons']}
    checks, excluded = [], {}
    for source in builds:
        binary = getattr(args, source) / 'functions'
        for case in cfg['cases']:
            work = args.output / source / case
            status, result = call(binary, ['preflight', args.manifest, case, work / 'plans'], work, 300)
            assert status == 'ok' and len(result) == 1
            row = result[0]
            assert row['input_rows'] == 1_000_000
            for mode in MODES:
                reference = references[case, 'true' if mode == 'spark-on' else 'false']
                expected = gzip.decompress((oracle_file.parent / reference['file']).read_bytes())
                assert hashlib.sha256(expected).hexdigest() == reference['result_sha256']
                outcome, = [r for r in row['results'] if r['configuration'] == mode]
                item = {'release': source, 'case': case, 'mode': mode, 'reference_sha256': reference['result_sha256'],
                        'status': outcome['status'], 'equal': False}
                if outcome['status'] == 'ok':
                    actual, seen = bytearray(len(expected)), bytearray(len(expected))
                    valid = True
                    for encoded in cells.read(work / 'plans' / (mode + '.rows.json')):
                        idx, value = json.loads(encoded)
                        idx = int(idx)
                        if not 0 <= idx < len(expected) or seen[idx] or value is not None and not -15 <= int(value) <= 15:
                            valid = False
                            break
                        seen[idx] = 1
                        actual[idx] = 128 if value is None else int(value) % 256
                    item.update(rows=outcome['rows'], executed_types=outcome['types'], read_rows=outcome['source_guard_rows'],
                                result_sha256=hashlib.sha256(actual).hexdigest(),
                                plan_sha256=build.digest(work / 'plans' / (mode + '.plan')),
                                equal=valid and all(seen) and actual == expected and outcome['types'] == ['Int64', 'Int64']
                                and outcome['rows'] == outcome['source_guard_rows'] == len(expected))
                if not item['equal']:
                    excluded[case] = 'Complete Spark rows, executed types or source row count differed.'
                checks.append(item)
    cells.write(args.output / 'proof.json', {'protocol_sha256': build.digest(args.protocol),
                'oracle_sha256': build.digest(oracle_file), 'builds': builds, 'checks': checks, 'excluded': excluded})


def measure(args, cfg, builds):
    proof = cells.read(args.proof)
    assert proof['builds'] == builds and proof['protocol_sha256'] == build.digest(args.protocol)
    assert cfg['samples'] == cells.read(frozen.SCHEDULE)['samples']['functions'] == 9
    assert build.digest(frozen.SCHEDULE) == cfg['schedule_sha256']
    cases = [c for c in cfg['cases'] if c not in proof['excluded']]
    roots = ((args.output, 'SESSION'), (frozen.REPO, 'REPOSITORY'), (Path.home(), 'HOME_ROOT'))
    deadline = time.monotonic() + cfg['max_seconds']
    with session(args.protocol) as stamp:
        args.output.mkdir()
        with archive(args.output / 'samples.jsonl.gz') as stream:
            emit(stream, {'kind': 'session', **stamp, 'phases': cfg['phases'], 'builds': builds,
                          'proof_sha256': build.digest(args.proof)}, roots)
            for block in range(1,10):
                direction = 1 if block % 2 else -1
                for case in cases[::direction]:
                    for mode in MODES[::direction]:
                        cell = {'suite':'functions', 'id':case, 'configuration':mode, 'process_timeout_seconds':240,
                                'function_manifest':str(args.manifest.relative_to(BENCHES))}
                        for arm in ('ordinary-a','observed-a','ordinary-b','observed-b')[::direction]:
                            check_host()
                            role = arm.split('-')[0]
                            path = args.output / str(block) / case / mode / arm
                            status, rows = cells.process(getattr(args, role), cell, 9, path, {}, deadline, block)
                            phases = profile.read_snapshots(path) if role == 'observed' else []
                            emit(stream, {'kind':'process', 'block':block, 'arm':arm, 'cell':cell, 'status':status,
                                          'records':rows, 'phase_snapshots':phases}, roots)
                            assert status == 'ok'
                            _, samples = cells.function_samples('functions', rows, cell, 9)
                            assert all(s['output_rows'] == s['input_rows'] == 1_000_000 for s in samples)
                            if role == 'observed':
                                profile.slots(phases, cfg['phases'], 9)
                print(f'Window extrema block {block}/9', flush=True)


if __name__ == '__main__':
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest='action', required=True)
    for action, paths in [('build', ('worktree','target')), ('preflight', ('ordinary','observed')),
                          ('measure', ('ordinary','observed','proof'))]:
        parser = sub.add_parser(action)
        for path in ('protocol', *paths, 'output'):
            parser.add_argument(path, type=lambda s: Path(s).resolve())
        if action == 'build':
            parser.add_argument('role', choices=('ordinary','observed'))
    args = cli.parse_args()
    config = cells.read(args.protocol)
    args.manifest = BENCHES / config['manifest']
    assert config['blocks'] == 9 and build.digest(args.manifest) == config['manifest_sha256']
    if args.action == 'build':
        build_release(args, config)
    elif args.action == 'preflight':
        preflight(args, config, receipts(args, config))
    else:
        measure(args, config, receipts(args, config))

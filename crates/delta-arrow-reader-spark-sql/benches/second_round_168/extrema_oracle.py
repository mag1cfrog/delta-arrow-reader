"""Capture Spark 4.2.0 window outputs on the frozen million-row function input."""

import argparse
import gzip
import hashlib
import json
from pathlib import Path

from pyspark.sql import SparkSession

ROWS = 1_000_000
MASK = 2**64 - 1
NULL = 128


def input_value(row):
    if row % 16 == 0:
        return None
    value = (row + 0x13915EED20261119) & MASK
    value = ((value ^ (value >> 30)) * 0xBF58476D1CE4E5B9) & MASK
    value = ((value ^ (value >> 27)) * 0x94D049BB133111EB) & MASK
    return ((value ^ (value >> 31)) % 31) - 15


def capture(work, manifest, output):
    work.mkdir(parents=True)
    output.mkdir(parents=True, exist_ok=True)
    fixture = work / 'input.csv'
    with fixture.open('w') as stream:
        for row in range(ROWS):
            value = input_value(row)
            stream.write(f"{row},{row % 4096},{'' if value is None else value}\n")
    cases = json.loads(manifest.read_bytes())['functions']
    assert {c['id'] for c in cases} == {'window.window.max_by', 'window.window.min_by'}
    spark = (SparkSession.builder.master('local[2]').appName('window-extrema-reference')
             .config('spark.ui.enabled', 'false').config('spark.driver.host', '127.0.0.1')
             .config('spark.driver.bindAddress', '127.0.0.1')
             .config('spark.sql.session.timeZone', 'UTC').config('spark.sql.shuffle.partitions', '4')
             .getOrCreate())
    try:
        assert spark.version == '4.2.0'
        spark.read.schema('id LONG, grp INT, i LONG').csv(str(fixture)).createOrReplaceTempView('bench')
        receipt = {'spark': spark.version, 'input_sha256': hashlib.sha256(fixture.read_bytes()).hexdigest(),
                   'rows': ROWS, 'comparisons': []}
        for case in cases:
            name = case['id'].split('.')[-1]
            expected = bytearray(ROWS)
            for row in range(ROWS):
                first = row if name == 'max_by' else max(row % 4096, row - 4 * 4096)
                value = input_value(first)
                expected[row] = NULL if value is None else value % 256
            for ansi in ('false', 'true'):
                spark.conf.set('spark.sql.ansi.enabled', ansi)
                frame = spark.sql(case['spark_sql'])
                types = [field.dataType.simpleString() for field in frame.schema]
                assert types == ['bigint', 'bigint']
                result = work / f'{name}-{ansi}'
                frame.write.mode('error').option('nullValue', 'NULL').csv(str(result))
                actual, seen = bytearray(ROWS), bytearray(ROWS)
                for part in sorted(result.glob('part-*.csv')):
                    with part.open() as source:
                        for line in source:
                            row, raw = line.strip().split(',')
                            row = int(row)
                            assert 0 <= row < ROWS and not seen[row]
                            seen[row] = 1
                            value = None if raw == 'NULL' else int(raw)
                            assert value is None or -15 <= value <= 15
                            actual[row] = NULL if value is None else value % 256
                assert all(seen) and actual == expected
                filename = f'second-round-1414-{name.replace("_", "-")}-spark42.i8.gz'
                packed = gzip.compress(actual, mtime=0)
                target = output / filename
                if target.exists():
                    assert gzip.decompress(target.read_bytes()) == actual
                else:
                    target.write_bytes(packed)
                receipt['comparisons'].append({'case': case['id'], 'ansi': ansi, 'rows': ROWS,
                    'types': types, 'file': filename, 'result_sha256': hashlib.sha256(actual).hexdigest()})
        (output / 'second-round-1414-spark42.json').write_text(json.dumps(receipt, indent=2) + '\n')
    finally:
        spark.stop()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for path in ('work', 'manifest', 'output'):
        parser.add_argument(path, type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    capture(args.work, args.manifest, args.output)

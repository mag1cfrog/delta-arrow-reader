"""Export the function driver's seven generator columns and their Spark schema."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import shutil

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]
COLUMNS = ("arr", "i", "id", "json_s", "m", "p", "records")

def spark_type(dtype):
    if pa.types.is_struct(dtype):
        return dict(type="struct", fields=[spark_field(f) for f in dtype])
    if pa.types.is_list(dtype):
        return dict(type="array", elementType=spark_type(dtype.value_type), containsNull=dtype.value_field.nullable)
    if pa.types.is_map(dtype):
        return dict(type="map", keyType=spark_type(dtype.key_type), valueType=spark_type(dtype.item_type),
                    valueContainsNull=dtype.item_field.nullable)
    return {"string": "string", "int64": "long", "int32": "integer"}[str(dtype)]

def spark_field(f):
    return dict(name=f.name, type=spark_type(f.type), nullable=f.nullable, metadata={})

def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()

def write_parquet(work):
    with pa.memory_map(str(work / "input.arrow")) as source:
        reader = pa.ipc.open_stream(source)
        schema = reader.schema
        assert tuple(schema.names) == COLUMNS
        with pq.ParquetWriter(work / "input.parquet", schema) as writer:
            for batch in reader:
                index = schema.get_field_index("records")
                records = batch.column(index)
                # Parquet represents a NULL list with no physical children.
                canonical = pa.array(records.to_pylist(), type=records.type)
                assert canonical.to_pylist() == records.to_pylist()
                writer.write_batch(batch.set_column(index, schema.field(index), canonical))
    assert pq.ParquetFile(work / "input.parquet").metadata.num_rows == 1_000_000
    schema_json = dict(type="struct", fields=[spark_field(f) for f in schema])
    (work / "spark-schema.json").write_text(json.dumps(schema_json) + "\n")
    return schema_json

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", type=Path)
    parser.add_argument("work", type=Path)
    args = parser.parse_args()
    work = args.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    old = BENCHES / "fifth_order/ordinary_cost"
    spec = importlib.util.spec_from_file_location("ordinary_export", old / "export_fixture.py")
    ordinary = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ordinary)
    if not (work / "input.arrow").exists():
        driver = (BENCHES / "functions.rs").read_text()
        prefix = driver[:driver.index("struct Sessions {")].removesuffix("#[derive(Clone)]\n")
        body = """
#[test]
fn write_generator_input() -> Result<()> {
    let batches = input()?;
    let schema = batches[0].schema();
    let indices = [COLUMNS].iter().map(|name| schema.index_of(name))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let file = std::fs::File::create_new("input.arrow")?;
    let mut writer = arrow::ipc::writer::StreamWriter::try_new(file, &schema.project(&indices)?)?;
    let mut count = 0;
    for batch in batches {
        writer.write(&batch.project(&indices)?)?;
        count += batch.num_rows();
    }
    writer.finish()?;
    assert_eq!(count, ROWS);
    Ok(())
}
""".replace("COLUMNS", ", ".join(json.dumps(n) for n in COLUMNS))
        binary = ordinary.build_test(BENCHES.parent, args.target.resolve(), "generator_cost_input_export", prefix + body)
        subprocess.run([binary, "--exact", "write_generator_input"], cwd=work, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, check=True)
    schema = write_parquet(work)
    binary = ordinary.build_test(BENCHES.parent, args.target.resolve(), "generator_cost_spark_row_encoder",
                                 (old / "encode_result.rs").read_text())
    shutil.copy2(binary, work / "row_encoder")
    receipt = dict(rows=1_000_000, columns=COLUMNS, spark_schema=schema, driver_sha256=digest(BENCHES / "functions.rs"),
                   arrow_sha256=digest(work / "input.arrow"), parquet_sha256=digest(work / "input.parquet"))
    (work / "fixture.json").write_text(json.dumps(receipt, indent=2) + "\n")

if __name__ == "__main__":
    main()

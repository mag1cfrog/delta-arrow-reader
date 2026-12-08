"""Export the ordinary function driver's selected input columns for the Spark reference."""

import argparse
import json
from pathlib import Path
import subprocess
import shutil

COLUMNS = ("arr", "d", "grp", "hex_s", "i", "id", "json_s", "p", "s", "s2", "ts", "url_s")
DRIVER = Path(__file__).resolve().parents[2] / "functions.rs"

def build_test(crate, target, name, source):
    entry = crate / "tests" / (name + ".rs")
    with entry.open("x") as fp:
        fp.write(source)
    try:
        result = subprocess.run(
            ["cargo", "+1.96.0", "test", "--no-run", "--locked", "--offline", "-j3",
             "--test", name, "--target-dir", target, "--message-format=json"],
            cwd=crate, capture_output=True,
        )
        artifact = None
        for line in result.stdout.splitlines():
            try:
                record = json.loads(line)
            except ValueError:
                continue
            if record.get("reason") == "compiler-artifact" and record["target"]["name"] == name:
                artifact = record["executable"]
            if record.get("reason") == "compiler-message" and record["message"]["level"] == "error":
                message = record["message"]
                print("Build error", (message.get("code") or {}).get("code"),
                      [s["line_start"] for s in message["spans"] if s["is_primary"]])
        if result.returncode or not artifact:
            raise SystemExit("Verification tool build failed")
        return artifact
    finally:
        entry.unlink()


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("target", type=Path)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    if (output / "input.arrow").exists():
        raise SystemExit("Input export already exists")
    crate = DRIVER.parent.parent
    source = DRIVER.read_text()
    # Use the checked-in generator verbatim. Imports through the fixture are
    # sufficient. The timing and SQL execution code have no role in this export.
    prefix = source[:source.index("struct Sessions {")]
    if prefix.rstrip().endswith("#[derive(Clone)]"):
        prefix = prefix[:prefix.rindex("#[derive(Clone)]")]
    columns = ", ".join(json.dumps(c) for c in COLUMNS)
    export = """
#[test]
fn export_ordinary_columns() -> Result<()> {
    let batches = input()?;
    let schema = batches.first().ok_or("empty fixture")?.schema();
    let indices = [COLUMNS].iter()
        .map(|name| schema.index_of(name))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let output = std::fs::File::create_new("input.arrow")?;
    let mut writer = arrow::ipc::writer::StreamWriter::try_new(output, &schema.project(&indices)?)?;
    let mut count = 0;
    for batch in batches {
        let projected = batch.project(&indices)?;
        count += projected.num_rows();
        writer.write(&projected)?;
    }
    writer.finish()?;
    assert_eq!(count, ROWS);
    Ok(())
}
""".replace("COLUMNS", columns)
    target = args.target.resolve()
    binary = build_test(crate, target, "fifth_ordinary_input_export", prefix + export)
    with open("/dev/null", "wb") as quiet:
        result = subprocess.run([binary, "--exact", "export_ordinary_columns"],
                                cwd=output, stdout=quiet, stderr=quiet)
    if result.returncode:
        raise SystemExit("Fixture export failed")
    import pyarrow as pa
    import pyarrow.parquet as pq

    with pa.memory_map(str(output / "input.arrow")) as source:
        reader = pa.ipc.open_stream(source)
        with pq.ParquetWriter(output / "input.parquet", reader.schema) as writer:
            for batch in reader:
                writer.write_batch(batch)
    assert pq.ParquetFile(output / "input.parquet").metadata.num_rows == 1_000_000
    encoder = build_test(crate, target, "fifth_ordinary_encoded_rows",
                         Path(__file__).with_name("encode_result.rs").read_text())
    shutil.copy2(encoder, output / "row_encoder")
    print("Exported 1,000,000 rows and", len(COLUMNS), "columns.")


if __name__ == "__main__":
    main()

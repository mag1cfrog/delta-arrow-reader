//! Encode Spark's Parquet rows with the ordinary Rust proof driver's row convention.
//! Build as an integration test, then run in a completed Spark output directory.
#[path = "support/spark_results.rs"]
mod spark_results;

use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use spark_results::{TestResult, encode_value};
use std::fs;
use std::io::{BufWriter, Write};

#[test]
fn encode_spark_result() -> TestResult {
    let mut rows = Vec::new();
    let mut parts = 0;
    for entry in fs::read_dir(".")? {
        let file = entry?.path();
        if file.extension().is_none_or(|ext| ext != "parquet") {
            continue;
        }
        parts += 1;
        let reader = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(file)?)?.build()?;
        for batch in reader {
            let batch = batch?;
            for index in 0..batch.num_rows() {
                let values = batch
                    .columns()
                    .iter()
                    .map(|column| encode_value(column.as_ref(), index))
                    .collect::<TestResult<Vec<_>>>()?;
                rows.push(serde_json::to_string(&values)?);
            }
        }
    }
    assert!(parts > 0);
    rows.sort_unstable();
    let mut writer = BufWriter::new(fs::File::create_new("spark.rows.json")?);
    serde_json::to_writer(&mut writer, &rows)?;
    writer.flush()?;
    Ok(())
}

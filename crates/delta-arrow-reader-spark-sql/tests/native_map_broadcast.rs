//! Exercise native nested functions with scalar and column list arguments.
use std::error::Error;

use arrow::{array::Array, util::display::array_value_to_string};
use datafusion::prelude::SessionContext;
use flate2::read::GzDecoder;
use serde::Deserialize;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Deserialize)]
struct Case {
    sql: String,
    reference: Outcome,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Outcome {
    Rows { rows: Vec<Vec<Option<String>>> },
    Error { error: String },
}

#[tokio::test]
async fn list_arguments_match_the_column_controls() -> TestResult {
    let cases: Vec<Case> = serde_json::from_reader(GzDecoder::new(
        include_bytes!("fixtures/native-map-broadcast/native-controls.json.gz").as_slice(),
    ))?;
    let session = SessionContext::new();
    session.sql("CREATE VIEW bench AS SELECT CAST(column1 AS BIGINT) AS id FROM (VALUES (0),(1),(2),(3))").await?.collect().await?;
    for case in cases {
        let result = async { session.sql(&case.sql).await?.collect().await }.await;
        match case.reference {
            Outcome::Error { error } => {
                let actual = result.expect_err("expected the column control's error");
                assert_eq!(actual.to_string(), error, "{}", case.sql);
            }
            Outcome::Rows { rows } => {
                let mut actual = Vec::new();
                for batch in result? {
                    for row in 0..batch.num_rows() {
                        let values = batch
                            .columns()
                            .iter()
                            .map(|column| {
                                column
                                    .is_valid(row)
                                    .then(|| array_value_to_string(column.as_ref(), row))
                                    .transpose()
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        actual.push(values);
                    }
                }
                assert_eq!(actual, rows, "{}", case.sql);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn scalar_list_broadcasts_across_arrow_offset_types() -> TestResult {
    use std::sync::Arc;

    use arrow::{
        array::{ArrayRef, FixedSizeListArray, LargeListArray},
        datatypes::Int32Type,
        record_batch::RecordBatch,
    };

    let session = SessionContext::new();
    let rows = vec![Some(vec![Some(10)]), Some(vec![Some(20)])];
    let wide: ArrayRef = Arc::new(LargeListArray::from_iter_primitive::<Int32Type, _, _>(
        rows.clone(),
    ));
    let fixed: ArrayRef = Arc::new(FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
        rows, 1,
    ));
    session.register_batch(
        "lists",
        RecordBatch::try_from_iter([("wide", wide), ("fixed", fixed)])?,
    )?;
    for col in ["wide", "fixed"] {
        let sql = format!(
            "SELECT \"map\"(make_array('a'), {col}), \"map\"({col}, make_array('a')) FROM lists"
        );
        let batches = session.sql(&sql).await?.collect().await?;
        let actual = batches
            .iter()
            .flat_map(|b| (0..b.num_rows()).map(move |row| (b, row)))
            .map(|(b, row)| {
                Ok((
                    array_value_to_string(b.column(0), row)?,
                    array_value_to_string(b.column(1), row)?,
                ))
            })
            .collect::<TestResult<Vec<_>>>()?;
        assert_eq!(
            actual,
            [
                ("{a: 10}".into(), "{10: a}".into()),
                ("{a: 20}".into(), "{20: a}".into())
            ],
            "{col}"
        );
    }
    Ok(())
}

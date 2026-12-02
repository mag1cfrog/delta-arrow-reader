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

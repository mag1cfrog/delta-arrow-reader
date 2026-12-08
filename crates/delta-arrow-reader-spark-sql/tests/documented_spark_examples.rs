//! Replay the bounded registration examples against their recorded outcomes.

use std::error::Error;
use std::io::Read;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Field};
use arrow::util::display::array_value_to_string;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use flate2::read::GzDecoder;
use serde::Deserialize;
use serde_json::{Value, json};

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Deserialize)]
struct Case {
    id: String,
    sql: String,
}

fn field_type(field: &Field) -> Value {
    let kind = field.data_type();
    if let Some(name) = field.metadata().get("ARROW:extension:name") {
        return json!(["extension", name, storage_type(kind)]);
    }
    storage_type(kind)
}

fn storage_type(kind: &DataType) -> Value {
    match kind {
        DataType::Struct(fields) => json!([
            "struct",
            fields
                .iter()
                .map(|f| json!([f.name(), field_type(f)]))
                .collect::<Vec<_>>()
        ]),
        DataType::List(f) => json!(["list", field_type(f)]),
        DataType::LargeList(f) => json!(["large_list", field_type(f)]),
        DataType::FixedSizeList(f, n) => json!(["fixed_list", n, field_type(f)]),
        DataType::Map(f, sorted) => json!(["map", sorted, field_type(f)]),
        DataType::Dictionary(k, v) => json!(["dictionary", storage_type(k), storage_type(v)]),
        _ => json!(kind.to_string()),
    }
}

fn elements(array: &ArrayRef) -> TestResult<Vec<Value>> {
    (0..array.len()).map(|row| value(array, row)).collect()
}

fn value(array: &ArrayRef, row: usize) -> TestResult<Value> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    let result = match array.data_type() {
        DataType::List(_) => json!(elements(&array.as_list::<i32>().value(row))?),
        DataType::LargeList(_) => json!(elements(&array.as_list::<i64>().value(row))?),
        DataType::FixedSizeList(_, _) => json!(elements(&array.as_fixed_size_list().value(row))?),
        DataType::Struct(_) => json!(
            array
                .as_struct()
                .columns()
                .iter()
                .map(|col| value(col, row))
                .collect::<TestResult<Vec<_>>>()?
        ),
        DataType::Map(_, _) => {
            let entries = array.as_map().value(row);
            let mut pairs = (0..entries.len())
                .map(|i| {
                    Ok(json!([
                        value(entries.column(0), i)?,
                        value(entries.column(1), i)?
                    ]))
                })
                .collect::<TestResult<Vec<_>>>()?;
            pairs.sort_by_cached_key(Value::to_string);
            json!(pairs)
        }
        DataType::Float64 => json!(format!(
            "{:016x}",
            array
                .as_primitive::<arrow::datatypes::Float64Type>()
                .value(row)
                .to_bits()
        )),
        DataType::Float32 => json!(format!(
            "{:08x}",
            array
                .as_primitive::<arrow::datatypes::Float32Type>()
                .value(row)
                .to_bits()
        )),
        _ => json!(array_value_to_string(array, row)?),
    };
    Ok(result)
}

fn failure(stage: &str, message: String) -> Value {
    let mut conditions = message
        .split('[')
        .skip(1)
        .filter_map(|part| part.split_once(']').map(|(code, _)| code))
        .filter(|code| {
            code.len() >= 5
                && code
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_' || b == b'.')
        })
        .collect::<Vec<_>>();
    conditions.sort_unstable();
    conditions.dedup();
    let lower = message.to_ascii_lowercase();
    let category = [
        "not implemented",
        "not supported",
        "unresolved",
        "unknown",
        "invalid argument",
        "no table named",
        "expected",
        "coercion",
        "during planning",
        "did not compile",
        "optimizer rule",
        "execution error",
    ]
    .into_iter()
    .find(|s| lower.contains(s))
    .unwrap_or("other");
    json!({"stage":stage,"conditions":conditions,"category":category})
}

async fn observed(ctx: &SessionContext, case: &Case, ansi: bool) -> TestResult<Value> {
    let options = SparkSqlOptions {
        ansi_mode: ansi,
        ..Default::default()
    };
    let query = match plan_query(ctx, &case.sql, &options).await {
        Ok(q) => q,
        Err(e) => return Ok(failure("analysis", e.to_string())),
    };
    let physical = match query.create_physical_plan(ctx).await {
        Ok(p) => p,
        Err(e) => return Ok(failure("physical_planning", e.to_string())),
    };
    let types: Vec<_> = physical
        .schema()
        .fields()
        .iter()
        .map(|f| field_type(f))
        .collect();
    let batches = match collect(physical, ctx.task_ctx()).await {
        Ok(batches) => batches,
        Err(e) => return Ok(failure("execution", e.to_string())),
    };
    let mut rows = Vec::new();
    for batch in &batches {
        for i in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| value(column, i))
                    .collect::<TestResult<Vec<_>>>()?,
            );
        }
    }
    rows.sort_by_cached_key(|r| json!(r).to_string());
    Ok(json!({"stage":"ok","types":types,"rows":rows}))
}

fn read_fixture<R: Read, T: serde::de::DeserializeOwned>(reader: R) -> TestResult<T> {
    Ok(serde_json::from_reader(GzDecoder::new(reader))?)
}
#[derive(Deserialize)]
struct Example {
    #[serde(flatten)]
    case: Case,
    modes: Vec<Expected>,
    type_probe: Option<String>,
}

#[derive(Deserialize)]
struct Expected {
    ansi: bool,
    verdict: String,
    issue: Option<u32>,
    native: Value,
    spark: Value,
    sql_types: Option<Vec<String>>,
    platform_rows: Option<std::collections::BTreeMap<String, Value>>,
}

fn epoch_seconds() -> TestResult<i64> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs()
        .try_into()?)
}

fn clock_agrees(id: &str, text: &str, start: i64, end: i64) -> bool {
    if id == "scalar.datetime.unix_timestamp/01" {
        return text
            .parse::<i64>()
            .is_ok_and(|s| (start - 1..=end + 1).contains(&s));
    }
    let Some((hour, rest)) = text.split_once(':') else {
        return false;
    };
    let Some((minute, second)) = rest.split_once(':') else {
        return false;
    };
    let whole = second.split('.').next().unwrap_or_default();
    let (Ok(h), Ok(m), Ok(s)) = (
        hour.parse::<i64>(),
        minute.parse::<i64>(),
        whole.parse::<i64>(),
    ) else {
        return false;
    };
    if !(0..24).contains(&h) || !(0..60).contains(&m) || !(0..60).contains(&s) {
        return false;
    }
    let day = start.div_euclid(86400) * 86400;
    let utc = day + h * 3600 + m * 60 + s;
    [utc - 86400, utc, utc + 86400]
        .into_iter()
        .any(|t| (start - 1..=end + 1).contains(&t))
}

fn normalize(id: &str, result: &mut Value, spark: &Value, start: i64, end: i64) -> TestResult<()> {
    // The Spark capture encodes a scalar DOUBLE NaN as "nan", with no sign or payload.
    if spark["types"] == json!(["double"])
        && spark["rows"] == json!([["nan"]])
        && let Some(bits) = result["rows"][0][0]
            .as_str()
            .and_then(|s| u64::from_str_radix(s, 16).ok())
        && f64::from_bits(bits).is_nan()
    {
        result["rows"][0][0] = json!("nan");
    }

    match id {
        "scalar.datetime.unix_timestamp/01" | "scalar.datetime.current_time/01" => {
            let rows = result["rows"]
                .as_array_mut()
                .ok_or("clock returned no rows")?;
            if rows.len() != 1
                || !rows[0][0]
                    .as_str()
                    .is_some_and(|v| clock_agrees(id, v, start, end))
            {
                return Err("value is outside the query clock interval".into());
            }
            rows[0][0] = json!("query clock");
        }
        "aggregate.aggregate.collect_set/01" | "window.window.collect_set/01" => {
            for row in result["rows"].as_array_mut().ok_or("missing set rows")? {
                row[0]
                    .as_array_mut()
                    .ok_or("expected set members")?
                    .sort_by_cached_key(Value::to_string);
            }
        }
        "aggregate.aggregate.mode/04" | "window.window.mode/04" => {
            let rows = result["rows"].as_array_mut().ok_or("missing mode rows")?;
            let first = rows
                .first()
                .and_then(|r| r[0].as_str())
                .ok_or("missing mode value")?
                .to_owned();
            if !matches!(first.as_str(), "-10" | "0" | "10") || !rows.iter().all(|r| r[0] == first)
            {
                return Err("invalid mode for the tied input".into());
            }
            for row in rows {
                row[0] = json!("tied mode");
            }
        }
        _ => {}
    }
    Ok(())
}

#[tokio::test]
async fn replay_documented_spark_examples() -> TestResult<()> {
    let examples: Vec<Example> =
        read_fixture(include_bytes!("fixtures/documented-replay/ordinary.json.gz").as_slice())?;
    assert_eq!(examples.len(), 1432);
    let ctx = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let mut ids = std::collections::BTreeSet::new();
    let mut differences = Vec::new();
    for example in examples {
        let id = &example.case.id;
        assert!(ids.insert(id.clone()), "duplicate ID {id}");
        assert_eq!(
            example.modes.iter().map(|m| m.ansi).collect::<Vec<_>>(),
            [false, true],
            "{id}"
        );
        for mut mode in example.modes {
            assert!(matches!(
                mode.verdict.as_str(),
                "exact match" | "documented limit" | "open difference"
            ));
            assert_eq!(
                mode.issue.is_some(),
                mode.verdict == "open difference",
                "{id}"
            );
            assert!(mode.spark["status"].is_string(), "{id}");
            if let Some(variants) = mode.platform_rows
                && let Some(rows) = variants.get(std::env::consts::OS)
            {
                mode.native["rows"] = rows.clone();
            }
            if let Some(sql) = &example.type_probe {
                let probe = Case {
                    id: id.clone(),
                    sql: sql.clone(),
                };
                let expected_types = mode.sql_types.as_ref().ok_or("missing SQL types")?;
                let actual = observed(&ctx, &probe, mode.ansi).await?;
                if actual["rows"] != json!([expected_types]) {
                    differences.push(format!("{id} (ANSI {}) SQL types", mode.ansi));
                }
            }
            let start = epoch_seconds()?;
            let mut actual = observed(&ctx, &example.case, mode.ansi).await?;
            let end = epoch_seconds()?;
            if normalize(id, &mut actual, &mode.spark, start, end).is_err() || actual != mode.native
            {
                differences.push(format!("{id} (ANSI {})", mode.ansi));
            }
        }
    }
    assert!(
        differences.is_empty(),
        "documented outcomes changed: {}",
        differences.join(", ")
    );
    Ok(())
}

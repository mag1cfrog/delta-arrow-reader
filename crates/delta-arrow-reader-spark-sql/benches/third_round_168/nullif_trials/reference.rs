//! Least-work DOUBLE NULLIF reference for the six frozen statement shapes.

use std::fmt::{Display, Formatter};

use arrow::buffer::{BooleanBuffer, NullBuffer};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::physical_expr::PhysicalExpr;

use super::*;

fn equal(left: f64, right: f64) -> bool {
    left == right || (left.is_nan() && right.is_nan())
}

fn validity(left: &Float64Array, mut keep: impl FnMut(usize) -> bool) -> Float64Array {
    let mask = NullBuffer::new(BooleanBuffer::collect_bool(left.len(), |i| {
        !left.is_null(i) && keep(i)
    }));
    let nulls = (mask.null_count() != 0).then_some(mask);
    Float64Array::new(left.values().clone(), nulls)
}

fn nullif(left: ColumnarValue, right: ColumnarValue) -> Result<ColumnarValue> {
    match (left, right) {
        (
            ColumnarValue::Scalar(ScalarValue::Float64(left)),
            ColumnarValue::Scalar(ScalarValue::Float64(right)),
        ) => {
            let value = left.filter(|&left| right.is_none_or(|right| !equal(left, right)));
            Ok(ColumnarValue::Scalar(ScalarValue::Float64(value)))
        }
        (ColumnarValue::Array(left), ColumnarValue::Scalar(ScalarValue::Float64(right))) => {
            let a = left.as_primitive::<Float64Type>();
            let Some(right) = right else {
                return Ok(ColumnarValue::Array(left));
            };
            let result = if right.is_nan() {
                validity(a, |i| !a.value(i).is_nan())
            } else {
                validity(a, |i| a.value(i) != right)
            };
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
        (ColumnarValue::Array(left), ColumnarValue::Array(right)) => {
            let a = left.as_primitive::<Float64Type>();
            let b = right.as_primitive::<Float64Type>();
            assert_eq!(a.len(), b.len());
            let result = validity(a, |i| b.is_null(i) || !equal(a.value(i), b.value(i)));
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
        (ColumnarValue::Scalar(ScalarValue::Float64(Some(left))), ColumnarValue::Array(right)) => {
            let b = right.as_primitive::<Float64Type>();
            let mask = NullBuffer::new(BooleanBuffer::collect_bool(b.len(), |i| {
                b.is_null(i) || !equal(left, b.value(i))
            }));
            let nulls = (mask.null_count() != 0).then_some(mask);
            let values = vec![left; b.len()].into();
            Ok(ColumnarValue::Array(Arc::new(Float64Array::new(
                values, nulls,
            ))))
        }
        (ColumnarValue::Scalar(ScalarValue::Float64(None)), ColumnarValue::Array(right)) => Ok(
            ColumnarValue::Array(Arc::new(Float64Array::new_null(right.len()))),
        ),
        _ => Err(DataFusionError::Internal(
            "expected DOUBLE reference operands".into(),
        )),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DoubleNullIf {
    args: [Arc<dyn PhysicalExpr>; 2],
    field: FieldRef,
}

impl Display for DoubleNullIf {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "double_nullif_reference({}, {})",
            self.args[0], self.args[1]
        )
    }
}

impl PhysicalExpr for DoubleNullIf {
    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }

    fn return_field(&self, _schema: &Schema) -> Result<FieldRef> {
        Ok(self.field.clone())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let first = self.args[0].evaluate(batch)?;
        if let ColumnarValue::Array(array) = &first
            && array.null_count() == batch.num_rows()
        {
            return Ok(first);
        }
        if matches!(first, ColumnarValue::Scalar(ScalarValue::Float64(None))) {
            return Ok(first);
        }
        nullif(first, self.args[1].evaluate(batch)?)
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.args.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let args = children.try_into().map_err(|_| {
            DataFusionError::Internal("expected two DOUBLE reference operands".into())
        })?;
        Ok(Arc::new(Self {
            args,
            field: self.field.clone(),
        }))
    }
}

pub(super) fn replace(plan: Arc<dyn ExecutionPlan>) -> BenchResult<Arc<dyn ExecutionPlan>> {
    let projection = nullif_projection(plan.as_ref())?;
    if plan
        .downcast_ref::<ProjectionExec>()
        .is_none_or(|root| !std::ptr::eq(root, projection))
    {
        let children = plan.children();
        let [child] = children.as_slice() else {
            return Err("expected one input above the NULLIF projection".into());
        };
        let updated = replace((*child).clone())?;
        return Ok(plan.with_new_children(vec![updated])?);
    }
    let expr = &projection.expr()[0];
    let original = expr
        .expr
        .downcast_ref::<ScalarFunctionExpr>()
        .ok_or("expected NULLIF")?;
    let args: [_; 2] = original
        .args()
        .to_vec()
        .try_into()
        .map_err(|_| "expected two operands")?;
    let input = projection.input();
    let schema = input.schema();
    assert_eq!(args[0].data_type(&schema)?, DataType::Float64);
    assert_eq!(args[1].data_type(&schema)?, DataType::Float64);
    let expr = Arc::new(DoubleNullIf {
        args,
        field: original.return_field(&schema)?,
    }) as Arc<dyn PhysicalExpr>;
    let result =
        ProjectionExec::try_new([(expr, projection.expr()[0].alias.clone())], input.clone())?;
    assert_eq!(result.schema(), plan.schema());
    Ok(Arc::new(result))
}

pub(super) async fn prove() -> BenchResult {
    let corpus: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/vendor/sail/crates/sail-plan/tests/fixtures/nullif-selection-620-inputs.json"
    )))?;
    let arrays = ["double_left", "double_right"].map(|key| {
        let values = corpus[key].as_array().expect("committed DOUBLE array");
        let array: Float64Array = values
            .iter()
            .map(|value| {
                value.as_str().map(|bits| {
                    f64::from_bits(
                        u64::from_str_radix(bits.trim_start_matches("0x"), 16)
                            .expect("committed DOUBLE bits"),
                    )
                })
            })
            .collect();
        Arc::new(array) as ArrayRef
    });
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Float64, true),
        Field::new("b", DataType::Float64, true),
    ]));
    let whole = RecordBatch::try_new(schema, arrays.to_vec())?;
    let mut checks = 0;
    let mut slice_inputs = vec![whole.clone()];
    for slice in corpus["slices"].as_array().ok_or("missing slices")? {
        let offset = slice[0].as_u64().ok_or("invalid offset")? as usize;
        let length = slice[1].as_u64().ok_or("invalid length")? as usize;
        slice_inputs.push(whole.slice(offset, length));
    }
    for input in slice_inputs {
        let session = session(&[input], 1024)?;
        for (native, spark) in [
            ("a, b", "a, b"),
            ("a + 1.0::DOUBLE, b", "a + CAST(1 AS DOUBLE), b"),
            ("a, b + 1.0::DOUBLE", "a, b + CAST(1 AS DOUBLE)"),
            ("a, 1.0::DOUBLE", "a, CAST(1 AS DOUBLE)"),
            ("1.0::DOUBLE, b", "CAST(1 AS DOUBLE), b"),
            ("a, 0.0::DOUBLE", "a, CAST(0 AS DOUBLE)"),
            ("a, -0.0::DOUBLE", "a, CAST('-0.0' AS DOUBLE)"),
        ] {
            let native_sql = format!("SELECT NULLIF({native}) AS r FROM inputs");
            let spark_sql = format!("SELECT NULLIF({spark}) AS r FROM inputs");
            let (native_plan, _) = plan(&session, "native", &native_sql).await?;
            let reference = replace(native_plan)?;
            let reference = collect(reference, session.task_ctx()).await?;
            for mode in ["spark-off", "spark-on"] {
                let (product, _) = plan(&session, mode, &spark_sql).await?;
                let product = collect(product, session.task_ctx()).await?;
                assert_eq!(
                    reference.iter().map(|b| b.schema()).collect::<Vec<_>>(),
                    product.iter().map(|b| b.schema()).collect::<Vec<_>>()
                );
                assert_eq!(values(&reference)?, values(&product)?, "{mode} {spark}");
                checks += 1;
            }
        }
    }
    println!(
        "{}",
        json!({"kind": "reference_edges", "comparisons": checks})
    );
    Ok(())
}

use super::*;
use datafusion::arrow::array::{Int32Array, StringArray};
use datafusion::arrow::compute::kernels::numeric::mul;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::internal_err;
use datafusion::logical_expr::create_udf;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};

#[test]
fn masked_literals_have_nulls_at_skipped_positions() -> Result<()> {
    let batch =
        RecordBatch::try_from_iter([("s", Arc::new(Int32Array::from(vec![0, 1])) as ArrayRef)])?;
    let selected_row_mask = BooleanArray::from(vec![false, true]);
    for scalar in [
        ScalarValue::from("suffix"),
        ScalarValue::from(true),
        ScalarValue::from(false),
        ScalarValue::Boolean(None),
    ] {
        let input = Literal::new(scalar.clone());
        let mut rows_to_evaluate = RowsToEvaluate {
            selected_row_mask: Some(selected_row_mask.clone()),
            selected_batch: None,
        };
        let output = rows_to_evaluate.evaluate(&input, &batch, &mut |_, _| {
            internal_err!("a literal should not filter the batch")
        })?;
        assert!(output.is_null(0), "{scalar:?}");
        assert_eq!(ScalarValue::try_from_array(&output, 1)?, scalar);
    }
    Ok(())
}

#[test]
fn masked_inputs_reuse_only_the_current_selection() -> Result<()> {
    let batch = RecordBatch::try_from_iter([
        (
            "n",
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
        ),
        (
            "s",
            Arc::new(StringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
        ),
    ])?;
    let mut rows_to_evaluate = RowsToEvaluate::default();
    rows_to_evaluate.exclude_null_rows(
        &(Arc::new(Int32Array::from(vec![None, Some(1), None, Some(2)])) as ArrayRef),
    );
    let column = Column::new("n", 0);
    let masked = rows_to_evaluate.evaluate(&column, &batch, &mut |_, _| {
        internal_err!("unexpected callback")
    })?;
    assert_eq!(
        masked.as_ref(),
        &Int32Array::from(vec![None, Some(2), None, Some(4)]) as &dyn Array
    );
    assert!(rows_to_evaluate.selected_batch.is_none());
    let computed = CastExpr::new(Arc::new(column), DataType::Int64, None);
    let mut calls = 0;
    let mut previous = None;
    let mut evaluate = |expr: &dyn PhysicalExpr, input: &RecordBatch| {
        calls += 1;
        if let Some(previous) = &previous {
            assert!(Arc::ptr_eq(previous, input.column(1)));
        }
        previous = Some(input.column(1).clone());
        Ok((expr.evaluate(input)?, input.num_rows()))
    };
    for _ in 0..2 {
        let values = rows_to_evaluate.evaluate(&computed, &batch, &mut evaluate)?;
        rows_to_evaluate.exclude_null_rows(&values);
    }
    assert_eq!(calls, 2);
    // Row 1 in the selected batch is input row 3. If it fails, rows 0 and 2
    // still appear as NULL in the result before the error.
    let values = rows_to_evaluate.evaluate(&computed, &batch, &mut |_, _| {
        Ok((ColumnarValue::Scalar(ScalarValue::Int64(Some(2))), 1))
    })?;
    assert_eq!(
        values.as_ref(),
        &datafusion::arrow::array::Int64Array::from(vec![None, Some(2), None]) as &dyn Array
    );
    rows_to_evaluate.exclude_null_rows(&values);
    assert!(rows_to_evaluate.selected_batch.is_none());
    Ok(())
}

#[test]
fn oversized_live_literal_returns_an_error() -> Result<()> {
    let literal = ScalarValue::Utf8(Some("x".repeat(262_144)));
    let result = expand(ColumnarValue::Scalar(literal), 8192);
    assert!(result.is_err_and(|err| err.to_string().contains("32-bit offset")));
    Ok(())
}

#[test]
fn a_different_kernel_receives_only_the_required_casts() -> Result<()> {
    let batch = RecordBatch::try_from_iter([
        (
            "factor",
            Arc::new(Int32Array::from(vec![None, Some(3)])) as ArrayRef,
        ),
        (
            "value",
            Arc::new(StringArray::from(vec!["bad", "7"])) as ArrayRef,
        ),
    ])?;
    let product = create_udf(
        "product",
        vec![DataType::Int32, DataType::Int32],
        DataType::Int32,
        Volatility::Immutable,
        Arc::new(|args| {
            let values = ColumnarValue::values_to_arrays(args)?;
            Ok(ColumnarValue::Array(mul(&values[0], &values[1])?))
        }),
    );
    let inputs: Vec<Arc<dyn PhysicalExpr>> = vec![
        Arc::new(Column::new("factor", 0)),
        Arc::new(CastExpr::new(
            Arc::new(Column::new("value", 1)),
            DataType::Int32,
            None,
        )),
    ];
    let call = ScalarFunctionExpr::try_new(
        Arc::new(product),
        inputs,
        batch.schema_ref(),
        Default::default(),
    )?;
    // Ordinary eager evaluation tries to parse "bad" on the first row.
    assert!(call.evaluate(&batch).is_err());
    let bound = ShortCircuitOnNullExpr::from_call(&call, batch.schema_ref())?;
    let result = bound.evaluate(&batch)?.into_array(batch.num_rows())?;
    let expected = Int32Array::from(vec![None, Some(21)]);
    assert_eq!(result.as_ref(), &expected as &dyn Array);
    Ok(())
}

#[test]
fn final_argument_can_discard_some_or_all_rows() -> Result<()> {
    for (last, expected) in [
        (vec![None, None], vec![None, None]),
        (vec![None, Some(7)], vec![None, Some(21)]),
    ] {
        let batch = RecordBatch::try_from_iter([
            ("a", Arc::new(Int32Array::from(vec![2, 3])) as ArrayRef),
            ("b", Arc::new(Int32Array::from(last)) as ArrayRef),
        ])?;
        let product = create_udf(
            "product",
            vec![DataType::Int32; 2],
            DataType::Int32,
            Volatility::Immutable,
            Arc::new(|args| {
                // Only the second case should reach the function, with row 1 alone.
                let values = ColumnarValue::values_to_arrays(args)?;
                assert_eq!(values[0].as_ref(), &Int32Array::from(vec![3]) as &dyn Array);
                assert_eq!(values[1].as_ref(), &Int32Array::from(vec![7]) as &dyn Array);
                Ok(ColumnarValue::Array(mul(&values[0], &values[1])?))
            }),
        );
        let call = ScalarFunctionExpr::try_new(
            Arc::new(product),
            vec![Arc::new(Column::new("a", 0)), Arc::new(Column::new("b", 1))],
            batch.schema_ref(),
            Default::default(),
        )?;
        let bound = ShortCircuitOnNullExpr::from_call(&call, batch.schema_ref())?;
        let result = bound.evaluate(&batch)?.into_array_of_size(2)?;
        assert_eq!(result.as_ref(), &Int32Array::from(expected) as &dyn Array);
    }
    Ok(())
}

#[test]
fn oversized_scalar_results_return_an_error() -> Result<()> {
    let batch =
        RecordBatch::try_from_iter([("n", Arc::new(Int32Array::from(vec![1; 8192])) as ArrayRef)])?;
    for result in [
        ScalarValue::Utf8(Some("x".repeat(262_144))),
        ScalarValue::Binary(Some(vec![0; 262_144])),
    ] {
        let udf = create_udf(
            "repeat",
            vec![DataType::Int32],
            result.data_type(),
            Volatility::Immutable,
            Arc::new(move |_| Ok(ColumnarValue::Scalar(result.clone()))),
        );
        let call = ScalarFunctionExpr::try_new(
            Arc::new(udf),
            vec![Arc::new(Column::new("n", 0))],
            batch.schema_ref(),
            Default::default(),
        )?;
        let bound = ShortCircuitOnNullExpr::from_call(&call, batch.schema_ref())?;
        assert!(
            bound
                .evaluate(&batch)
                .is_err_and(|e| e.to_string().contains("32-bit offset"))
        );
    }
    Ok(())
}

#[test]
fn later_failures_shorten_the_prefix_without_replaying_skipped_rows() -> Result<()> {
    let batch = RecordBatch::try_from_iter([
        (
            "row",
            Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4])) as ArrayRef,
        ),
        (
            "a",
            Arc::new(Int32Array::from(vec![
                Some(3),
                None,
                Some(7),
                Some(11),
                Some(13),
            ])) as ArrayRef,
        ),
    ])?;
    let product = create_udf(
        "product",
        vec![DataType::Int32; 3],
        DataType::Int32,
        Volatility::Immutable,
        Arc::new(|args| {
            let values = ColumnarValue::values_to_arrays(args)?;
            Ok(ColumnarValue::Array(mul(
                &mul(&values[0], &values[1])?,
                &values[2],
            )?))
        }),
    );
    let computed = Arc::new(CastExpr::new(
        Arc::new(Column::new("row", 0)),
        DataType::Int32,
        None,
    ));
    let call = ScalarFunctionExpr::try_new(
        Arc::new(product),
        vec![Arc::new(Column::new("a", 1)), computed.clone(), computed],
        batch.schema_ref(),
        Default::default(),
    )?;
    let bound = ShortCircuitOnNullExpr::from_call(&call, batch.schema_ref())?;
    let mut calls = 0;
    let result = bound.evaluate_left_to_right_up_to_first_error(&batch, |expr, input| {
        calls += 1;
        // Row 1 is NULL. The second argument fails at row 4, then the third
        // fails at row 2. Each count refers to the filtered batch it saw.
        let (expected, successful) = match calls {
            1 => return Ok((expr.evaluate(input)?, input.num_rows())),
            2 => (vec![0, 2, 3, 4], 3),
            3 => (vec![0, 2, 3], 1),
            _ => return internal_err!("unexpected replay"),
        };
        assert_eq!(
            input.column(0).as_ref(),
            &Int32Array::from(expected) as &dyn Array
        );
        Ok((
            ColumnarValue::Scalar(ScalarValue::Int32(Some(2))),
            successful,
        ))
    })?;
    assert_eq!(calls, 3);
    assert_eq!(
        result.as_ref(),
        &Int32Array::from(vec![Some(12), None]) as &dyn Array
    );

    // With no NULLs the kernel reads arrays directly. They must still be
    // trimmed to the successful prefix, even without a final filter.
    let unmasked = batch.slice(2, 3);
    let mut seen = Vec::new();
    let result = bound.evaluate_left_to_right_up_to_first_error(&unmasked, |expr, input| {
        seen.push(input.num_rows());
        if expr.is::<Column>() {
            return Ok((expr.evaluate(input)?, input.num_rows()));
        }
        Ok((ColumnarValue::Scalar(ScalarValue::Int32(Some(2))), 1))
    })?;
    assert_eq!(seen, [3, 3, 1]);
    assert_eq!(result.as_ref(), &Int32Array::from(vec![28]) as &dyn Array);
    Ok(())
}

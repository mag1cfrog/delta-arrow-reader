// Modified from Sail v0.7.1 for Spark interval extraction. See the Spark SQL crate's UPSTREAM.md.
use std::str::FromStr;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, AsArray, Decimal128Array, DurationMicrosecondArray, Int32Array,
};
use datafusion::arrow::compute::kernels::cast_utils::IntervalUnit;
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, DurationMicrosecondType, Field, FieldRef, Int8Type,
    IntervalMonthDayNanoType, IntervalUnit as ArrowIntervalUnit, IntervalYearMonthType, TimeUnit,
};
use datafusion::arrow::temporal_conversions::MICROSECONDS;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::{
    ColumnarValue, Documentation, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_functions::datetime::date_part::DatePartFunc;
use datafusion_functions::utils::make_scalar_function;
use sail_common::spec::IntervalFieldType;

// Spark interprets clock fields as components of the interval, including for
// a qualifier such as MINUTE that stores a total number of minutes.
#[derive(Clone, Copy)]
enum IntervalComponent {
    Month,
    Day,
    Hour,
    Minute,
    Second,
}

impl IntervalComponent {
    fn resolve(part: &str, data_type: &DataType) -> Option<Self> {
        if matches!(data_type, DataType::Interval(ArrowIntervalUnit::YearMonth)) {
            return matches!(IntervalUnit::from_str(part), Ok(IntervalUnit::Month))
                .then_some(Self::Month);
        }
        let calendar = matches!(
            data_type,
            DataType::Interval(ArrowIntervalUnit::MonthDayNano)
        );
        if !calendar && *data_type != DataType::Duration(TimeUnit::Microsecond) {
            return None;
        }
        match IntervalUnit::from_str(part).ok()? {
            IntervalUnit::Month if calendar => Some(Self::Month),
            IntervalUnit::Day if calendar => Some(Self::Day),
            IntervalUnit::Hour => Some(Self::Hour),
            IntervalUnit::Minute => Some(Self::Minute),
            IntervalUnit::Second if calendar => Some(Self::Second),
            _ => None,
        }
    }

    fn result_type(self) -> DataType {
        match self {
            Self::Month | Self::Hour | Self::Minute => DataType::Int8,
            Self::Day => DataType::Int32,
            Self::Second => DataType::Decimal128(8, 6),
        }
    }

    fn extract(self, array: &ArrayRef) -> Result<ArrayRef> {
        const MINUTE: i64 = 60_000_000;
        const HOUR: i64 = 60 * MINUTE;
        const DAY: i64 = 24 * HOUR;
        if matches!(self, Self::Month) {
            let months = match array.data_type() {
                DataType::Interval(ArrowIntervalUnit::YearMonth) => array
                    .as_primitive::<IntervalYearMonthType>()
                    .unary::<_, Int8Type>(|months| (months % 12) as i8),
                _ => array
                    .as_primitive::<IntervalMonthDayNanoType>()
                    .unary::<_, Int8Type>(|i| (i.months % 12) as i8),
            };
            return Ok(Arc::new(months));
        }
        if matches!(self, Self::Hour | Self::Minute) {
            let component = |micros: i64| match self {
                Self::Hour => (micros % DAY / HOUR) as i8,
                _ => (micros % HOUR / MINUTE) as i8,
            };
            let result = if array.data_type() == &DataType::Duration(TimeUnit::Microsecond) {
                array
                    .as_primitive::<DurationMicrosecondType>()
                    .unary::<_, Int8Type>(component)
            } else {
                array
                    .as_primitive::<IntervalMonthDayNanoType>()
                    .unary::<_, Int8Type>(|i| component(i.nanoseconds / 1000))
            };
            return Ok(Arc::new(result));
        }
        let intervals = array.as_primitive::<IntervalMonthDayNanoType>();
        if matches!(self, Self::Day) {
            let days: Result<Int32Array> = intervals
                .iter()
                .map(|v| {
                    v.map(|i| {
                        i.days
                            .checked_add((i.nanoseconds / 1000 / DAY) as i32)
                            .ok_or_else(|| {
                                datafusion_common::exec_datafusion_err!(
                                    "[ARITHMETIC_OVERFLOW] interval day overflow"
                                )
                            })
                    })
                    .transpose()
                })
                .collect();
            Ok(Arc::new(days?))
        } else {
            Ok(Arc::new(
                intervals
                    .unary::<_, Decimal128Type>(|i| i128::from(i.nanoseconds / 1000 % MINUTE))
                    .with_precision_and_scale(8, 6)?,
            ))
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkDatePart {
    inner: DatePartFunc,
    qualifier: Option<(IntervalFieldType, IntervalFieldType)>,
}

impl Default for SparkDatePart {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkDatePart {
    pub fn new() -> Self {
        Self {
            inner: DatePartFunc::new(),
            qualifier: None,
        }
    }

    pub fn with_interval_qualifier(
        mut self,
        qualifier: Option<(IntervalFieldType, IntervalFieldType)>,
    ) -> Self {
        self.qualifier = qualifier;
        self
    }

    fn component(&self, part: &str, data_type: &DataType) -> Option<IntervalComponent> {
        let component = IntervalComponent::resolve(part, data_type)?;
        if let Some((start, end)) = self.qualifier {
            let field = match component {
                IntervalComponent::Month => IntervalFieldType::Month,
                IntervalComponent::Day => IntervalFieldType::Day,
                IntervalComponent::Hour => IntervalFieldType::Hour,
                IntervalComponent::Minute => IntervalFieldType::Minute,
                IntervalComponent::Second => IntervalFieldType::Second,
            };
            if !(start..=end).contains(&field) {
                return None;
            }
        }
        Some(component)
    }

    fn invoke_seconds(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows,
            return_field,
            config_options,
        } = args;

        args.get(1).map_or_else(
            || {
                exec_err!(
                    "Spark `date_part` function requires 2 arguments, got {}",
                    arg_fields.len()
                )
            },
            |second_arg| {
                match second_arg.data_type() {
                    DataType::Duration(TimeUnit::Microsecond) => {
                        truncate_duration_microseconds(second_arg.clone())
                    }
                    _ => self.inner.invoke_with_args(ScalarFunctionArgs {
                        args: vec![
                            ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                                "microseconds".to_string(),
                            ))),
                            second_arg.clone(),
                        ],
                        arg_fields: arg_fields.clone(),
                        number_rows,
                        return_field: Arc::new(Field::new(
                            return_field.name(),
                            DataType::Int32,
                            true,
                        )),
                        config_options,
                    }),
                }
                .and_then(|value| value.cast_to(&DataType::Decimal128(8, 0), None))
                .and_then(|value| {
                    let (is_scalar, array) = match value {
                        ColumnarValue::Array(arr) => (false, arr),
                        ColumnarValue::Scalar(scalar) => (true, scalar.to_array()?),
                    };

                    array
                        .as_any()
                        .downcast_ref::<Decimal128Array>()
                        .and_then(|arr| arr.clone().with_precision_and_scale(8, 6).ok())
                        .map_or_else(
                            || {
                                exec_err!(
                                    "Spark `date_part`: Error when cast microseconds to decimal"
                                )
                            },
                            |divided| {
                                if is_scalar {
                                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                                        &divided, 0,
                                    )?))
                                } else {
                                    Ok(ColumnarValue::Array(Arc::new(divided)))
                                }
                            },
                        )
                })
            },
        )
    }
}

impl ScalarUDFImpl for SparkDatePart {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [field, _] = take_function_args(self.name(), args.scalar_arguments)?;

        if let Some(component) = field
            .and_then(|v| v.try_as_str())
            .flatten()
            .and_then(|part| self.component(part, args.arg_fields[1].data_type()))
        {
            return Ok(Arc::new(Field::new(
                self.name(),
                component.result_type(),
                true,
            )));
        }

        field
            .and_then(|sv| sv.try_as_str())
            .flatten()
            .filter(|part| !part.is_empty())
            .filter(|part| {
                IntervalUnit::from_str(part).is_ok_and(|unit| matches!(unit, IntervalUnit::Second))
            })
            .map(|_| {
                Ok(Arc::new(Field::new(
                    self.name(),
                    DataType::Decimal128(8, 6),
                    true,
                )))
            })
            .unwrap_or_else(|| {
                let source = &args.arg_fields[1];
                // DataFusion includes values outside the calendar range in
                // its nullability estimate. Spark's date parts follow the
                // input field for supported dates and timestamps.
                let required = !source.is_nullable()
                    && matches!(
                        source.data_type(),
                        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
                    );
                let result = self.inner.return_field_from_args(args)?;
                Ok(if required && result.data_type() == &DataType::Int32 {
                    Arc::new(result.as_ref().clone().with_nullable(false))
                } else {
                    result
                })
            })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let [ColumnarValue::Scalar(field), source] = args.args.as_slice()
            && let Some(component) = field
                .try_as_str()
                .flatten()
                .and_then(|part| self.component(part, &source.data_type()))
        {
            return make_scalar_function(|arrays| component.extract(&arrays[0]), vec![])(
                std::slice::from_ref(source),
            );
        }
        match args.return_field.data_type() {
            DataType::Decimal128(8, 6) => self.invoke_seconds(args),
            _ => self.inner.invoke_with_args(args),
        }
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

fn truncate_duration_microseconds(value: ColumnarValue) -> Result<ColumnarValue> {
    let (is_scalar, array) = match value {
        ColumnarValue::Array(arr) => (false, arr),
        ColumnarValue::Scalar(scalar) => (true, scalar.to_array()?),
    };

    array
        .as_any()
        .downcast_ref::<DurationMicrosecondArray>()
        .map(|arr| {
            Arc::new(
                arr.iter()
                    .map(|v| v.map(|d| d % (60 * MICROSECONDS)))
                    .collect::<DurationMicrosecondArray>(),
            ) as ArrayRef
        })
        .map_or_else(
            || exec_err!("Spark `date_part`: Error truncating interval to seconds"),
            |result_array| {
                if is_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        &result_array,
                        0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(result_array))
                }
            },
        )
}

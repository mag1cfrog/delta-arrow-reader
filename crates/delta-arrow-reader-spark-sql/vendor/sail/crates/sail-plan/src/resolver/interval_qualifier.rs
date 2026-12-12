// Local Spark interval qualifiers. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md.
//! The qualifier Spark gives a year-month or day-time interval value, such as `DAY` or `HOUR TO
//! SECOND` (#1152). DAR types every year-month interval as Arrow's month interval and every
//! day-time interval as a microsecond Duration, so the resolver keeps the qualifier beside each
//! resolved expression and each field: from the SQL of a literal or a CAST, from the function
//! that computed the value, and from the columns of subqueries, VALUES and set operations.
//! Spark casts an interval to a number as a count of the qualifier's end field, and adds a DAY
//! interval to a DATE as days (#952). Spark reads an Arrow interval column as `DAY TO SECOND` or
//! `YEAR TO MONTH`, and so does the resolver. Where a qualifier is unknown, as for an ARRAY
//! element or a struct field, a cast reads it as that type, and a DATE keeps DATE arithmetic
//! beside it. Widened beside one, a known qualifier still bounds the result's end field from
//! below.

use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use datafusion_common::DFSchemaRef;
use datafusion_expr::{BinaryExpr, ExprSchemable, Operator, expr};
use sail_common::spec::IntervalFieldType;
use sail_function::scalar::datetime::spark_subtract_dates::SparkSubtractDates;
use sail_function::scalar::datetime::spark_subtract_timestamps::SparkSubtractTimestamps;

use crate::function::common::without_inherited_column_metadata;

/// A year-month or day-time interval qualifier, from its start field to its end field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IntervalQualifier {
    start: IntervalFieldType,
    end: IntervalFieldType,
    /// Whether the fields are Spark's. An inexact qualifier comes from widening beside an
    /// interval whose qualifier is unknown: Spark's end field is then `end` or a later one,
    /// and its start field is unknown.
    exact: bool,
    // Some functions preserve the declared SQL type, including a list's
    // element qualifier. Keep that separate from arithmetic inference.
    retain_sql_type: bool,
}

/// What a value contributes to the qualifier of an expression over it: nothing when it is not
/// a year-month or day-time interval, as a condition or an untyped NULL, and its family and
/// qualifier, if known, when it is one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IntervalOperand {
    NotInterval,
    Interval {
        year_month: bool,
        qualifier: Option<IntervalQualifier>,
    },
}

impl IntervalQualifier {
    pub(crate) const DAY: Self = Self {
        start: IntervalFieldType::Day,
        end: IntervalFieldType::Day,
        exact: true,
        retain_sql_type: false,
    };
    pub(crate) const DAY_TO_SECOND: Self = Self {
        start: IntervalFieldType::Day,
        end: IntervalFieldType::Second,
        exact: true,
        retain_sql_type: false,
    };
    pub(crate) const YEAR_TO_MONTH: Self = Self {
        start: IntervalFieldType::Year,
        end: IntervalFieldType::Month,
        exact: true,
        retain_sql_type: false,
    };

    /// The qualifier from `start` to `end`, or of the one field given, as the SQL writes it.
    pub(crate) fn new(
        start: Option<IntervalFieldType>,
        end: Option<IntervalFieldType>,
    ) -> Option<Self> {
        let start = start.or(end)?;
        let end = end.unwrap_or(start);
        (start <= end && is_year_month_field(start) == is_year_month_field(end)).then_some(Self {
            start,
            end,
            exact: true,
            retain_sql_type: false,
        })
    }

    pub(crate) fn retains_sql_type(self) -> bool {
        self.retain_sql_type
    }

    pub(crate) fn retained_type(self, ty: &DataType) -> Option<String> {
        if !self.retain_sql_type || !self.exact {
            return None;
        }
        let (value, array) = match ty {
            DataType::List(field) => (field.data_type(), true),
            other => (other, false),
        };
        if Self::default_for_type(value)?.is_year_month() != self.is_year_month() {
            return None;
        }
        let field = |unit| match unit {
            IntervalFieldType::Year => "year",
            IntervalFieldType::Month => "month",
            IntervalFieldType::Day => "day",
            IntervalFieldType::Hour => "hour",
            IntervalFieldType::Minute => "minute",
            IntervalFieldType::Second => "second",
        };
        let mut name = format!("interval {}", field(self.start));
        if self.start != self.end {
            name.push_str(" to ");
            name.push_str(field(self.end));
        }
        Some(if array {
            format!("array<{name}>")
        } else {
            name
        })
    }

    /// The start field; for an inexact qualifier, Spark's start field is unknown.
    pub(crate) fn start(self) -> IntervalFieldType {
        self.start
    }

    /// The end field, or for an inexact qualifier the earliest end field Spark's can have.
    pub(crate) fn end(self) -> IntervalFieldType {
        self.end
    }

    pub(crate) fn is_exact(self) -> bool {
        self.exact
    }

    pub(crate) fn is_year_month(self) -> bool {
        is_year_month_field(self.start)
    }

    /// The qualifier Spark gives an interval of `data_type` it cannot say more about, as an
    /// Arrow column, a scaled interval or an average.
    pub(crate) fn default_for_type(data_type: &DataType) -> Option<Self> {
        match data_type {
            DataType::Interval(IntervalUnit::YearMonth) => Some(Self::YEAR_TO_MONTH),
            DataType::Duration(TimeUnit::Microsecond) => Some(Self::DAY_TO_SECOND),
            _ => None,
        }
    }

    fn family_default(year_month: bool) -> Self {
        if year_month {
            Self::YEAR_TO_MONTH
        } else {
            Self::DAY_TO_SECOND
        }
    }

    /// The qualifier of intervals combined into one, as a sum, a difference, the branches of a
    /// conditional or the rows of a set operation: Spark widens it from the earliest start to
    /// the latest end. Values that are not intervals do not take part. Beside an interval whose
    /// qualifier is unknown, the result is inexact: its end is the latest known end, which
    /// Spark's can only follow.
    pub(crate) fn widen(operands: impl IntoIterator<Item = IntervalOperand>) -> Option<Self> {
        let mut widened: Option<Self> = None;
        let mut exact = true;
        for operand in operands {
            let IntervalOperand::Interval { qualifier, .. } = operand else {
                continue;
            };
            let Some(qualifier) = qualifier else {
                exact = false;
                continue;
            };
            widened = Some(match widened {
                None => qualifier,
                Some(current) if current.is_year_month() == qualifier.is_year_month() => Self {
                    start: current.start.min(qualifier.start),
                    end: current.end.max(qualifier.end),
                    exact: current.exact && qualifier.exact,
                    retain_sql_type: false,
                },
                Some(_) => return None,
            });
        }
        widened.map(|widened| Self {
            exact: widened.exact && exact,
            ..widened
        })
    }
}

fn is_year_month_field(field: IntervalFieldType) -> bool {
    matches!(field, IntervalFieldType::Year | IntervalFieldType::Month)
}

impl IntervalOperand {
    /// The contribution of a resolved `expr` of `qualifier`, by its type.
    pub(crate) fn of(
        expr: &expr::Expr,
        qualifier: Option<IntervalQualifier>,
        schema: &DFSchemaRef,
    ) -> Self {
        match expr
            .get_type(schema)
            .ok()
            .as_ref()
            .and_then(IntervalQualifier::default_for_type)
        {
            Some(default) => Self::Interval {
                year_month: default.is_year_month(),
                qualifier,
            },
            None => Self::NotInterval,
        }
    }

    fn qualifier(self) -> Option<IntervalQualifier> {
        match self {
            Self::Interval { qualifier, .. } => qualifier,
            Self::NotInterval => None,
        }
    }

    fn family_default(self) -> Option<IntervalQualifier> {
        match self {
            Self::Interval { year_month, .. } => {
                Some(IntervalQualifier::family_default(year_month))
            }
            Self::NotInterval => None,
        }
    }
}

/// The qualifier of the interval that `function` computes from `operands`, where Spark fixes it
/// by the operands' qualifiers: a negation, ABS, NULLIF, an aggregate or window function that
/// returns its argument's values keeps it, and a sum, a difference and a conditional widen
/// them. Spark types an interval scaled by a number and an average as `DAY TO SECOND` or `YEAR
/// TO MONTH`, as MAKE_DT_INTERVAL and MAKE_YM_INTERVAL. `None` for any other function, and when
/// the result is not an interval.
pub(crate) fn function_qualifier(
    function: &str,
    operands: &[IntervalOperand],
) -> Option<IntervalQualifier> {
    // Spark scales an interval or averages intervals into the family's widest qualifier.
    let family_default = || operands.iter().find_map(|operand| operand.family_default());
    match (function, operands) {
        ("approx_percentile" | "percentile_approx", [value, ..]) => {
            value.qualifier().map(|q| IntervalQualifier {
                retain_sql_type: true,
                ..q
            })
        }
        ("-" | "+" | "negative" | "positive" | "abs", [operand]) => operand.qualifier(),
        ("-" | "+" | "try_add" | "try_subtract", [_, _])
        | ("coalesce" | "nvl" | "ifnull" | "greatest" | "least", _) => {
            IntervalQualifier::widen(operands.iter().copied())
        }
        ("if" | "nvl2", [_, then, otherwise]) => IntervalQualifier::widen([*then, *otherwise]),
        // CASE: each condition precedes its result, and an ELSE result comes last.
        ("when", _) => IntervalQualifier::widen(
            operands
                .iter()
                .enumerate()
                .filter(|(index, _)| index % 2 == 1 || *index + 1 == operands.len())
                .map(|(_, result)| *result),
        ),
        (
            "nullif" | "sum" | "try_sum" | "min" | "max" | "first" | "first_value" | "last"
            | "last_value" | "any_value" | "lag" | "lead" | "nth_value" | "max_by" | "min_by",
            [value, ..],
        ) => value.qualifier(),
        ("*" | "/" | "try_multiply" | "try_divide", [_, _]) | ("avg" | "mean" | "try_avg", _) => {
            family_default()
        }
        ("make_dt_interval", _) => Some(IntervalQualifier::DAY_TO_SECOND),
        ("make_ym_interval", _) => Some(IntervalQualifier::YEAR_TO_MONTH),
        _ => None,
    }
}

/// The qualifier of a resolved day-time interval `expr` that a subtraction computed, whatever
/// the function's name: Spark subtracts two DATE values as a DAY interval, and two TIMESTAMP or
/// TIMESTAMP_NTZ values as `DAY TO SECOND`.
pub(crate) fn resolved_qualifier(
    expr: &expr::Expr,
    schema: &DFSchemaRef,
) -> Option<IntervalQualifier> {
    let expr = match without_inherited_column_metadata(expr) {
        expr::Expr::Alias(alias) => alias.expr.as_ref(),
        expr => expr,
    };
    let expr = without_inherited_column_metadata(expr);
    // DATE, TIMESTAMP and interval subtractions are Spark functions here, so a native
    // subtraction with a TIMESTAMP_NTZ operand, beside another or an untyped NULL, gives a
    // `DAY TO SECOND` interval.
    if let expr::Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Minus,
        right,
    }) = expr
    {
        let timestamp = |operand: &expr::Expr| {
            operand
                .get_type(schema)
                .is_ok_and(|data_type| matches!(data_type, DataType::Timestamp(_, _)))
        };
        return (timestamp(left) || timestamp(right)).then_some(IntervalQualifier::DAY_TO_SECOND);
    }
    let expr::Expr::ScalarFunction(function) = expr else {
        return None;
    };
    let inner = function.func.inner();
    if inner.is::<SparkSubtractDates>() {
        Some(IntervalQualifier::DAY)
    } else if inner.is::<SparkSubtractTimestamps>() {
        Some(IntervalQualifier::DAY_TO_SECOND)
    } else {
        None
    }
}

/// Interval qualifiers below a STRUCT, ARRAY or MAP. Paths use struct field
/// ordinals and zero for an array element or map value. The resolver holds
/// these separately so internal annotations never appear in Arrow metadata.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct IntervalFields(std::collections::BTreeMap<Vec<usize>, IntervalQualifier>);

impl IntervalFields {
    pub(crate) fn from_argument(named: &super::expression::NamedExpr) -> Self {
        let mut fields = named.interval_fields.clone();
        if let Some(q) = named.interval_qualifier {
            fields.0.insert(vec![], q);
        }
        fields
    }

    pub(crate) fn member(&self, index: usize) -> Self {
        Self(
            self.0
                .iter()
                .filter_map(|(path, q)| {
                    let (head, tail) = path.split_first()?;
                    (*head == index).then(|| (tail.to_vec(), *q))
                })
                .collect(),
        )
    }

    pub(crate) fn field(&self, ty: &DataType, name: &str) -> Self {
        if let DataType::Struct(fields) = ty
            && let Some(i) = fields
                .iter()
                .position(|f| f.name().eq_ignore_ascii_case(name))
        {
            return self.member(i);
        }
        Self::default()
    }

    pub(crate) fn extracted(&self) -> Option<IntervalQualifier> {
        self.0
            .get(&[][..])
            .copied()
            .filter(|q| q.retains_sql_type())
    }

    fn prepend(&mut self, index: usize, fields: Self) {
        for (mut path, q) in fields.0 {
            path.insert(0, index);
            self.0.insert(path, q);
        }
    }

    /// Only keep paths known on every input. Match Spark's type widening
    /// independently at each path as sibling numbers are promoted.
    fn common(mut inputs: impl Iterator<Item = Self>) -> Self {
        let Some(mut out) = inputs.next() else {
            return Self::default();
        };
        for other in inputs {
            out.0.retain(|path, q| {
                let Some(&r) = other.0.get(path) else {
                    return false;
                };
                let operand = |v: IntervalQualifier| IntervalOperand::Interval {
                    year_month: v.is_year_month(),
                    qualifier: Some(v),
                };
                if let Some(wide) = IntervalQualifier::widen([operand(*q), operand(r)]) {
                    *q = wide;
                    true
                } else {
                    false
                }
            });
        }
        out
    }

    pub(crate) fn result(name: &str, inputs: Vec<Self>) -> Self {
        let mut fields = Self::default();
        let count = inputs.len();
        if inputs.iter().all(|x| x.0.is_empty()) {
            return fields;
        }
        match name {
            "struct" | "named_struct" => {
                let pairs = name == "named_struct";
                for (i, input) in inputs.into_iter().enumerate() {
                    if !pairs || i % 2 == 1 {
                        fields.prepend(if pairs { i / 2 } else { i }, input);
                    }
                }
            }
            "array" | "map" => {
                let values = inputs
                    .into_iter()
                    .enumerate()
                    .filter_map(|(i, fields)| (name == "array" || i % 2 == 1).then_some(fields));
                fields.prepend(0, Self::common(values));
            }
            "when" | "if" => {
                let branches = inputs
                    .into_iter()
                    .enumerate()
                    .filter_map(|(i, fields)| (i % 2 == 1 || i + 1 == count).then_some(fields));
                fields = Self::common(branches);
                fields.0.remove(&[][..]);
                for q in fields.0.values_mut() {
                    q.retain_sql_type = true;
                }
            }
            _ => {}
        }
        fields
    }
}

#[cfg(test)]
mod tests {
    use sail_common::spec::IntervalFieldType::{Day, Hour, Minute, Month, Second, Year};

    use super::{IntervalOperand, IntervalQualifier, function_qualifier};

    fn qualifier(
        start: sail_common::spec::IntervalFieldType,
        end: sail_common::spec::IntervalFieldType,
    ) -> IntervalQualifier {
        IntervalQualifier::new(Some(start), Some(end)).unwrap_or(IntervalQualifier::DAY)
    }

    #[test]
    fn qualifiers_widen_from_the_earliest_start_to_the_latest_end() {
        let interval = |start, end| {
            let qualifier = qualifier(start, end);
            IntervalOperand::Interval {
                year_month: qualifier.is_year_month(),
                qualifier: Some(qualifier),
            }
        };
        assert_eq!(
            IntervalQualifier::new(Some(Hour), None),
            Some(qualifier(Hour, Hour))
        );
        assert_eq!(IntervalQualifier::new(Some(Second), Some(Day)), None);
        assert_eq!(IntervalQualifier::new(Some(Year), Some(Day)), None);
        assert_eq!(
            IntervalQualifier::widen([
                interval(Hour, Minute),
                IntervalOperand::NotInterval,
                interval(Day, Hour)
            ]),
            Some(qualifier(Day, Minute))
        );
        // Beside an unknown qualifier, the widened end is only a lower bound.
        let unknown = IntervalOperand::Interval {
            year_month: false,
            qualifier: None,
        };
        let widened = IntervalQualifier::widen([interval(Day, Hour), unknown]);
        assert_eq!(
            widened.map(|widened| (widened.end(), widened.is_exact())),
            Some((Hour, false))
        );
        let widened = IntervalQualifier::widen([
            IntervalOperand::Interval {
                year_month: false,
                qualifier: widened,
            },
            interval(Minute, Minute),
        ]);
        assert_eq!(
            widened.map(|widened| (widened.end(), widened.is_exact())),
            Some((Minute, false))
        );
        assert_eq!(IntervalQualifier::widen([unknown]), None);
        assert_eq!(
            IntervalQualifier::widen([interval(Year, Year), interval(Day, Day)]),
            None
        );
        assert_eq!(
            IntervalQualifier::widen([IntervalOperand::NotInterval]),
            None
        );
        assert_eq!(
            function_qualifier("*", &[interval(Month, Month), IntervalOperand::NotInterval]),
            Some(IntervalQualifier::YEAR_TO_MONTH)
        );
        assert_eq!(
            function_qualifier(
                "when",
                &[
                    IntervalOperand::NotInterval,
                    interval(Day, Day),
                    IntervalOperand::NotInterval,
                    interval(Hour, Hour),
                    interval(Minute, Minute),
                ]
            ),
            Some(qualifier(Day, Minute))
        );
    }
}

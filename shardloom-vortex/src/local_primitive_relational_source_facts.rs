//! Exact held-file facts for predicates, aggregates and join payload validation.

use super::plan::predicate_preserves_typed_semantics;
use shardloom_core::{ColumnRef, ComparisonOp, PredicateExpr, StatValue};
use vortex::{
    array::{
        dtype::{DType, PType},
        expr::stats::{Precision, Stat},
        scalar::{Scalar, ScalarValue},
        stats::StatsSet,
    },
    file::{FileStatistics, VortexFile},
};

pub(super) fn admit(predicate: PredicateExpr, file: &VortexFile) -> Option<PredicateExpr> {
    normalize(predicate, file.dtype(), file.row_count(), file.file_stats())
}

/// A field can discharge validation only on the same held generation,
/// under its bound name and complete logical type. This is not a grant
/// to push a predicate or evaluate any measure from a footer.
pub(in super::super) fn validated_payload(file: &VortexFile, name: &str, dtype: &DType) -> bool {
    let Ok(column) = ColumnRef::new(name) else {
        return false;
    };
    validated_column(file.dtype(), file.row_count(), file.file_stats(), &column).as_ref()
        == Some(dtype)
}

/// A scalar extremum observes every non-null input. Preserve its typed
/// diagnostic when the held file cannot prove the whole domain safe.
/// A direct scalar column count observes only the validity mask.
pub(super) fn aggregate_inputs_are_safe(file: &VortexFile, request: &super::Request) -> bool {
    let Some(aggregate) = request
        .simple_aggregate
        .as_ref()
        .filter(|_| crate::local_primitives::footer_aggregate::admitted_shape(request))
    else {
        return true;
    };
    aggregate.measures.iter().all(|measure| {
        let Some(column) = &measure.column else {
            return true;
        };
        if !measure.function.eq_ignore_ascii_case("min")
            && !measure.function.eq_ignore_ascii_case("max")
        {
            return true;
        }
        let dtype = file.dtype();
        let Some(field) = dtype
            .as_struct_fields_opt()
            .and_then(|fields| fields.field(column.as_str()))
        else {
            return false;
        };
        !matches!(field, DType::Primitive(PType::F32 | PType::F64, _))
            || finite_column(dtype, file.row_count(), file.file_stats(), column).is_some()
    })
}

fn normalize(
    predicate: PredicateExpr,
    dtype: &DType,
    rows: u64,
    statistics: Option<&FileStatistics>,
) -> Option<PredicateExpr> {
    if predicate_preserves_typed_semantics(&predicate, dtype) {
        return Some(predicate);
    }
    match predicate {
        PredicateExpr::And(children) => Some(PredicateExpr::And(
            children
                .into_iter()
                .map(|child| normalize(child, dtype, rows, statistics))
                .collect::<Option<_>>()?,
        )),
        PredicateExpr::Compare { column, op, value } => {
            let ptype = finite_column(dtype, rows, statistics, &column)?;
            let value = exact_literal(&value, ptype)?;
            Some(zero_comparison(&column, op, value))
        }
        PredicateExpr::InList {
            column,
            values,
            negated: false,
        } => {
            let ptype = finite_column(dtype, rows, statistics, &column)?;
            let mut normalized = Vec::with_capacity(values.len().checked_mul(2)?);
            for value in values {
                let value = exact_literal(&value, ptype)?;
                if value == 0.0 {
                    normalized.extend([StatValue::Float64(-0.0), StatValue::Float64(0.0)]);
                } else {
                    normalized.push(StatValue::Float64(value));
                }
            }
            Some(PredicateExpr::InList {
                column,
                values: normalized,
                negated: false,
            })
        }
        PredicateExpr::IsNull { column } => {
            finite_column(dtype, rows, statistics, &column)?;
            Some(PredicateExpr::IsNull { column })
        }
        PredicateExpr::IsNotNull { column } => {
            finite_column(dtype, rows, statistics, &column)?;
            Some(PredicateExpr::IsNotNull { column })
        }
        _ => None,
    }
}

fn finite_column(
    dtype: &DType,
    rows: u64,
    statistics: Option<&FileStatistics>,
    column: &ColumnRef,
) -> Option<PType> {
    match validated_column(dtype, rows, statistics, column)? {
        DType::Primitive(ptype @ (PType::F32 | PType::F64), _) => Some(ptype),
        _ => None,
    }
}

fn validated_column(
    dtype: &DType,
    rows: u64,
    statistics: Option<&FileStatistics>,
    column: &ColumnRef,
) -> Option<DType> {
    if dtype.is_nullable() {
        return None;
    }
    let fields = dtype.as_struct_fields_opt()?;
    let index = fields.find(column.as_str())?;
    let field = fields.field(column.as_str())?;
    if statistics.is_some_and(|stats| stats.dtypes().get(index) != Some(&field)) {
        return None;
    }
    let stats = statistics.and_then(|stats| stats.stats_sets().get(index));
    validated_domain(field, rows, stats)
}

fn validated_domain(field: DType, rows: u64, stats: Option<&StatsSet>) -> Option<DType> {
    let decimal = match &field {
        DType::Primitive(PType::F32 | PType::F64, _) => None,
        DType::Decimal(decimal, _) if crate::native_payload_schema::admitted_decimal(*decimal) => {
            Some(*decimal)
        }
        _ => return None,
    };
    let nulls = stats.and_then(|stats| count(stats, Stat::NullCount));
    let nans = stats.and_then(|stats| count(stats, Stat::NaNCount));
    if stats.is_some_and(|stats| {
        (matches!(stats.get(Stat::NullCount), Precision::Exact(_)) && nulls.is_none())
            || (matches!(stats.get(Stat::NaNCount), Precision::Exact(_)) && nans.is_none())
    }) {
        return None;
    }
    if nulls.is_some_and(|count| count > rows || (!field.is_nullable() && count != 0))
        || nans.is_some_and(|count| count > rows.saturating_sub(nulls.unwrap_or(0)))
    {
        return None;
    }
    if rows == 0 || nulls == Some(rows) {
        // A non-null extremum contradicts an empty valid population. Absent
        // or inexact extrema provide no additional fact and need not be read.
        if stats.is_some_and(|stats| {
            matches!(stats.get(Stat::Min), Precision::Exact(_))
                || matches!(stats.get(Stat::Max), Precision::Exact(_))
        }) {
            return None;
        }
        return Some(field);
    }
    if let Some(decimal) = decimal {
        if nans.is_some_and(|n| n != 0) {
            return None;
        }
        // Vortex compares the exact signed coefficients across storage
        // widths. Scale is part of the field identity checked above.
        let bound = |stat| {
            let Precision::Exact(ScalarValue::Decimal(value)) = stats?.get(stat) else {
                return None;
            };
            value.fits_in_precision(decimal).then_some(value)
        };
        let min = bound(Stat::Min)?;
        let max = bound(Stat::Max)?;
        if min > max || (rows - nulls.unwrap_or(0) == 1 && min != max) {
            return None;
        }
    } else {
        if nans != Some(0) {
            return None;
        }
        crate::local_primitives::file_pruning::exact_ordered_bounds(stats, &field)?;
    }
    Some(field)
}

fn count(stats: &StatsSet, stat: Stat) -> Option<u64> {
    let Precision::Exact(value) = stats.get(stat) else {
        return None;
    };
    Scalar::try_new(PType::U64.into(), Some(value))
        .ok()?
        .as_primitive()
        .as_::<u64>()
}

#[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)] // Widened integer round trips explicitly reject rounding and saturation.
fn exact_literal(value: &StatValue, ptype: PType) -> Option<f64> {
    let value = match value {
        StatValue::Float64(value) if value.is_finite() => *value,
        StatValue::Int64(value) => {
            let converted = *value as f64;
            (converted as i128 == i128::from(*value)).then_some(converted)?
        }
        StatValue::UInt64(value) => {
            let converted = *value as f64;
            (converted as i128 == i128::from(*value)).then_some(converted)?
        }
        _ => return None,
    };
    match ptype {
        PType::F32 => shardloom_core::float_policy::narrow_f32_exact(value).map(f64::from),
        PType::F64 => Some(value),
        _ => None,
    }
}

fn zero_comparison(column: &ColumnRef, op: ComparisonOp, value: f64) -> PredicateExpr {
    use ComparisonOp::{Eq, Gt, GtEq, Lt, LtEq, NotEq};
    let compare = |op, value| PredicateExpr::Compare {
        column: column.clone(),
        op,
        value: StatValue::Float64(value),
    };
    if value != 0.0 {
        return compare(op, value);
    }
    match op {
        Eq => PredicateExpr::And(vec![compare(GtEq, -0.0), compare(LtEq, 0.0)]),
        NotEq => PredicateExpr::And(vec![compare(NotEq, -0.0), compare(NotEq, 0.0)]),
        Lt | GtEq => compare(op, -0.0),
        LtEq | Gt => compare(op, 0.0),
    }
}

#[cfg(test)]
#[path = "local_primitive_relational_source_facts_tests.rs"]
mod tests;

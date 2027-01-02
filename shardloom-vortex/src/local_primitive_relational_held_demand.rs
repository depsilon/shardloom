//! Trace a bound output back to a value domain proved by its actual owner.
//! Joins and membership markers both owe validation for every other field.

use super::super::PipelineKind;
use super::{Binder, DType, Node, NodeKind, ScanSource};
use crate::local_primitives::{
    native_relational_expression::{Expression, Kind},
    prepared_relational::provider,
};
use shardloom_core::{ComparisonOp, PredicateExpr, StatValue};

/// Only inspect a predicate installed on the actual held scan. Each child
/// of a conjunction is mandatory. Equality to a Rust string proves the
/// complete bytes of a surviving value, including when the field is nullable.
/// A range, exclusion, substring or another column cannot supply this proof.
fn selected_text(predicate: &PredicateExpr, name: &str) -> bool {
    let exact = |value: &StatValue| matches!(value, StatValue::Utf8(text) if u32::try_from(text.len()).is_ok());
    match predicate {
        PredicateExpr::And(parts) => parts.iter().any(|part| selected_text(part, name)),
        PredicateExpr::Compare {
            column,
            op: ComparisonOp::Eq,
            value,
        } => column.as_str() == name && exact(value),
        PredicateExpr::InList {
            column,
            values,
            negated: false,
        } => {
            column.as_str() == name
                && !values.is_empty()
                && values
                    .iter()
                    .all(|value| matches!(value, StatValue::Null) || exact(value))
        }
        PredicateExpr::IsNull { column } => column.as_str() == name,
        _ => false,
    }
}

/// A pushed equality proves the selected value of its own physical root.
/// Both projection demand and runtime restriction placement check their
/// binding before using this fact. A residual cannot supply this proof.
pub(in crate::local_primitives::prepared_relational) fn selected_text_proved(
    plan: &crate::local_primitives::LocalVortexScanPlan,
    name: &str,
) -> bool {
    plan.filter.is_some()
        && plan.residual_predicate.is_none()
        && plan.embedded_derived_column_rewrites.is_empty()
        && plan
            .pushdown_predicate
            .as_ref()
            .is_some_and(|p| selected_text(p, name))
}

impl Binder<'_> {
    pub(super) fn infallible_held_field<'a>(&self, node: &'a Node, mut name: &'a str) -> bool {
        // Walk actual bound column references, including simultaneous alias
        // swaps. A same-named computed expression cannot inherit a file proof.
        let mut source = node;
        loop {
            match &source.kind {
                NodeKind::Filter { input, .. } | NodeKind::Limit { input, .. } => source = input,
                NodeKind::Project { input, expressions } => {
                    let Some(origin) = projected_column(&source.fields, expressions, name) else {
                        return false;
                    };
                    name = origin;
                    source = input;
                }
                NodeKind::Pipeline { input, stages } => {
                    for stage in stages.iter().rev() {
                        match &stage.kind {
                            PipelineKind::Filter(_) | PipelineKind::Limit { .. } => {}
                            PipelineKind::Project(expressions) => {
                                let Some(origin) =
                                    projected_column(&stage.fields, expressions, name)
                                else {
                                    return false;
                                };
                                name = origin;
                            }
                            _ => return false,
                        }
                    }
                    source = input;
                }
                // A completed join supplies only validated values. Its own
                // ordered declaration still owns all earlier obligations.
                NodeKind::Join { .. } => return true,
                _ => break,
            }
        }
        let NodeKind::Scan {
            source: ScanSource::File(index),
            plan,
            columns,
            ..
        } = &source.kind
        else {
            return false;
        };
        let Some(position) = source.fields.iter().position(|(field, _)| field == name) else {
            return false;
        };
        if columns.get(position).is_none_or(|column| column != name) {
            return false;
        }
        let file = self.sources.values[*index].file();
        let Some(dtype) = file
            .dtype()
            .as_struct_fields_opt()
            .and_then(|fields| fields.field(name))
        else {
            return false;
        };
        if source.fields[position].1 != dtype {
            return false;
        }
        match dtype {
            DType::Bool(_) => true,
            DType::Primitive(ptype, _) if ptype.is_signed_int() || ptype.is_unsigned_int() => true,
            DType::Primitive(..) | DType::Decimal(..) => {
                provider::validated_payload(file, name, &dtype)
            }
            DType::Extension(_) => crate::native_temporal::accepts_all_storage_values(&dtype),
            DType::Utf8(_) => selected_text_proved(plan, name),
            _ => false,
        }
    }
}

fn projected_column<'a>(
    fields: &[(String, DType)],
    expressions: &'a [Expression],
    output: &str,
) -> Option<&'a str> {
    let index = fields.iter().position(|(name, _)| name == output)?;
    match &expressions.get(index)?.kind {
        Kind::Column(source) => Some(source),
        _ => None,
    }
}

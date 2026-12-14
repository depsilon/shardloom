//! One binding decision for join output, validation and source projection.
//! Dropping an output does not by itself discharge its validation obligation.

use super::super::PipelineKind;
use super::source_demand::ProjectionScope::{self, Held, Local};
use super::{Binder, DType, Node, NodeKind, Result, ScanSource, Side};
use crate::local_primitives::{
    self as native,
    native_relational_expression::{Expression, Kind},
    prepared_relational::provider,
};
use shardloom_core::temporal::TemporalKind;
use std::collections::BTreeSet;
use vortex::array::dtype::PType;

impl Binder<'_> {
    /// A streamed build must be validated in full. Only a single held
    /// file probe keeps its projection proof with a private local build.
    fn join_projection(
        &self,
        left: &Node,
        right: &Node,
    ) -> (Option<ProjectionScope>, Option<ProjectionScope>) {
        match (self.projection_scope(left), self.projection_scope(right)) {
            pair @ (Some(Held), Some(Held)) => pair,
            pair @ (Some(Held), Some(Local)) if provider::single_file(left).is_some() => pair,
            (left, right) => (left.filter(|s| *s == Local), right.filter(|s| *s == Local)),
        }
    }

    pub(super) fn narrow_join_inputs(
        &mut self,
        left: &mut Node,
        right: &mut Node,
        spec: &native::native_relational_join::Spec,
    ) -> Result<()> {
        let (left_scope, right_scope) = self.join_projection(left, right);
        for (side, input, keys, can_project) in [
            (Side::Left, left, &spec.left_keys, left_scope.is_some()),
            (Side::Right, right, &spec.right_keys, right_scope.is_some()),
        ] {
            let mut needed = keys
                .iter()
                .map(String::as_str)
                .chain(
                    spec.columns
                        .iter()
                        .chain(
                            spec.condition
                                .iter()
                                .flat_map(|condition| &condition.columns),
                        )
                        .filter_map(|(column_side, name)| {
                            (*column_side == side).then_some(name.as_str())
                        }),
                )
                .peekable();
            if !can_project && !matches!(input.kind, NodeKind::Join { .. }) {
                continue;
            }
            // A join may consume only this side's row population. Keep one
            // already-bound input field for native record ownership and spill.
            // Bind it here so filters/windows keep its real dependencies, while
            // computed projections still control their own input demand.
            let row_field = if needed.peek().is_none() && can_project {
                self.charge_fields(1)?;
                input.fields.first().map(|(name, _)| name.clone())
            } else {
                None
            };
            self.narrow_source_demand(input, needed.chain(row_field.as_deref()))?;
        }
        Ok(())
    }

    pub(super) fn narrow_join_outputs<'name>(
        &mut self,
        input: &mut Node,
        needed: impl IntoIterator<Item = &'name str>,
    ) -> Result<()> {
        let NodeKind::Join { left, right, spec } = &mut input.kind else {
            return Ok(());
        };
        self.charge_named_fields(&spec.fields)?;
        let needed: BTreeSet<_> = needed.into_iter().collect();
        let (left_scope, right_scope) = self.join_projection(left, right);
        let owned = left_scope == Some(Local) && right_scope == Some(Local);
        let left_private =
            left_scope == Some(Local) && (owned || provider::single_file(right).is_some());
        let right_private =
            right_scope == Some(Local) && (owned || provider::single_file(left).is_some());
        let first = (0..spec.fields.len()).find(|&index| spec.retains(index));
        let mut retained = Vec::with_capacity(spec.fields.len());
        for (index, (name, dtype)) in spec.fields.iter().enumerate() {
            // COUNT(*) still needs one real output to carry the match population.
            let visible = spec.retains(index)
                && (needed.contains(name.as_str())
                    || (needed.is_empty() && first == Some(index))
                    || (!owned
                        && !crate::native_payload_schema::supported(dtype, self.schema_scope())?));
            retained.push(visible);
        }
        if retained.iter().all(|&keep| keep) {
            return Ok(());
        }
        input.fields = spec
            .fields
            .iter()
            .zip(&retained)
            .filter_map(|(field, &keep)| keep.then_some(field.clone()))
            .collect();

        // Preserve original column order for the remaining selected-value
        // checks. A mixed operation still validates the complete streamed
        // build. Caller-owned and effectful producers get no new permission.
        let mut next = 0;
        for index in 0..spec.columns.len() {
            if !retained[index] {
                let (side, name) = &spec.columns[index];
                let (source, private, held) = match side {
                    Side::Left => (&**left, left_private, left_scope == Some(Held)),
                    Side::Right => (&**right, right_private, right_scope == Some(Held)),
                };
                if private || (held && self.infallible_held_field(source, name)) {
                    continue;
                }
            }
            spec.columns.swap(next, index);
            spec.fields.swap(next, index);
            retained.swap(next, index);
            next += 1;
        }
        let narrowed = next < spec.columns.len();
        spec.columns.truncate(next);
        spec.fields.truncate(next);
        retained.truncate(next);
        spec.retained = (!retained.iter().all(|&keep| keep)).then_some(retained);
        if narrowed {
            self.narrow_join_inputs(left, right, spec)?;
        }
        Ok(())
    }

    fn infallible_held_field<'a>(&self, node: &'a Node, mut name: &'a str) -> bool {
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
            DType::Primitive(PType::F32 | PType::F64, _) => {
                provider::finite_payload(file, name, &dtype)
            }
            // Binding checks the extension, timezone, unit and physical
            // storage. Every i32 is a valid day and every i64 is an admitted
            // timestamp or duration. Date64 and time still constrain ticks.
            DType::Extension(_) => {
                crate::native_temporal::temporal_dtype(&dtype).is_some_and(|typed| {
                    matches!(
                        typed.kind(),
                        TemporalKind::Date32
                            | TemporalKind::Timestamp { .. }
                            | TemporalKind::Duration(_)
                    )
                })
            }
            // A logical UTF-8 declaration does not prove its byte contents.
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

//! One binding decision for join output, validation and source projection.
//! Dropping an output does not by itself discharge its validation obligation.

use super::super::PipelineKind;
use super::{Binder, DType, Node, NodeKind, Result, ScanSource, Side};
use crate::local_primitives::{
    self as native,
    native_relational_expression::{Expression, Kind},
    prepared_relational::provider,
};
use std::collections::BTreeSet;
use vortex::array::dtype::PType;

// The streamed build is detached and validated in full when any batch input
// participates. A single held probe keeps its proofs across the same unary
// stages as a prepared pair. Neither a file reachable through some other
// operator nor a subtree with another join qualifies for the mixed case.
fn held_projection(left: &Node, right: &Node, right_owned: bool) -> (bool, bool) {
    let probe = held_path(left);
    let pair = probe && held_path(right);
    let mixed = right_owned && probe && provider::single_file(left).is_some();
    (pair || mixed, pair)
}

impl Binder<'_> {
    pub(super) fn narrow_join_inputs(
        &mut self,
        left: &mut Node,
        right: &mut Node,
        spec: &native::native_relational_join::Spec,
    ) -> Result<()> {
        let left_owned = self.scan_accepts_source_demand(left);
        let right_owned = self.scan_accepts_source_demand(right);
        let (left_held, right_held) = held_projection(left, right, right_owned);
        for (side, input, keys, can_project) in [
            (Side::Left, left, &spec.left_keys, left_owned || left_held),
            (
                Side::Right,
                right,
                &spec.right_keys,
                right_owned || right_held,
            ),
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
        let left_owned = self.scan_accepts_source_demand(left);
        let right_owned = self.scan_accepts_source_demand(right);
        let owned = left_owned && right_owned;
        let left_private = left_owned && (right_owned || provider::single_file(right).is_some());
        let right_private = right_owned && (left_owned || provider::single_file(left).is_some());
        let (left_held, right_held) = held_projection(left, right, right_owned);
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
                    Side::Left => (&**left, left_private, left_held),
                    Side::Right => (&**right, right_private, right_held),
                };
                if private || (held && self.infallible_file_field(source, name)) {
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

    fn infallible_file_field<'a>(&self, node: &'a Node, mut name: &'a str) -> bool {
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
        let Some(ScanSource::File(index)) = held_scan(source) else {
            return false;
        };
        let NodeKind::Scan { columns, .. } = &source.kind else {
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
            // Even a logically valid Utf8 declaration can contain malformed
            // bytes. Leave text, rich and extension value checks in place.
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

fn held_scan(node: &Node) -> Option<&ScanSource> {
    match &node.kind {
        NodeKind::Scan {
            source,
            plan,
            residual: None,
            ..
        } if !matches!(source, ScanSource::Batch { .. })
            && plan.source_order_limit.is_none()
            && plan.embedded_derived_column_rewrites.is_empty() =>
        {
            Some(source)
        }
        _ => None,
    }
}

/// File, resident and retained-array scans own their input for the entire
/// execution. Projecting those scans never waives per-field validation.
pub(super) fn held_path(node: &Node) -> bool {
    match &node.kind {
        NodeKind::Scan { .. } => held_scan(node).is_some(),
        NodeKind::Filter { input, .. }
        | NodeKind::Limit { input, .. }
        | NodeKind::Project { input, .. } => held_path(input),
        NodeKind::Pipeline { input, stages } => {
            stages.iter().all(|stage| {
                matches!(
                    stage.kind,
                    PipelineKind::Filter(_) | PipelineKind::Limit { .. } | PipelineKind::Project(_)
                )
            }) && held_path(input)
        }
        NodeKind::Join { left, right, .. } => held_path(left) && held_path(right),
        _ => false,
    }
}

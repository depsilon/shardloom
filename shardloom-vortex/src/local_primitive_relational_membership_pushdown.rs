//! A membership-only semi-join commutes with an inner equijoin when its
//! entire key is supplied by one input. Reduce the probe before expanding
//! matches, keeping the existing native hash set and the original output.
use super::super::PipelineKind;
use super::{
    Binder, JoinKind, Node, NodeKind, Result, ScanSource, Side, source_demand::ProjectionScope,
};
use crate::local_primitives::native_relational_join::Spec;

fn membership(spec: &Spec, left: &Node) -> bool {
    spec.kind == JoinKind::LeftSemi
        && !spec.left_keys.is_empty()
        && spec.asof.is_none()
        && spec.condition.is_none()
        && spec.retained.is_none()
        && spec.fields == left.fields
        && spec.columns.len() == left.fields.len()
        && spec
            .columns
            .iter()
            .zip(&left.fields)
            .all(|((side, source), (name, _))| *side == Side::Left && name == source)
}

fn source_key<'a>(join: &'a Spec, key: &str, left: &Node, right: &Node) -> Option<(Side, &'a str)> {
    let (_, side, name) = join.visible_columns().find(|(out, _, _)| *out == key)?;
    // A duplicate-preserving equijoin guarantees equality on every output
    // row. Prefer the streaming key only if its domain is identical.
    if side == Side::Right
        && let Some(i) = join.right_keys.iter().position(|s| s == name)
    {
        let peer = &join.left_keys[i];
        let lhs = left.fields.iter().find(|(n, _)| n == peer)?;
        let rhs = right.fields.iter().find(|(n, _)| n == name)?;
        if lhs.1.as_nonnullable() == rhs.1.as_nonnullable() {
            return Some((Side::Left, peer));
        }
    }
    Some((side, name))
}

impl Binder<'_> {
    pub(super) fn push_membership(&mut self, node: &mut Node) -> Result<()> {
        let NodeKind::Join {
            left: probe,
            right: build,
            spec: filter,
        } = &node.kind
        else {
            return Ok(());
        };
        let Some(scope) = self.membership_input_scope(build) else {
            return Ok(());
        };
        if !membership(filter, probe) || self.projection_scope(probe) != Some(scope) {
            return Ok(());
        }
        // Walk the connected inner join spine first. There is no movement
        // across a limit, computed expression, outer join, or ON residual.
        let mut target = probe.as_ref();
        let mut path = Vec::new();
        let mut keys = filter
            .left_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        while let NodeKind::Join { left, right, spec } = &target.kind {
            if spec.kind != JoinKind::Inner
                || spec.asof.is_some()
                || spec.condition.is_some()
                || spec.retained.is_some()
                || spec.left_keys.is_empty()
                || (scope == ProjectionScope::Held
                    && (!self.held_membership_owner(left) || !self.held_membership_owner(right)))
            {
                break;
            }
            let Some(mapped) = keys
                .iter()
                .map(|k| source_key(spec, k, left, right))
                .collect::<Option<Vec<_>>>()
            else {
                break;
            };
            let side = mapped[0].0;
            if !mapped.iter().all(|(s, _)| *s == side) {
                break;
            }
            path.push(side);
            keys = mapped.into_iter().map(|(_, name)| name).collect();
            target = if side == Side::Left { left } else { right };
        }
        // Stop immediately above an already validated join if another
        // move would bypass its checks. Every scan moved below the
        // membership must also be safe to retain in its entirety.
        let terminal = match scope {
            ProjectionScope::Local => matches!(target.kind, NodeKind::Scan { .. }),
            ProjectionScope::Held => {
                matches!(target.kind, NodeKind::Scan { .. } | NodeKind::Join { .. })
            }
        };
        if path.is_empty() || !terminal {
            return Ok(());
        }
        self.charge_names(keys.iter().copied())?;
        self.charge_named_fields(&target.fields)?;
        let keys = keys.into_iter().map(str::to_owned).collect();
        let NodeKind::Join {
            mut left,
            right,
            mut spec,
        } = std::mem::replace(&mut node.kind, NodeKind::Unadmitted)
        else {
            unreachable!()
        };
        let mut slot = &mut left;
        for side in path {
            let NodeKind::Join { left, right, .. } = &mut slot.kind else {
                unreachable!()
            };
            slot = if side == Side::Left { left } else { right };
        }
        spec.left_keys = keys;
        spec.fields.clone_from(&slot.fields);
        spec.columns = slot
            .fields
            .iter()
            .map(|(name, _)| (Side::Left, name.clone()))
            .collect();
        let child = Box::new(Node {
            fields: slot.fields.clone(),
            kind: std::mem::replace(&mut slot.kind, NodeKind::Unadmitted),
        });
        slot.kind = NodeKind::Join {
            left: child,
            right,
            spec,
        };
        *node = *left;
        Ok(())
    }

    // A semi-join can suppress whole match populations. Both keys and
    // payloads of every crossed join must already be validated or proven
    // safe. Unknown text bytes and unproved decimal domains are barriers.
    fn held_membership_owner(&self, node: &Node) -> bool {
        match &node.kind {
            NodeKind::Join { .. } => true,
            NodeKind::Scan {
                source: ScanSource::File(_),
                ..
            } => node
                .fields
                .iter()
                .all(|(name, _)| self.infallible_held_field(node, name)),
            _ => false,
        }
    }

    // Only an independently grouped scan qualifies. Keep the aggregate
    // itself intact, including all measures and their validation.
    fn membership_input_scope(&self, mut node: &Node) -> Option<ProjectionScope> {
        loop {
            match &node.kind {
                NodeKind::Filter { input, .. } | NodeKind::Project { input, .. } => node = input,
                NodeKind::Pipeline { input, stages }
                    if stages.iter().all(|stage| {
                        matches!(
                            stage.kind,
                            PipelineKind::Filter(_) | PipelineKind::Project(_)
                        )
                    }) =>
                {
                    node = input;
                }
                NodeKind::Aggregate {
                    input,
                    spec,
                    expansion: None,
                    ..
                } if !spec.groups.is_empty() && matches!(input.kind, NodeKind::Scan { .. }) => {
                    return self.projection_scope(input);
                }
                _ => return None,
            }
        }
    }
}

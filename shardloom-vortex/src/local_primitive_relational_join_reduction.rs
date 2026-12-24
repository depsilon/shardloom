//! A completed grouped semi-join constrains both sides of an enclosing
//! equality. Pass its exact build to its original owner, leaving match
//! multiplicity, output order and the final equality check in that join.

use super::{
    Budgeted, DType, NativeExecutionContext, Node, NodeKind, PipelineKind,
    PreparedVortexRelational, Result, ScanSource, join_probe,
    native_relational_join::{Join, Spec},
};
use crate::relational_query::{VortexRelationalJoinKind as Kind, VortexRelationalSide as Side};
use vortex::array::dtype::PType;

pub(super) struct Membership<'a> {
    pub(super) left: &'a Node,
    pub(super) right: &'a Node,
    pub(super) spec: &'a Spec,
}

pub(super) struct Built<'a> {
    pub(super) join: Join<'a>,
    #[cfg(test)]
    pub(super) cost: super::join_cost::Node,
}

/// Borrowed along one branch of this execution. Moving the build into its
/// owner consumes the token. No plan, session or worker retains this state.
pub(super) struct Pending<'a> {
    pub(super) target: &'a Spec,
    pub(super) sealed: Budgeted<Box<Built<'a>>>,
}

impl<'a> Pending<'a> {
    pub(super) fn new(
        target: &'a Spec,
        built: Built<'a>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let lease = context
            .memory()
            .reserve(std::mem::size_of::<Built<'_>>() as u64)?;
        Ok(Self {
            target,
            sealed: Budgeted::new(Box::new(built), lease),
        })
    }

    pub(super) fn take(slot: &mut Option<Self>, owner: &Spec) -> Option<Built<'a>> {
        if !slot
            .as_ref()
            .is_some_and(|entry| std::ptr::eq(entry.target, owner))
        {
            return None;
        }
        let (build, _lease) = slot.take()?.sealed.into_parts();
        Some(*build)
    }
}

impl Node {
    // Keep binding and physical admission on the same projection, filter
    // and grouped scan contract. Neither can cross a limit or observation.
    pub(super) fn membership_scan(&self) -> Option<&Self> {
        let mut node = self;
        loop {
            match node.semantic_kind() {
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
                } if !spec.groups.is_empty()
                    && matches!(input.semantic_kind(), NodeKind::Scan { .. }) =>
                {
                    return Some(input);
                }
                _ => return None,
            }
        }
    }

    fn signed_key(&self, column: &str) -> bool {
        self.fields
            .iter()
            .any(|(name, dtype)| name == column && matches!(dtype, DType::Primitive(PType::I64, _)))
    }
}

fn plain(spec: &Spec) -> bool {
    spec.condition.is_none() && spec.asof.is_none() && !spec.left_keys.is_empty()
}

// Only move the grouped scan in front of a plain, already validated scan
// of the same local source. External producers keep their consumption order.
fn same_source(prepared: &PreparedVortexRelational, input: &Node, build: &Node) -> bool {
    let NodeKind::Scan { source, .. } = input.semantic_kind() else {
        return false;
    };
    let NodeKind::Scan {
        source: owner,
        predicate: None,
        ..
    } = build.semantic_kind()
    else {
        return false;
    };
    let same = match (source, owner) {
        (ScanSource::File(a), ScanSource::File(b))
        | (ScanSource::Batch { index: a, .. }, ScanSource::Batch { index: b, .. }) => a == b,
        _ => false,
    };
    same && join_probe::validated_input(prepared, build, false)
}

pub(super) fn admit<'a>(
    prepared: &PreparedVortexRelational,
    probe: &'a Node,
    build: &Node,
    consumer: &Spec,
) -> Option<Membership<'a>> {
    if consumer.kind != Kind::Inner || !plain(consumer) {
        return None;
    }
    let ([key], [target]) = (
        consumer.left_keys.as_slice(),
        consumer.right_keys.as_slice(),
    ) else {
        return None;
    };
    let NodeKind::Join { right, spec, .. } = &probe.kind else {
        return None;
    };
    // The binder can already have moved the membership onto the build
    // side of an intervening inner join. Follow that exact output alias.
    let (owner, key) = if spec.kind == Kind::Inner && plain(spec) {
        let (_, Side::Right, column) = spec.visible_columns().find(|(name, _, _)| *name == key)?
        else {
            return None;
        };
        (right.as_ref(), column)
    } else {
        (probe, key.as_str())
    };
    let NodeKind::Join { left, right, spec } = &owner.kind else {
        return None;
    };
    if spec.kind != Kind::LeftSemi || !plain(spec) || spec.left_keys.len() != 1 {
        return None;
    }
    let (_, Side::Left, source) = spec.visible_columns().find(|(name, _, _)| *name == key)? else {
        return None;
    };
    if source != spec.left_keys[0]
        || !left.signed_key(source)
        || !build.signed_key(target)
        || !right.signed_key(&spec.right_keys[0])
        || !same_source(prepared, right.membership_scan()?, build)
    {
        return None;
    }
    Some(Membership { left, right, spec })
}

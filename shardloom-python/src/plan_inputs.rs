//! A plan keeps its distinct declared sources, never a graph of prepared parents.
//! Reference order is also the order for opening resident batch producers.

use super::{BatchDeclaration, NativePlan, Result, SqlSource, SqlSourceBinding, failed};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Default)]
pub(super) struct InputOwners {
    pub(super) bindings: Vec<Arc<SqlSourceBinding>>,
    pub(super) batches: Vec<Arc<BatchDeclaration>>,
    pub(super) streaming_batches: usize,
}

impl InputOwners {
    pub(super) fn new(
        bindings: Vec<SqlSourceBinding>,
        batches: Vec<BatchDeclaration>,
        parents: &[&NativePlan],
    ) -> Result<Arc<Self>> {
        // Unary stages and repeated uses of the same parent add no new owners.
        if bindings.is_empty()
            && batches.is_empty()
            && let [first, rest @ ..] = parents
            && rest
                .iter()
                .all(|plan| Arc::ptr_eq(&first.inputs, &plan.inputs))
        {
            return Ok(Arc::clone(&first.inputs));
        }
        let local = Self::from_leaves(
            bindings.into_iter().map(Arc::new).collect(),
            batches.into_iter().map(Arc::new).collect(),
        );
        if parents.is_empty() && local.bindings.len() + local.batches.len() <= 1 {
            return Ok(Arc::new(local));
        }

        // Check conflicts when the declaration is composed. Parent snapshots
        // are already unique. Shared leaves retain their original owners.
        let mut bindings = BTreeMap::<&str, &Arc<SqlSourceBinding>>::new();
        let mut batches = BTreeMap::<&str, &Arc<BatchDeclaration>>::new();
        let inherited = parents.iter().rev().map(|plan| plan.inputs.as_ref());
        for owner in std::iter::once(&local).chain(inherited) {
            for binding in &owner.bindings {
                let name = binding.reference.as_str();
                if batches.contains_key(name)
                    || bindings.insert(name, binding).is_some_and(|previous| {
                        !Arc::ptr_eq(previous, binding)
                            && !same_source(&previous.source, &binding.source)
                    })
                {
                    return Err(failed("source reference has conflicting input owners"));
                }
            }
            for declaration in &owner.batches {
                let name = declaration.reference.as_str();
                if bindings.contains_key(name) {
                    return Err(failed("source reference has conflicting input owners"));
                }
                if let Some(previous) = batches.insert(name, declaration)
                    && !Arc::ptr_eq(previous, declaration)
                    && !previous.same_owner(declaration)
                {
                    return Err(failed("source reference has conflicting producer owners"));
                }
            }
        }
        Ok(Arc::new(Self::from_leaves(
            bindings.into_values().cloned().collect(),
            batches.into_values().cloned().collect(),
        )))
    }

    fn from_leaves(
        bindings: Vec<Arc<SqlSourceBinding>>,
        batches: Vec<Arc<BatchDeclaration>>,
    ) -> Self {
        let streaming_batches = batches.iter().filter(|batch| batch.streaming).count();
        Self {
            bindings,
            batches,
            streaming_batches,
        }
    }

    pub(super) fn has_batches(&self) -> bool {
        !self.batches.is_empty()
    }
}

fn same_source(left: &SqlSource, right: &SqlSource) -> bool {
    match (left, right) {
        (
            SqlSource::File {
                format: a,
                schema: sa,
            },
            SqlSource::File {
                format: b,
                schema: sb,
            },
        ) => a == b && sa == sb,
        (
            SqlSource::Table {
                format: a,
                selection: sa,
            },
            SqlSource::Table {
                format: b,
                selection: sb,
            },
        ) => a == b && sa == sb,
        (SqlSource::Memory(a), SqlSource::Memory(b)) => a.same_snapshot(b),
        (
            SqlSource::Range {
                column: ac,
                start: a,
                step: ast,
                rows: ar,
            },
            SqlSource::Range {
                column: bc,
                start: b,
                step: bst,
                rows: br,
            },
        ) => ac == bc && a == b && ast == bst && ar == br,
        _ => false,
    }
}

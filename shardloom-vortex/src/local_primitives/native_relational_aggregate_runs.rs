//! Ordered, disjoint group ordinals stay with their original owners.
//! No edge is combined until every input has proved the same direction.
//! A late reversal therefore uses the ordinary merge without reading again.

use super::{
    Aggregate, ArrayRef, Function, NativeExecutionContext, Program, ReservedVec, Result, SharedRef,
    failed,
};
use crate::local_primitives::{native_relational_index::Sequence, native_relational_order::Rows};
use std::{ops::Range, sync::Arc};

struct Part {
    state: Aggregate<'static>,
    start: usize,
    shared: bool,
}

/// At most one part per admitted summary. Empty inputs need no directory entry.
pub(in crate::local_primitives) struct OrderedGroups {
    parts: ReservedVec<Part>,
    keys: Sequence,
}

impl Program {
    pub(in crate::local_primitives) fn admits_ordered_completion(&self) -> bool {
        self.prefix.is_none()
            && self.groups.len() == 1
            && matches!(
                self.groups[0].1,
                super::DType::Primitive(super::PType::I64, _)
            )
            && self.merges_exact_ranges()
            && self.measures.iter().all(|measure| {
                matches!(
                    measure.function,
                    Function::Sum | Function::Avg | Function::Count | Function::Min | Function::Max
                ) && matches!(
                    measure.dtype,
                    super::DType::Primitive(..) | super::DType::Decimal(..) | super::DType::Bool(_)
                )
            })
    }
}

impl OrderedGroups {
    pub(in crate::local_primitives) fn admit(
        spec: &Program,
        summaries: usize,
        ctx: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        if summaries < 2 || !spec.admits_ordered_completion() {
            return Ok(None);
        }
        Ok(
            ReservedVec::try_with_capacity(ctx.memory(), summaries)?.map(|parts| Self {
                parts,
                keys: Sequence::default(),
            }),
        )
    }

    pub(in crate::local_primitives) fn len(&self) -> usize {
        self.keys.distinct_keys()
    }

    /// None means the part is now held, or was empty. A decline returns
    /// its untouched state and leaves the previous parts intact.
    pub(in crate::local_primitives) fn offer(
        &mut self,
        program: &Program,
        state: Aggregate<'static>,
    ) -> Result<Option<Aggregate<'static>>> {
        if !matches!(&state.spec, SharedRef::Shared(binding) if Arc::ptr_eq(&program.spec, binding))
        {
            return Err(failed("ordered ranges require the same bound aggregate"));
        }
        let groups = state
            .groups
            .as_ref()
            .ok_or_else(|| failed("ordered group state absent"))?;
        if groups.rows() == 0 {
            return Ok(None);
        }
        let start = self.len();
        let Some(shared) = groups.extend_group_order(&mut self.keys)? else {
            return Ok(Some(state));
        };
        self.parts.push(Part {
            state,
            start,
            shared,
        })?;
        Ok(None)
    }

    pub(in crate::local_primitives) fn merge(
        self,
        ctx: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<Option<Aggregate<'static>>> {
        let mut target = None;
        for part in self.parts.values {
            if let Some(state) = &mut target {
                Aggregate::merge_from(state, part.state, ctx, batch_rows)?;
            } else {
                target = Some(part.state);
            }
        }
        Ok(target)
    }

    /// Only an edge group can span two parts. If a whole part is that
    /// same key, keep the earlier owner for the next edge as well.
    pub(in crate::local_primitives) fn seal(
        mut self,
        ctx: &NativeExecutionContext<'_>,
    ) -> Result<CompletedGroups> {
        let mut owner = 0;
        for index in 1..self.parts.values.len() {
            ctx.check_cancelled()?;
            let (prefix, rest) = self.parts.values.split_at_mut(index);
            let part = &rest[0];
            if part.shared {
                let target = &mut prefix[owner].state;
                let last = target
                    .groups
                    .as_ref()
                    .ok_or_else(|| failed("missing edge group"))?
                    .rows()
                    - 1;
                target.merge_group_measures(&part.state, &part.state.spec, 0, last, ctx)?;
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|counts| {
                    counts.ordered_range_shared_groups += 1;
                });
                if part.state.partial_group_count() == 1 {
                    continue;
                }
            }
            owner = index;
        }
        self.parts
            .values
            .retain(|part| !part.shared || part.state.partial_group_count() > 1);
        Ok(CompletedGroups(self))
    }
}

/// The shared boundaries have been resolved. No mutable access escapes.
pub(in crate::local_primitives) struct CompletedGroups(OrderedGroups);

impl CompletedGroups {
    pub(in crate::local_primitives) fn len(&self) -> usize {
        self.0.len()
    }

    pub(in crate::local_primitives) fn finish(
        &self,
        range: Range<usize>,
        ctx: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if range.end > self.len() || range.start > range.end {
            return Err(failed("group completion exceeds ordered input"));
        }
        let parts = &self.0.parts.values;
        let first = parts
            .partition_point(|part| part.start <= range.start)
            .saturating_sub(1);
        for part in parts[first..]
            .iter()
            .take_while(|part| part.start < range.end)
        {
            ctx.check_cancelled()?;
            let skip = usize::from(part.shared);
            let start = range.start.saturating_sub(part.start) + skip;
            let rows = part
                .state
                .groups
                .as_ref()
                .ok_or_else(|| failed("missing completed groups"))?
                .rows();
            let end = (range.end - part.start + skip).min(rows);
            part.state.finish_rows(
                Rows::Range {
                    first: start,
                    len: end - start,
                },
                ctx,
                batch_rows,
                consume,
            )?;
        }
        Ok(())
    }
}

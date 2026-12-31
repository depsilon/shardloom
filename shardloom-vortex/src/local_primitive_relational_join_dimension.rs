//! A later inner equality can resolve each previous dimension row once.
//! Complete maps preserve the parent frame. Missing or NULL keys select
//! an ordered subset without changing the earlier validation boundary.

use super::{
    BoundStage, Frame, NativeExecutionContext, ProbeRows, RepeatVisits, ReservedVec, Result,
    Source, failed,
};
use crate::local_primitives::{
    native_relational_join::{DimensionLink, DimensionMap},
    native_relational_keys::KeyView,
};
use std::sync::OnceLock;

#[derive(Default)]
pub(super) struct Mapping {
    pub(super) link: Option<DimensionLink>,
    visits: RepeatVisits,
    rows: OnceLock<DimensionMap>,
}

pub(super) struct MappedRows {
    right: ReservedVec<usize>,
    parents: Option<ReservedVec<usize>>,
}

impl MappedRows {
    pub(super) fn frame<'a>(
        &'a self,
        parent: &'a Frame<'a>,
        context: &NativeExecutionContext<'_>,
        needed: impl Fn(usize) -> bool,
    ) -> Result<Option<Frame<'a>>> {
        if self.right.values.is_empty() {
            return Ok(None);
        }
        let frame = match &self.parents {
            Some(rows) => Frame::select(
                Some(parent),
                &rows.values,
                Some(&self.right.values),
                context,
                needed,
            )?,
            None => Frame::append(parent, &self.right.values)?,
        };
        Ok(Some(frame))
    }
}

/// Only the assembled-value plan has no projections between these joins.
/// Links are local to the final immutable order of its sealed build owners.
pub(super) fn bind(mut stages: &mut [BoundStage]) {
    while let Some((stage, rest)) = stages.split_first_mut() {
        let Some(first) = rest.first() else { break };
        stage.mapping.link = stage.join.dimension_link(None, &first.join).or_else(|| {
            stage
                .join
                .dimension_link(Some(&first.join), &rest.get(1)?.join)
        });
        stages = rest;
    }
}

impl BoundStage {
    pub(super) fn composed(
        &self,
        link: DimensionLink,
        rest: &[Self],
        array: &super::ArrayRef,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(super::ArrayRef) -> Result<()>,
    ) -> Result<bool> {
        let last = &rest[link.following() - 1].join;
        let bridge = (link.following() == 2).then(|| &rest[0].join);
        let map = &self.mapping;
        if map.rows.get().is_none()
            && map
                .visits
                .claim(array.len(), self.join.right_table().rows().max(512))
            && let Some(bound) = self.join.compose_dimension(link, last, context)?
        {
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.join_mapped_dimension_rows += self.join.right_table().rows() as u64;
            });
            map.rows
                .set(bound)
                .map_err(|_| failed("join dimension mapping published twice"))?;
        }
        let Some(rows) = map.rows.get() else {
            return Ok(false);
        };
        self.join
            .consume_composed(link, bridge, last, rows, array, context, consume)
    }

    pub(super) fn mapped_rows(
        &self,
        keys: &impl ProbeRows,
        parent: &Frame<'_>,
        dimensions: &[Source],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<MappedRows>> {
        let [key] = &self.keys.values[..] else {
            return Ok(None);
        };
        let Some(dimension) = key.source.checked_sub(1).and_then(|i| dimensions.get(i)) else {
            return Ok(None);
        };
        let Some((owner, rows)) = dimension.validated_domain(key.column) else {
            return Ok(None);
        };
        // A concurrent publisher can finish a dictionary while a different
        // frame still holds a selected key. Only the original binding and
        // the exact parent coordinates may address this mapping.
        let KeyView::Matched {
            segments,
            positions,
        } = keys.first_key()?
        else {
            return Ok(None);
        };
        if rows == 0
            || !owner.signed_i64()
            || !std::ptr::eq(owner, segments)
            || !std::ptr::eq(positions, parent.source_rows(key.source)?)
        {
            return Ok(None);
        }
        let map = &self.mapping;
        let mapped = if let Some(bound) = map.rows.get() {
            bound
        } else {
            // Let earlier pages pay for a pass before resolving the whole
            // domain. Repeated visits alone cannot establish coverage.
            if !map.visits.claim(positions.len(), rows.max(512)) {
                return Ok(None);
            }
            let Some(bound) = self.join.map_dimension_keys(owner, rows, context)? else {
                return Ok(None);
            };
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.join_mapped_dimension_rows += rows as u64;
            });
            map.rows
                .set(bound)
                .map_err(|_| failed("join dimension mapping published twice"))?;
            map.rows
                .get()
                .ok_or_else(|| failed("join dimension mapping was not published"))?
        };
        let Some(mut right) = ReservedVec::try_with_capacity(context.memory(), positions.len())?
        else {
            return Ok(None);
        };
        let mut parents = None;
        let outside = || failed("match source ordinal exceeds its native column");
        match mapped {
            DimensionMap::Complete(rows) => {
                for chunk in positions.chunks(1024) {
                    context.check_cancelled()?;
                    for &position in chunk {
                        right
                            .values
                            .push(*rows.values.get(position).ok_or_else(outside)? as usize);
                    }
                }
            }
            DimensionMap::Selective(rows) => {
                for (i, &position) in positions.iter().enumerate() {
                    if i.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    let &row = rows.values.get(position).ok_or_else(outside)?;
                    if row == DimensionMap::ABSENT {
                        // Even a selective map can have an all-hit page.
                        // Admit the parent selection only at the first miss.
                        if parents.is_none() {
                            let Some(mut kept) =
                                ReservedVec::try_with_capacity(context.memory(), positions.len())?
                            else {
                                return Ok(None);
                            };
                            kept.values.extend(0..i);
                            parents = Some(kept);
                        }
                        continue;
                    }
                    if let Some(kept) = &mut parents {
                        kept.values.push(i);
                    }
                    right.values.push(row as usize);
                }
            }
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.join_mapped_probe_rows += right.values.len() as u64;
            counts.join_mapped_absent_rows += (positions.len() - right.values.len()) as u64;
        });
        Ok(Some(MappedRows { right, parents }))
    }
}

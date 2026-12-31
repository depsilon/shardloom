//! A later equality key can be a function of an earlier build row.
//! Each prior row must have exactly one match. Multiple rows may share
//! that match. The stage owns the binding and its sealed index.

use super::{
    BoundStage, Frame, NativeExecutionContext, ProbeRows, RepeatVisits, ReservedVec, Result,
    Source, failed,
};
use crate::local_primitives::native_relational_keys::KeyView;
use std::sync::OnceLock;

#[derive(Default)]
pub(super) struct Mapping {
    visits: RepeatVisits,
    rows: OnceLock<ReservedVec<u32>>,
}

impl BoundStage {
    pub(super) fn mapped_rows(
        &self,
        keys: &impl ProbeRows,
        parent: &Frame<'_>,
        dimensions: &[Source],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ReservedVec<usize>>> {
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
            let Some(bound) = self.join.map_complete_keys(owner, rows, context)? else {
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
        for chunk in positions.chunks(1024) {
            context.check_cancelled()?;
            for &position in chunk {
                let &row = mapped
                    .values
                    .get(position)
                    .ok_or_else(|| failed("match source ordinal exceeds its native column"))?;
                right.values.push(row as usize);
            }
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.join_mapped_probe_rows += right.values.len() as u64;
        });
        Ok(Some(right))
    }
}

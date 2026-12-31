//! A probe row identifies all its copies through an inner fanout, provided
//! every dimension in the grouping key is a unique lookup from that row.
//! Different probes still compare every group field, including NULLs.

use super::{Aggregate, DType, GroupOrdinals, NativeExecutionContext, Result, failed};
use crate::local_primitives::{
    native_capacity::{ReservedVec, bytes, has_headroom},
    native_relational_matches::{Checked, Origin},
};
use vortex::array::ArrayRef;

// A group ordinal indexes a native allocation, so neither can name a group.
const UNSEEN: usize = usize::MAX;
const PENDING: usize = usize::MAX - 1;

/// Scope is one immutable probe batch, even when the join flushes repeatedly.
/// No reference to a source allocation survives that batch.
pub(in crate::local_primitives) struct ProbeGroups<'a> {
    group_fields: &'a [Origin],
    slots: ReservedVec<usize>,
}

impl<'a> ProbeGroups<'a> {
    pub(in crate::local_primitives) fn try_new(
        group_fields: &'a [Origin],
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        context.check_cancelled()?;
        // Allow for both the directory and a complete set of first matches.
        if rows == 0 || !has_headroom(context.memory(), bytes::<[usize; 2]>(rows)?) {
            return Ok(None);
        }
        let Some(mut slots) = ReservedVec::try_with_capacity(context.memory(), rows)? else {
            return Ok(None);
        };
        slots.values.resize(rows, UNSEEN);
        Ok(Some(Self {
            group_fields,
            slots,
        }))
    }

    pub(in crate::local_primitives) fn consume(
        &mut self,
        aggregate: &mut Aggregate<'_>,
        checked: Checked<'_>,
        measures: &ArrayRef,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        context.check_cancelled()?;
        let probes = checked.frame().source_rows(0)?;
        if probes.len() != measures.len() {
            return Err(failed("group references changed match cardinality"));
        }
        let mut first = ReservedVec::with_capacity(
            context.memory(),
            probes.len().min(self.slots.values.len()),
        )?;
        for (position, &probe) in probes.iter().enumerate() {
            if position.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let slot = self
                .slots
                .values
                .get_mut(probe)
                .ok_or_else(|| failed("group probe exceeds its input batch"))?;
            if *slot == UNSEEN {
                first.values.push(position);
                *slot = PENDING;
            }
        }
        // Register in encounter order after the original measure expressions.
        // This is still the ordinary group table, so identical representatives
        // across sources, batches or ranges merge under the full equality.
        if !first.values.is_empty() {
            let GroupOrdinals::Grouped(groups) =
                checked.with_selected_keys(&first.values, self.group_fields, context, |input| {
                    aggregate.intern_matches(input, dtype, context, batch_rows)
                })?
            else {
                return Err(failed("probe group requires a grouped aggregate"));
            };
            if groups.values.len() != first.values.len() {
                return Err(failed("representative group count changed"));
            }
            for (&position, &ordinal) in first.values.iter().zip(&groups.values) {
                self.slots.values[probes[position]] = ordinal;
            }
        }
        drop(first);
        let mut ordinals = ReservedVec::with_capacity(context.memory(), probes.len())?;
        for chunk in probes.chunks(1024) {
            context.check_cancelled()?;
            ordinals
                .values
                .extend(chunk.iter().map(|&row| self.slots.values[row]));
        }
        aggregate.consume_measures(
            measures,
            &GroupOrdinals::Grouped(ordinals),
            context,
            batch_rows,
            true,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;

    #[test]
    fn group_slots_decline_before_consumption_and_release_on_drop() {
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let keys = [
                    Origin {
                        source: 0,
                        column: 0,
                    },
                    Origin {
                        source: 0,
                        column: 1,
                    },
                ];
                let before = context.memory().snapshot().reserved_bytes;
                assert!(ProbeGroups::try_new(&keys, 1 << 17, context)?.is_none());
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
                let groups = ProbeGroups::try_new(&keys, 1024, context)?.unwrap();
                assert_eq!(
                    context.memory().snapshot().reserved_bytes,
                    before + bytes::<usize>(1024)?
                );
                drop(groups);
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

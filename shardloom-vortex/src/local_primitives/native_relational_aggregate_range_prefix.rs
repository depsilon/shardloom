//! A full key order is decided before the measures are known. Each range can
//! therefore submit only its local first K groups. A discarded key is worse
//! than K distinct keys in this range alone. Every contribution to a global
//! winner is consequently present in the ordinary state merge.
use super::{
    Aggregate, Function, NativeExecutionContext, Program, Result, SharedRef, count_weights, failed,
    native_payload::CopyPolicy,
};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_relational_order::Rows,
    native_relational_sort::gather_with_prefix,
};

impl Program {
    pub(in crate::local_primitives) fn seal_range(
        &self,
        mut state: Aggregate<'static>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<Aggregate<'static>> {
        if let Some(groups) = &mut state.groups {
            groups.release_short_groups();
        }
        state.complete_products(context)?;
        let (Some(bound), Some(groups), Some(prefix)) =
            (&mut state.key_bound, &state.groups, &self.prefix)
        else {
            return Ok(state);
        };
        if !matches!(&state.spec, SharedRef::Shared(binding) if std::sync::Arc::ptr_eq(&self.spec, binding))
        {
            return Err(failed("range completion requires the same bound aggregate"));
        }
        if batch_rows == 0 || !prefix.bounded(groups.rows()) {
            return Ok(state);
        }
        // Leave room for both sets of keys while the outgoing state is
        // being constructed. All actual pages have independent live credits.
        let Some(slots) = prefix.limit.checked_mul(self.measures.len()) else {
            return Ok(state);
        };
        if !has_headroom(context.memory(), bytes::<super::State>(slots)?) {
            return Ok(state);
        }
        let Some(winners) = bound.take_winners(groups.table(), context)? else {
            return Ok(state);
        };
        let counts = match &self.measures[..] {
            [measure] if measure.function == Function::Count => Some(state.completed_counts(0)?),
            _ => None,
        };
        let mut output = self.start(context.memory())?;
        for positions in winners.values.chunks(batch_rows) {
            context.check_cancelled()?;
            let gather = groups
                .table()
                .gather_ordered(Rows::Positions(positions), context)?;
            let keys = gather_with_prefix(
                &gather,
                &self.groups,
                CopyPolicy::ValidateValues,
                &[],
                None,
                context,
            )?;
            let retained = output
                .groups
                .as_mut()
                .ok_or_else(|| failed("range group state absent"))?;
            let before = retained.rows();
            let mapping = retained.intern_batch(keys, context, batch_rows)?;
            if retained.rows().checked_sub(before) != Some(positions.len()) {
                return Err(failed("range winners changed group identity"));
            }
            let total = retained.rows();
            output.reserve_states_for_merged(total, context)?;
            if let Some(counts) = &counts {
                output.add_count_weights(
                    &mapping.values,
                    positions.iter().map(|&group| counts.at(group)),
                    count_weights::Origin::Merge,
                    context,
                )?;
            } else {
                for (index, &source) in positions.iter().enumerate() {
                    if index.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    output.merge_group_measures(
                        &state,
                        &self.spec,
                        source,
                        mapping.values[index],
                        context,
                    )?;
                }
            }
        }
        context.check_cancelled()?;
        Ok(output)
    }
}

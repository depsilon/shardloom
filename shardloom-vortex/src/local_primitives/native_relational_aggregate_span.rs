//! Give the existing aggregate one key per nonempty list span. Measures
//! still see the complete ordered child domain, including NULL children.

use super::{Aggregate, GroupOrdinals, NativeExecutionContext, Result, failed};
use vortex::array::ArrayRef;

pub(in crate::local_primitives) struct ListSpan {
    pub(in crate::local_primitives) parent: usize,
    pub(in crate::local_primitives) first: Option<usize>,
    /// Exclusive output offset inside this bounded batch.
    pub(in crate::local_primitives) end: usize,
}

impl Aggregate<'_> {
    pub(in crate::local_primitives) fn consume_list_spans(
        &mut self,
        keys: ArrayRef,
        values: &ArrayRef,
        spans: &[ListSpan],
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        context.check_cancelled()?;
        if keys.len() != spans.len()
            || spans.is_empty()
            || spans[0].end == 0
            || spans.last().is_none_or(|span| span.end != values.len())
            || spans.windows(2).any(|pair| pair[0].end >= pair[1].end)
        {
            return Err(failed("list spans do not cover the grouped child domain"));
        }
        self.prepare_compact(values, context)?;
        let groups = self
            .groups
            .as_mut()
            .ok_or_else(|| failed("list groups are absent"))?;
        let mut ids = groups.intern_batch(keys, context, batch_rows)?;
        if ids.values.len() != spans.len() {
            return Err(failed("list parent group cardinality changed"));
        }
        // Every span contributes at least one row. Its first child is
        // never before its parent slot, so reverse expansion cannot clobber
        // a parent that we have yet to read.
        ids.reserve(values.len() - spans.len())?;
        ids.values.resize(values.len(), 0);
        for (index, span) in spans.iter().enumerate().rev() {
            let start = if index == 0 { 0 } else { spans[index - 1].end };
            let group = ids.values[index];
            ids.values[start..span.end].fill(group);
        }
        self.reserve_states(values, context)?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.list_span_parents += spans.len() as u64;
            counts.list_span_children += values.len() as u64;
        });
        self.consume_measures(
            values,
            &GroupOrdinals::Grouped(ids),
            context,
            batch_rows,
            true,
        )
    }
}

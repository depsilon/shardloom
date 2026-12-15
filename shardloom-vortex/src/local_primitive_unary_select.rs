//! Exact row selectors. Future-dependent policies retain at most one row per key.

use super::{
    BATCH_ROWS, BoundUnary, NativeBatch, NativeExecutionContext, ReservedVec, Result, UnaryOutput,
    Value, VortexDuplicateKeepPolicy as Keep, VortexQueryPrimitiveKind as Kind, failed,
    memory::KeyIndex,
    values::{KeyBuffer, OwnedRow, UnaryInput},
};

/// A pending entry identifies one touched key in the current batch.
/// The link uses the space otherwise needed for its retained payload.
enum Payload {
    Empty,
    Pending(Option<usize>),
    Owned(OwnedRow),
}

impl Payload {
    fn retained(&self) -> Option<&OwnedRow> {
        match self {
            Self::Owned(value) => Some(value),
            Self::Empty | Self::Pending(_) => None,
        }
    }
}

pub(super) enum State {
    Select(Selector),
    Tail(Tail),
    Sample(super::sample::Sample),
    Rolling(super::rolling::Rolling),
    Expression(super::expression::Expression),
    Melt(super::melt::Melt),
    Explode(super::explode::Explode),
    Pivot(super::pivot::Pivot),
}

impl State {
    pub(super) fn usage(&self) -> super::report::StateUsage {
        match self {
            Self::Select(state) => super::report::StateUsage {
                items: state
                    .keys
                    .len()
                    .saturating_add(state.identities.values.len()),
                all_input_retained: state.ordinal > 0
                    && state
                        .payloads
                        .values
                        .iter()
                        .filter(|row| row.retained().is_some())
                        .count()
                        == state.ordinal,
            },
            Self::Sample(state) => state.usage(),
            Self::Tail(state) => super::report::StateUsage {
                items: state.rows.values.len(),
                all_input_retained: state.seen > 0 && state.seen == state.rows.values.len(),
            },
            Self::Rolling(state) => state.usage(),
            Self::Expression(state) => state.usage(),
            Self::Melt(_) | Self::Explode(_) => super::report::StateUsage::default(),
            Self::Pivot(state) => state.usage(),
        }
    }
    pub(super) fn new(
        plan: &BoundUnary,
        context: &NativeExecutionContext<'_>,
        rows: Option<u64>,
        suffix_selected: bool,
    ) -> Result<Self> {
        if plan.request.kind == Kind::TailRows && !suffix_selected {
            return Ok(Self::Tail(Tail {
                rows: ReservedVec::new(context.memory())?,
                next: 0,
                seen: 0,
            }));
        }
        if plan.request.kind == Kind::SampleRows {
            return super::sample::Sample::new(plan, context, rows).map(Self::Sample);
        }
        if plan.request.kind == Kind::RollingWindowRows {
            return super::rolling::Rolling::new(plan, context, rows).map(Self::Rolling);
        }
        if plan.request.kind == Kind::ExpressionProjectRows {
            return super::expression::Expression::new(plan, context).map(Self::Expression);
        }
        if plan.request.kind == Kind::MeltRows {
            return Ok(Self::Melt(super::melt::Melt::default()));
        }
        if plan.request.kind == Kind::ExplodeRows {
            return Ok(Self::Explode(super::explode::Explode::default()));
        }
        if plan.request.kind == Kind::PivotRows {
            return super::pivot::Pivot::new(plan, context).map(Self::Pivot);
        }
        Ok(Self::Select(Selector {
            keys: KeyIndex::new(context.memory())?,
            history: ReservedVec::new(context.memory())?,
            payloads: ReservedVec::new(context.memory())?,
            ordinal: 0,
            visited: 0,
            source_rows: rows
                .map(usize::try_from)
                .transpose()
                .map_err(super::vortex_error)?,
            identities: ReservedVec::new(context.memory())?,
        }))
    }

    pub(super) fn consume(
        &mut self,
        plan: &BoundUnary,
        mut input: UnaryInput,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<bool> {
        let rows = input.batch.source_rows;
        let batch = &mut input.batch;
        match self {
            Self::Select(state) => state.consume(plan, input, context, output),
            Self::Tail(state) => state.consume(plan, batch, rows, context),
            Self::Rolling(state) => state.consume(plan, batch, rows, context, output),
            Self::Expression(state) => state.consume(plan, batch, rows, context, output),
            Self::Melt(state) => state.consume(plan, batch, rows, context, output),
            Self::Explode(state) => state.consume(plan, batch, rows, context, output),
            Self::Pivot(state) => {
                state.consume(plan, batch, rows, context)?;
                Ok(false)
            }
            Self::Sample(state) => {
                state.consume(plan, batch, rows, context, output.payload.is_some())?;
                Ok(false)
            }
        }
    }

    pub(super) fn finish(
        self,
        plan: &BoundUnary,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<usize> {
        match self {
            Self::Select(state) => state.finish(plan, context, output),
            Self::Tail(state) => state.finish(plan, context, output),
            Self::Sample(state) => state.finish(plan, context, output),
            Self::Rolling(state) => state.finish(plan, context, output),
            Self::Expression(state) => state.finish(),
            Self::Melt(state) => Ok(state.produced),
            Self::Explode(state) => Ok(state.produced),
            Self::Pivot(_) => Err(failed(
                "pivot requires its discovered schema before delivery",
            )),
        }
    }
}

/// A produced relation has no file suffix range. Retain exactly the requested
/// suffix, with each payload and vector capacity charged to the same context.
pub(super) struct Tail {
    rows: ReservedVec<OwnedRow>,
    next: usize,
    seen: usize,
}

impl Tail {
    fn consume(
        &mut self,
        plan: &BoundUnary,
        batch: &mut NativeBatch,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        let limit = plan
            .request
            .source_order_limit
            .ok_or_else(|| failed("tail limit is absent"))?;
        self.seen = self
            .seen
            .checked_add(rows)
            .ok_or_else(|| failed("tail row count overflow"))?;
        for row in 0..rows {
            if row % 256 == 0 {
                context.check_cancelled()?;
            }
            if self.rows.values.len() < limit {
                self.rows.reserve_one()?;
                self.rows
                    .values
                    .push(batch.row(&plan.output_indices, row, context)?);
            } else {
                self.rows.values[self.next] = batch.row(&plan.output_indices, row, context)?;
                self.next = (self.next + 1) % limit;
            }
        }
        Ok(false)
    }

    fn finish(
        self,
        plan: &BoundUnary,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<usize> {
        let count = self.rows.values.len();
        for start in (0..count).step_by(BATCH_ROWS) {
            context.check_cancelled()?;
            output.emit_retained(
                &plan.fields,
                (count - start).min(BATCH_ROWS),
                context,
                |row| {
                    let index = (self.next + start + row) % count;
                    Ok(&self.rows.values[index])
                },
                |column| column,
            )?;
        }
        Ok(self.seen)
    }
}

struct SelectionBuffers<'a> {
    selected: &'a mut ReservedVec<usize>,
    mask: &'a mut ReservedVec<bool>,
    output_rows: usize,
    has_payload: bool,
    defer_payload: bool,
    pending: Option<usize>,
}

pub(super) struct Selector {
    keys: KeyIndex,
    // Only future-dependent policies need ordinals. Masks and discard
    // consumers never allocate retained row slots.
    history: ReservedVec<Option<usize>>,
    payloads: ReservedVec<Payload>,
    ordinal: usize,
    visited: usize,
    source_rows: Option<usize>,
    identities: ReservedVec<usize>,
}

/// Last has one live ordinal for every group. Singleton survivors are
/// already in source order. A report needs only the pre-limit count.
fn survivor_positions(
    history: &[Option<usize>],
    groups: usize,
    keep: Keep,
    requested: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<(ReservedVec<usize>, usize)> {
    use crate::local_primitives::native_order;
    let mut retained = ReservedVec::new(context.memory())?;
    let mut count = 0;
    if keep == Keep::Last {
        count = groups;
        if requested != 0 {
            if history.len() != groups {
                return Err(failed("incomplete last-occurrence history"));
            }
            let bounded = native_order::bounded_prefix(requested, groups);
            let slots = if bounded { requested } else { groups };
            retained.reserve(slots)?;
            retained.values.extend(0..slots);
            if bounded {
                native_order::select(
                    &mut retained.values,
                    slots..groups,
                    context.cancellation(),
                    native_order::Finish::Sort,
                    |left, right| Ok(history[left].cmp(&history[right])),
                )?;
            } else {
                retained
                    .values
                    .sort_unstable_by_key(|&index| history[index]);
            }
        }
    } else {
        for (index, survivor) in history.iter().enumerate() {
            if index.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if survivor.is_some() {
                if count < requested {
                    retained.push(index)?;
                }
                count += 1;
            }
        }
    }
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.unary_retained_ordinals += retained.values.len() as u64;
    });
    retained.values.truncate(requested);
    context.check_cancelled()?;
    Ok((retained, count))
}

impl Selector {
    // A survivor has one ordinal. AllDuplicates removes the survivor on
    // the first repetition and never needs to count later occurrences.
    fn update_history(&mut self, index: usize, first: bool, keep: Keep) -> Result<()> {
        if first {
            self.history.push(Some(self.ordinal))?;
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.unary_history_entries += 1;
            });
        } else {
            let survivor = self
                .history
                .values
                .get_mut(index)
                .ok_or_else(|| failed("unary key identity exceeds its group domain"))?;
            if survivor.is_some() {
                *survivor = (keep == Keep::Last).then_some(self.ordinal);
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|counts| {
                    counts.unary_history_updates += 1;
                });
            }
        }
        Ok(())
    }

    fn record_observed_row(
        &mut self,
        plan: &BoundUnary,
        batch: &mut NativeBatch,
        row: usize,
        (index, first): (usize, bool),
        context: &NativeExecutionContext<'_>,
        buffers: &mut SelectionBuffers<'_>,
    ) -> Result<bool> {
        let kind = plan.request.kind;
        let keep = plan.request.duplicate_keep;
        let limit = plan.request.source_order_limit.unwrap_or(usize::MAX);
        if kind == Kind::DistinctRows || (kind == Kind::DropDuplicateRows && keep == Keep::First) {
            // A future occurrence cannot change this row or its position.
            if first
                && buffers
                    .output_rows
                    .saturating_add(buffers.selected.values.len())
                    < limit
            {
                buffers.selected.push(row)?;
            }
            return Ok(buffers
                .output_rows
                .saturating_add(buffers.selected.values.len())
                >= limit);
        }
        if kind == Kind::DuplicateMaskRows && keep == Keep::First {
            buffers.mask.push(!first)?;
            return Ok(buffers
                .output_rows
                .saturating_add(buffers.mask.values.len())
                >= limit);
        }

        // Reports still observe every key. A mask has one row per input,
        // and Last returns one row per group. Only singleton counts can
        // change when we see a key again.
        if buffers.has_payload || (kind == Kind::DropDuplicateRows && keep == Keep::AllDuplicates) {
            self.update_history(index, first, keep)?;
        }
        match kind {
            Kind::DropDuplicateRows if buffers.has_payload => {
                if first {
                    self.payloads.push(Payload::Empty)?;
                }
                let payload = &mut self.payloads.values[index];
                if !matches!(payload, Payload::Pending(_)) {
                    if keep == Keep::Last || first {
                        *payload = if buffers.defer_payload {
                            Payload::Pending(buffers.pending.replace(index))
                        } else {
                            Payload::Owned(batch.row(&plan.output_indices, row, context)?)
                        };
                    } else if matches!(payload, Payload::Owned(_)) {
                        *payload = Payload::Empty;
                    }
                }
            }
            Kind::DropDuplicateRows => {}
            Kind::DuplicateMaskRows => {
                if buffers.has_payload && self.identities.values.len() < limit {
                    self.identities.push(index)?;
                }
            }
            _ => return Err(failed("row selector kind is not admitted")),
        }
        self.ordinal = self
            .ordinal
            .checked_add(1)
            .ok_or_else(|| failed("row ordinal overflow"))?;
        Ok(false)
    }

    fn consume(
        &mut self,
        plan: &BoundUnary,
        mut input: UnaryInput,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<bool> {
        let rows = input.batch.source_rows;
        let kind = plan.request.kind;
        self.visited = self
            .visited
            .checked_add(rows)
            .ok_or_else(|| failed("visited row count overflow"))?;
        if kind == Kind::TailRows {
            output.emit_selected(plan, &mut input.batch, rows, context, |row| row)?;
            return Ok(false);
        }
        let mut selected = ReservedVec::new(context.memory())?;
        let mut mask = ReservedVec::new(context.memory())?;
        let mut buffers = SelectionBuffers {
            selected: &mut selected,
            mask: &mut mask,
            output_rows: output.rows,
            has_payload: output.payload.is_some(),
            defer_payload: false,
            pending: None,
        };
        let start = self.ordinal;
        let complete = input.with_key_cache(context, |batch, mut cache| {
            // With no residual, ordinal differences are source positions.
            // Delay only infallible payloads when repeated keys warrant it.
            buffers.defer_payload = cache.is_some()
                && buffers.has_payload
                && kind == Kind::DropDuplicateRows
                && plan.request.duplicate_keep != Keep::First
                && plan.predicate.is_none()
                && batch.resident_integers(&plan.output_indices);
            let mut key_buffer = KeyBuffer::default();
            for row in 0..rows {
                if row % 256 == 0 {
                    context.check_cancelled()?;
                }
                if let Some(predicate) = &plan.predicate
                    && !predicate.matches_with(&mut |column| batch.stat(column, row))?
                {
                    continue;
                }
                let probe = cache
                    .as_ref()
                    .map(|cache| cache.probe(row))
                    .transpose()?
                    .flatten();
                let observed = if let Some(hit) = probe
                    && let Some(index) = hit.group()
                {
                    if index >= self.keys.len() {
                        return Err(failed("unary key identity exceeds its group domain"));
                    }
                    (index, false)
                } else {
                    let key = batch.key(plan.key_indices(), row, &mut key_buffer)?;
                    let exact = self.keys.observe(key, context.memory())?;
                    if let (Some(cache), Some(probe)) = (&mut cache, probe) {
                        cache.insert(probe, exact.0);
                    }
                    exact
                };
                if self.record_observed_row(plan, batch, row, observed, context, &mut buffers)? {
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        // Drain before releasing the source. A repeated key updates only
        // the survivor and cannot add another link.
        while let Some(index) = buffers.pending {
            context.check_cancelled()?;
            let payload = &mut self.payloads.values[index];
            let Payload::Pending(next) = *payload else {
                return Err(failed("pending unary payload lost its source position"));
            };
            buffers.pending = next;
            *payload = if let Some(ordinal) = self.history.values[index] {
                let row = ordinal
                    .checked_sub(start)
                    .filter(|&row| row < rows)
                    .ok_or_else(|| failed("pending unary payload exceeds its source batch"))?;
                Payload::Owned(input.batch.row(&plan.output_indices, row, context)?)
            } else {
                Payload::Empty
            };
        }
        if kind == Kind::DuplicateMaskRows {
            output.emit(mask.values.len(), |row, _| {
                Ok(Value::Bool(mask.values[row]))
            })?;
        } else {
            output.emit_selected(
                plan,
                &mut input.batch,
                selected.values.len(),
                context,
                |row| selected.values[row],
            )?;
        }
        Ok(complete)
    }

    fn finish(
        self,
        plan: &BoundUnary,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<usize> {
        let keep = plan.request.duplicate_keep;
        let limit = plan.request.source_order_limit.unwrap_or(usize::MAX);
        let groups = self.keys.len();
        drop(self.keys);
        match plan.request.kind {
            Kind::DistinctRows => Ok(groups),
            Kind::TailRows => self
                .source_rows
                .ok_or_else(|| failed("file tail source count is absent")),
            Kind::DuplicateMaskRows => {
                if keep != Keep::First && output.payload.is_none() {
                    output.account_rows(self.ordinal.min(limit))?;
                }
                // Identities are a contiguous prefix of accepted rows.
                for (chunk, batch) in self.identities.values.chunks(BATCH_ROWS).enumerate() {
                    context.check_cancelled()?;
                    output.emit(batch.len(), |row, _| {
                        let survivor = self.history.values[batch[row]];
                        Ok(Value::Bool(if keep == Keep::Last {
                            survivor != Some(chunk * BATCH_ROWS + row)
                        } else {
                            survivor.is_none()
                        }))
                    })?;
                }
                Ok(self.visited)
            }
            Kind::DropDuplicateRows if keep == Keep::First => Ok(groups),
            Kind::DropDuplicateRows => {
                let requested = if output.payload.is_some() { limit } else { 0 };
                let (retained, pre_limit) =
                    survivor_positions(&self.history.values, groups, keep, requested, context)?;
                drop(self.history);
                if output.payload.is_none() {
                    output.account_rows(pre_limit.min(limit))?;
                }
                for batch in retained.values.chunks(BATCH_ROWS) {
                    context.check_cancelled()?;
                    output.emit_retained(
                        &plan.fields,
                        batch.len(),
                        context,
                        |row| {
                            self.payloads.values[batch[row]]
                                .retained()
                                .ok_or_else(|| failed("selected retained row is absent"))
                        },
                        |column| column,
                    )?;
                }
                Ok(pre_limit)
            }
            _ => Err(failed("selector finalization is not admitted")),
        }
    }
}

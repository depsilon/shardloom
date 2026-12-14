//! Exact row selectors. Future-dependent policies retain at most one row per key.

use super::{
    BATCH_ROWS, BoundUnary, NativeBatch, NativeExecutionContext, ReservedVec, Result, UnaryOutput,
    Value, VortexDuplicateKeepPolicy as Keep, VortexQueryPrimitiveKind as Kind, failed,
    memory::KeyIndex, values::OwnedRow,
};
use shardloom_exec::live_memory::{Budgeted, LiveMemoryPool, MemoryLease};

struct Entry {
    first: usize,
    last: usize,
    count: usize,
    row: Option<OwnedRow>,
    _key: MemoryLease,
}

struct Keys {
    // Drop key strings before their payload credits in the entries.
    index: KeyIndex,
    entries: ReservedVec<Entry>,
}

impl Keys {
    fn new(memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            index: KeyIndex::new(memory)?,
            entries: ReservedVec::new(memory)?,
        })
    }

    fn repeat(&mut self, index: usize, ordinal: usize) -> Result<(usize, bool)> {
        let entry = self
            .entries
            .values
            .get_mut(index)
            .ok_or_else(|| failed("unary key identity exceeds its group domain"))?;
        entry.last = ordinal;
        entry.count = entry
            .count
            .checked_add(1)
            .ok_or_else(|| failed("key count overflow"))?;
        Ok((index, false))
    }

    fn observe(&mut self, key: Budgeted<String>, ordinal: usize) -> Result<(usize, bool)> {
        if let Some(&index) = self.index.values.get(key.value()) {
            return self.repeat(index, ordinal);
        }
        self.index.reserve_one()?;
        self.entries.reserve_one()?;
        let index = self.entries.values.len();
        let (key, lease) = key.into_parts();
        self.index.values.insert(key, index);
        self.entries.values.push(Entry {
            first: ordinal,
            last: ordinal,
            count: 1,
            row: None,
            _key: lease,
        });
        Ok((index, true))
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
                    .entries
                    .values
                    .len()
                    .saturating_add(state.identities.values.len()),
                all_input_retained: state.ordinal > 0
                    && state
                        .keys
                        .entries
                        .values
                        .iter()
                        .filter(|entry| entry.row.is_some())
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
            keys: Keys::new(context.memory())?,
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
        batch: &mut NativeBatch,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<bool> {
        match self {
            Self::Select(state) => state.consume(plan, batch, rows, context, output),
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

    pub(super) fn consume_precomputed_keys(
        &mut self,
        plan: &BoundUnary,
        batch: &mut NativeBatch,
        rows: usize,
        keys: ReservedVec<Budgeted<String>>,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<bool> {
        match self {
            Self::Select(state) => {
                state.consume_with_keys(plan, batch, rows, Some(keys), context, output)
            }
            _ => Err(failed("precomputed keys require a selector unary state")),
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
}

pub(super) struct Selector {
    keys: Keys,
    ordinal: usize,
    visited: usize,
    source_rows: Option<usize>,
    identities: ReservedVec<(usize, usize)>,
}

impl Selector {
    fn consume(
        &mut self,
        plan: &BoundUnary,
        batch: &mut NativeBatch,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<bool> {
        self.consume_with_keys(plan, batch, rows, None, context, output)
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
        let mut complete = false;
        match kind {
            Kind::DistinctRows => {
                if first {
                    buffers.selected.push(row)?;
                }
                if buffers
                    .output_rows
                    .saturating_add(buffers.selected.values.len())
                    >= limit
                {
                    complete = true;
                }
            }
            Kind::DropDuplicateRows => match keep {
                Keep::First => {
                    if first
                        && buffers
                            .output_rows
                            .saturating_add(buffers.selected.values.len())
                            < limit
                    {
                        buffers.selected.push(row)?;
                    }
                    // Later rows cannot change the first selected occurrence.
                    complete = buffers
                        .output_rows
                        .saturating_add(buffers.selected.values.len())
                        >= limit;
                }
                Keep::Last => {
                    if buffers.has_payload {
                        self.keys.entries.values[index].row =
                            Some(batch.row(&plan.output_indices, row, context)?);
                    }
                }
                Keep::AllDuplicates => {
                    if first && buffers.has_payload {
                        self.keys.entries.values[index].row =
                            Some(batch.row(&plan.output_indices, row, context)?);
                    } else {
                        self.keys.entries.values[index].row = None;
                    }
                }
            },
            Kind::DuplicateMaskRows if keep == Keep::First => {
                buffers.mask.push(!first)?;
                if buffers
                    .output_rows
                    .saturating_add(buffers.mask.values.len())
                    >= limit
                {
                    complete = true;
                }
            }
            Kind::DuplicateMaskRows => {
                if self.identities.values.len() < limit {
                    self.identities.push((self.ordinal, index))?;
                }
            }
            _ => return Err(failed("row selector kind is not admitted")),
        }
        self.ordinal = self
            .ordinal
            .checked_add(1)
            .ok_or_else(|| failed("row ordinal overflow"))?;
        Ok(complete)
    }

    fn consume_with_keys(
        &mut self,
        plan: &BoundUnary,
        batch: &mut NativeBatch,
        rows: usize,
        precomputed_keys: Option<ReservedVec<Budgeted<String>>>,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<bool> {
        let kind = plan.request.kind;
        if let Some(keys) = &precomputed_keys {
            if plan.predicate.is_some() {
                return Err(failed(
                    "precomputed unary keys cannot bypass residual predicates",
                ));
            }
            if keys.values.len() != rows {
                return Err(failed("precomputed unary key count mismatched chunk rows"));
            }
        }
        self.visited = self
            .visited
            .checked_add(rows)
            .ok_or_else(|| failed("visited row count overflow"))?;
        if kind == Kind::TailRows {
            output.emit_selected(plan, batch, rows, context, |row| row)?;
            return Ok(false);
        }
        // Keep predicates and prefix limits ahead of every key read. Parallel
        // extraction already owns exact keys and has nothing to re-evaluate.
        let reuse = (precomputed_keys.is_none()
            && plan.predicate.is_none()
            && plan.request.source_order_limit.is_none())
        .then_some(plan.key_indices.as_slice());
        let mut precomputed = precomputed_keys.map(|keys| {
            let (values, lease) = keys.into_parts();
            (values.into_iter(), lease)
        });
        let mut selected = ReservedVec::new(context.memory())?;
        let mut mask = ReservedVec::new(context.memory())?;
        let mut buffers = SelectionBuffers {
            selected: &mut selected,
            mask: &mut mask,
            output_rows: output.rows,
            has_payload: output.payload.is_some(),
        };
        let complete = batch.with_key_cache(reuse, rows, context, |batch, mut cache| {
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
                    #[cfg(all(test, debug_assertions))]
                    crate::local_primitives::native_relational_observation::record(|counts| {
                        counts.key_cache_hits += 1;
                    });
                    self.keys.repeat(index, self.ordinal)?
                } else {
                    let key = if let Some((keys, _)) = precomputed.as_mut() {
                        keys.next().ok_or_else(|| {
                            failed("precomputed unary key iterator exhausted early")
                        })?
                    } else {
                        batch.key(&plan.key_indices, row)?
                    };
                    let exact = self.keys.observe(key, self.ordinal)?;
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
        if kind == Kind::DuplicateMaskRows {
            output.emit(mask.values.len(), |row, _| {
                Ok(Value::Bool(mask.values[row]))
            })?;
        } else {
            output.emit_selected(plan, batch, selected.values.len(), context, |row| {
                selected.values[row]
            })?;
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
        match plan.request.kind {
            Kind::DistinctRows => Ok(self.keys.entries.values.len()),
            Kind::TailRows => self
                .source_rows
                .ok_or_else(|| failed("file tail source count is absent")),
            Kind::DuplicateMaskRows => {
                for batch in self.identities.values.chunks(BATCH_ROWS) {
                    context.check_cancelled()?;
                    output.emit(batch.len(), |row, _| {
                        let (ordinal, index) = batch[row];
                        let entry = &self.keys.entries.values[index];
                        Ok(Value::Bool(if keep == Keep::Last {
                            entry.last != ordinal
                        } else {
                            entry.count > 1
                        }))
                    })?;
                }
                Ok(self.visited)
            }
            Kind::DropDuplicateRows if keep == Keep::First => Ok(self.keys.entries.values.len()),
            Kind::DropDuplicateRows => {
                let mut retained = ReservedVec::new(context.memory())?;
                for (index, entry) in self.keys.entries.values.iter().enumerate() {
                    if keep != Keep::AllDuplicates || entry.count == 1 {
                        retained.push(index)?;
                    }
                }
                retained.values.sort_unstable_by_key(|&index| {
                    let entry = &self.keys.entries.values[index];
                    if keep == Keep::Last {
                        entry.last
                    } else {
                        entry.first
                    }
                });
                let pre_limit = retained.values.len();
                for batch in retained.values[..pre_limit.min(limit)].chunks(BATCH_ROWS) {
                    context.check_cancelled()?;
                    output.emit_retained(
                        &plan.fields,
                        batch.len(),
                        context,
                        |row| {
                            self.keys.entries.values[batch[row]]
                                .row
                                .as_ref()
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

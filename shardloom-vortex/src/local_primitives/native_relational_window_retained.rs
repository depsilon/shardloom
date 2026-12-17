//! Retain the bounded winners in the original value storage. A completed
//! window row lends one slot to the heap until a better row replaces it.
use super::{
    ArrayRef, NativeExecutionContext, ReservedVec, Result, Values, Window, failed, frame,
    native_relational_order::{CompletedKey, CompletedPrefix, Ordinals, Rows},
    result_batch, vortex_error,
};
use crate::local_primitives::{native_order, native_relational_batch::Table};
use shardloom_core::FloatPolicy;

#[derive(Clone, Copy)]
struct Position {
    row: usize,
    slot: usize,
}

enum Invalid {
    Integer(u64),
    Float(f64),
}

#[derive(Default)]
struct Deferred(Option<(usize, Invalid)>);

impl Deferred {
    // This buffer sees one final write per row. The owning projection
    // checks conversions in source order after frame evaluation succeeds.
    fn observe(&mut self, row: usize, value: &frame::Value) {
        let invalid = match value {
            frame::Value::Integer(n) if i64::try_from(*n).is_err() => Invalid::Integer(*n),
            frame::Value::Float(Some(n)) if !n.is_finite() => Invalid::Float(*n),
            _ => return,
        };
        if self.0.as_ref().is_none_or(|(first, _)| row < *first) {
            self.0 = Some((row, invalid));
        }
    }

    fn check(self) -> Result<()> {
        match self.0 {
            Some((_, Invalid::Integer(n))) => i64::try_from(n).map(|_| ()).map_err(vortex_error),
            Some((_, Invalid::Float(n))) => {
                result_batch::validate_numeric_output(n, FloatPolicy::Strict)
            }
            None => Ok(()),
        }
    }
}

// Compare the peak heap, both publication maps, bound keys and
// value storage against the ordinary numeric buffer alone. Nullable
// validity only shrinks. Keep the ordinary owner if credit could grow.
fn reduces_storage(rows: usize, limit: usize, keys: usize) -> Result<bool> {
    let retained = ReservedVec::<u64>::initial_capacity(limit + 1)?;
    let saved = rows
        .saturating_sub(retained)
        .saturating_mul(size_of::<u64>());
    let extra = (size_of::<Position>() + 2 * size_of::<usize>())
        .saturating_mul(limit)
        .saturating_add(keys.saturating_mul(size_of::<CompletedKey<()>>()));
    Ok(extra < saved)
}

struct Retained<'a> {
    input: &'a Table,
    prefix: &'a CompletedPrefix,
    keys: ReservedVec<CompletedKey<()>>,
    heap: ReservedVec<Position>,
    rows: ReservedVec<usize>,
    slots: ReservedVec<usize>,
    free: usize,
    writes: usize,
    #[cfg(all(test, debug_assertions))]
    rejected: u64,
    deferred: Deferred,
}

impl<'a> Retained<'a> {
    fn admit(window: &'a Window<'_>, context: &NativeExecutionContext<'_>) -> Result<Option<Self>> {
        let spec = window.spec;
        let Some(prefix) = spec
            .prefix
            .as_ref()
            .filter(|p| p.bounded(window.table.rows()))
        else {
            return Ok(None);
        };
        // Companion recovery can overwrite a previously written slot. Only
        // admit the single primary whose producer covers each ordinal once.
        if spec.functions.len() != 1
            || spec.groups.len() != 1
            || spec.groups[0].functions != [0]
            || spec.fills[0].is_some()
            || context.float_policy() != FloatPolicy::Strict
            || !spec.admits_window_prefix()
            || !reduces_storage(window.table.rows(), prefix.limit, prefix.order.values.len())?
        {
            return Ok(None);
        }
        let memory = context.memory();
        let width = spec.columns.len();
        // Ask the original output layout before allocating any row storage.
        let layout = Values::new(&spec.functions[0], spec.frames[0].as_ref(), 0, memory)?;
        if !layout.can_publish_all(&spec.fields[width].1) {
            return Ok(None);
        }
        let Some(mut keys) = ReservedVec::try_with_capacity(memory, prefix.order.values.len())?
        else {
            return Ok(None);
        };
        let Some(heap) = ReservedVec::try_with_capacity(memory, prefix.limit)? else {
            return Ok(None);
        };
        let Some(rows) = ReservedVec::try_with_capacity(memory, prefix.limit)? else {
            return Ok(None);
        };
        let Some(slots) = ReservedVec::try_with_capacity(memory, prefix.limit)? else {
            return Ok(None);
        };
        for column in &prefix.order.values {
            keys.values.push(spec.completed_key(column.slot, |_| ())?);
        }
        Ok(Some(Self {
            input: &window.table,
            prefix,
            keys,
            heap,
            rows,
            slots,
            free: 0,
            writes: 0,
            #[cfg(all(test, debug_assertions))]
            rejected: 0,
            deferred: Deferred::default(),
        }))
    }

    fn write(&mut self, values: &mut Values, row: usize, value: frame::Value) -> Result<()> {
        let position = Position {
            row,
            slot: self.free,
        };
        self.deferred.observe(row, &value);
        self.writes += 1;
        if self.heap.values.len() == self.prefix.limit
            && matches!(self.keys.values.first(), Some(CompletedKey::Value(())))
            && values.rejects(
                &self.prefix.order.values[0],
                &value,
                self.heap.values[0].slot,
            )?
        {
            #[cfg(all(test, debug_assertions))]
            {
                self.rejected += 1;
            }
            return Ok(());
        }
        values.set_frame(position.slot, value)?;
        let loser = native_order::offer(
            &mut self.heap.values,
            self.prefix.limit,
            position,
            |a, b| {
                self.prefix.compare(
                    &self.keys.values,
                    a.row,
                    b.row,
                    |key, column| {
                        self.input
                            .pair(a.row, b.row)?
                            .ordered(key, column.descending, column.nulls)
                    },
                    |(), column| values.ordered(column, a.slot, b.slot),
                )
            },
        )?;
        self.free = loser.map_or(self.heap.values.len(), |old| old.slot);
        Ok(())
    }

    fn finish(
        mut self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(Ordinals<'static>, Ordinals<'static>)> {
        context.check_cancelled()?;
        if self.writes != self.input.rows() || self.heap.values.len() != self.prefix.limit {
            return Err(failed("bounded window result did not cover the input"));
        }
        self.deferred.check()?;
        // The outer sort still owns final ordering and pagination.
        self.heap.values.sort_unstable_by_key(|p| p.row);
        for position in self.heap.values {
            self.rows.values.push(position.row);
            self.slots.values.push(position.slot);
        }
        context.check_cancelled()?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.window_rank_candidates += self.writes as u64;
            counts.window_rank_skipped_writes += self.rejected;
            counts.window_rank_value_slots += (self.prefix.limit + 1) as u64;
        });
        Ok((
            Ordinals::Permutation(self.rows),
            Ordinals::Permutation(self.slots),
        ))
    }
}

pub(in crate::local_primitives::native_relational_window) struct Writer<'a> {
    columns: ReservedVec<Values>,
    retained: Option<Retained<'a>>,
}

/// Only winners and the first failure escape a complete partition range.
pub(in crate::local_primitives::native_relational_window) struct Partial {
    values: super::Nullable<f64>,
    heap: ReservedVec<Position>,
    writes: usize,
    deferred: Deferred,
    #[cfg(all(test, debug_assertions))]
    rejected: u64,
}

impl<'a> Writer<'a> {
    pub(in crate::local_primitives::native_relational_window) fn new(
        window: &'a Window<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Self::allocate(window, context, false)
    }

    pub(in crate::local_primitives::native_relational_window) fn worker(
        window: &'a Window<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Self::allocate(window, context, true)
    }

    fn allocate(
        window: &'a Window<'_>,
        context: &NativeExecutionContext<'_>,
        bounded: bool,
    ) -> Result<Self> {
        let mut columns = ReservedVec::new(context.memory())?;
        columns.reserve(window.spec.functions.len())?;
        let retained = Retained::admit(window, context)?;
        if bounded && retained.is_none() {
            return Err(failed("window range lost its admitted result bound"));
        }
        let rows = retained
            .as_ref()
            .map_or(window.table.rows(), |r| r.prefix.limit + 1);
        for (index, function) in window.spec.functions.iter().enumerate() {
            columns.values.push(Values::new(
                function,
                window.spec.frames[index].as_ref(),
                rows,
                context.memory(),
            )?);
        }
        Ok(Self { columns, retained })
    }

    pub(in crate::local_primitives::native_relational_window) fn range_limit(
        &self,
    ) -> Option<usize> {
        if !matches!(&self.columns.values[..], [Values::NullableFraction { .. }]) {
            return None;
        }
        Some(self.retained.as_ref()?.prefix.limit)
    }

    pub(in crate::local_primitives::native_relational_window) fn partial(
        mut self,
        rows: usize,
    ) -> Result<Partial> {
        let Some(retained) = self.retained else {
            return Err(failed("window range lacks a bounded writer"));
        };
        if retained.writes != rows || retained.heap.values.len() != rows.min(retained.prefix.limit)
        {
            return Err(failed("window range did not cover its partitions"));
        }
        let Some(Values::NullableFraction { values, .. }) = self.columns.values.pop() else {
            return Err(failed("window range requires nullable numeric results"));
        };
        Ok(Partial {
            values,
            heap: retained.heap,
            writes: retained.writes,
            deferred: retained.deferred,
            #[cfg(all(test, debug_assertions))]
            rejected: retained.rejected,
        })
    }

    pub(in crate::local_primitives::native_relational_window) fn merge(
        &mut self,
        partial: Partial,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let Some(retained) = self.retained.as_mut() else {
            return Err(failed("window merge requires a bounded writer"));
        };
        // Every non-winner already has a full prefix ahead of it. Keep
        // its coverage and validation, even when the row itself is gone.
        retained.writes += partial.writes - partial.heap.values.len();
        if let Some((row, error)) = partial.deferred.0
            && retained
                .deferred
                .0
                .as_ref()
                .is_none_or(|(first, _)| row < *first)
        {
            retained.deferred.0 = Some((row, error));
        }
        #[cfg(all(test, debug_assertions))]
        {
            retained.rejected += partial.rejected;
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.window_rank_value_slots += (retained.prefix.limit + 1) as u64;
            });
        }
        for position in partial.heap.values {
            context.check_cancelled()?;
            let value = frame::Value::Float(partial.values.get(position.slot));
            retained.write(&mut self.columns.values[0], position.row, value)?;
        }
        Ok(())
    }

    pub(in crate::local_primitives::native_relational_window) fn set_frame(
        &mut self,
        index: usize,
        row: usize,
        value: frame::Value,
    ) -> Result<()> {
        let column = &mut self.columns.values[index];
        match &mut self.retained {
            Some(retained) => retained.write(column, row, value),
            None => column.set_frame(row, value),
        }
    }

    pub(in crate::local_primitives::native_relational_window) fn publish(
        self,
        window: &Window<'_>,
        batch_rows: usize,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let (selected, positions) = if let Some(retained) = self.retained {
            let (rows, slots) = retained.finish(context)?;
            (Some(rows), Some(slots))
        } else {
            (window.select_output(&self.columns.values, context)?, None)
        };
        let rows = selected
            .as_ref()
            .map_or_else(|| Rows::all(window.table.rows()), Ordinals::rows);
        let slots = positions.as_ref().map_or(rows, Ordinals::rows);
        for start in (0..rows.len()).step_by(batch_rows) {
            context.check_cancelled()?;
            let end = rows.len().min(start.saturating_add(batch_rows));
            consume(window.output(
                rows.slice(start..end),
                slots.slice(start..end),
                &self.columns.values,
                context,
            )?)?;
            context.check_cancelled()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_window_counts_both_maps_the_minimum_grant_and_order_keys() {
        assert!(!reduces_storage(8, 1, 1).unwrap());
        assert!(!reduces_storage(1024, 31, usize::MAX).unwrap());
        assert!(reduces_storage(1024, 31, 2).unwrap());
        #[cfg(target_pointer_width = "64")]
        assert!(!reduces_storage(1024, 256, 1).unwrap());
    }

    #[test]
    fn retained_window_validation_keeps_the_first_invalid_source_row() {
        let integer = frame::Value::Integer(u64::MAX);
        let float = frame::Value::Float(Some(f64::INFINITY));
        for (first, last, expected) in [
            (
                &integer,
                &float,
                i64::try_from(u64::MAX).map_err(vortex_error).unwrap_err(),
            ),
            (
                &float,
                &integer,
                result_batch::validate_numeric_output(f64::INFINITY, FloatPolicy::Strict)
                    .unwrap_err(),
            ),
        ] {
            let mut errors = Deferred::default();
            errors.observe(91, last);
            errors.observe(13, first);
            errors.observe(19, last);
            errors.observe(0, &frame::Value::Float(None));
            assert_eq!(
                errors.check().unwrap_err().to_string(),
                expected.to_string()
            );
        }
        let mut valid = Deferred::default();
        for (row, value) in [
            frame::Value::Count(u64::MAX),
            frame::Value::Integer(i64::MAX as u64),
            frame::Value::Float(None),
            frame::Value::Float(Some(-0.0)),
        ]
        .iter()
        .enumerate()
        {
            valid.observe(row, value);
        }
        valid.check().unwrap();
    }
}

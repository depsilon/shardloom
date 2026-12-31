//! One first-occurrence index for signed join summaries. A plain
//! existence test pays only for the key. An ordered test adds its two
//! extrema at that same ordinal. Grouped COUNT adds a frequency instead.
//! None retains a producer's buffers.

use super::super::{
    native_relational_index::UniqueMarks,
    native_relational_keys::{Cell, KeyColumn, ordinal, signed_key_hash},
    native_relational_probe_filter::BuildKeys,
};
use super::{
    ArrayRef, Batch, DType, JoinKeys, LiveMemoryPool, NativeExecutionContext, ReservedVec, Result,
    RowIndex, Sequence, Spec, failed,
};

#[derive(Clone, Copy)]
struct Entry<T> {
    key: i64,
    value: T,
}

enum Build {
    Ordered(Sequence),
    Direct { low: i64, high: i64 },
    Hashed,
}

pub(super) struct Witnesses<T> {
    build: Build,
    entries: ReservedVec<Entry<T>>,
}

pub(super) fn signed(dtype: &DType) -> bool {
    matches!(dtype, DType::Primitive(p, _) if p.is_signed_int())
}

// Bind original-width integer buffers once per page. A changed physical
// type must retain the ordinary exact conversion (including float policy).
pub(super) fn signed_values(key: &KeyColumn) -> impl Fn(usize) -> Result<Option<i64>> + '_ {
    let column = match key {
        KeyColumn::Numeric(owner) if owner.is_integer() => Some(owner.bind_column()),
        _ => None,
    };
    move |row| match column {
        Some(column) => Ok(ordinal(column, row)?.and_then(|value| i64::try_from(value).ok())),
        None => key.exact_i64(row),
    }
}

impl Spec {
    pub(super) fn signed_existence(&self, left: &[(String, DType)]) -> bool {
        let ([probe], [build], [(name, dtype)]) = (
            self.left_keys.as_slice(),
            self.right_keys.as_slice(),
            self.right_key_fields.as_slice(),
        ) else {
            return false;
        };
        self.short_circuit()
            && self.asof.is_none()
            && !self.needs_build_columns()
            && name == build
            && signed(dtype)
            && left.iter().any(|(n, t)| n == probe && signed(t))
    }
}

impl<T: Copy> Witnesses<T> {
    pub(super) fn new(memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            entries: ReservedVec::new(memory)?,
            build: Build::Ordered(Sequence::default()),
        })
    }

    pub(super) fn len(&self) -> usize {
        self.entries.values.len()
    }

    pub(super) fn prepare(
        &mut self,
        index: &mut RowIndex,
        key: &KeyColumn,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if self.len() == 0 {
            index.admit_build_slots(key, context.cancellation())?;
            if index.has_build_slots() {
                self.build = Build::Direct {
                    low: i64::MAX,
                    high: i64::MIN,
                };
            }
        }
        Ok(())
    }

    fn index_prefix(
        &mut self,
        index: &mut RowIndex,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        // The prefix contains one entry per non-null key in encounter
        // order. Replaying keys cannot change their payload or logical ordinal.
        for (position, entry) in self.entries.values.iter().enumerate() {
            if position.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let insert = index.prepare_insert(
                signed_key_hash(entry.key),
                context.cancellation(),
                |prior| Ok(self.entries.values[prior].key == entry.key),
            )?;
            if insert.insert_unique(position, |_| Ok(()))? != (position, true) {
                return Err(failed("join summary keys changed before hashing"));
            }
            index.remember_build_entry(entry.key, position);
        }
        self.build = Build::Hashed;
        Ok(())
    }

    pub(super) fn mark(&self, context: &NativeExecutionContext<'_>) -> Result<Option<UniqueMarks>> {
        match &self.build {
            Build::Ordered(sequence) => {
                sequence.mark_unique(self.entries.values.iter().map(|entry| entry.key), context)
            }
            _ => Ok(None),
        }
    }

    pub(super) fn finish(
        &mut self,
        index: &mut RowIndex,
        pages: Option<ReservedVec<UniqueMarks>>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<JoinKeys> {
        // Only a still-ordered, complete directory can use local marks.
        // Release all optional pages before the required index grant.
        if let (Build::Ordered(sequence), Some(pages)) = (&self.build, pages)
            && let Some(keys) = sequence.combine_unique(&pages.values, context)?
        {
            return Ok(keys);
        }
        match &self.build {
            Build::Ordered(sequence) => {
                if let Some(keys) = sequence
                    .completed_unique(self.entries.values.iter().map(|entry| entry.key), context)?
                {
                    return Ok(keys);
                }
                self.index_prefix(index, context)?;
            }
            Build::Direct { low, high } => {
                if let Some(keys) = index.take_summary_keys(self.len(), (*low, *high))? {
                    return Ok(keys);
                }
                self.index_prefix(index, context)?;
            }
            Build::Hashed => {}
        }
        // Repeated keys can invert the input even when first occurrences
        // still span the full interval. Check the actual compact order.
        let order = index.prove_ordinals(
            |row| Ok(Some(self.entries.values[row].key)),
            context.cancellation(),
        )?;
        Ok(JoinKeys::Membership(order))
    }

    pub(super) fn observe(
        &mut self,
        index: &mut RowIndex,
        key: i64,
        value: T,
        update: impl FnOnce(&mut T, T),
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if let Build::Direct { low, high } = &mut self.build {
            if let Some(slot) = index.build_slot(key) {
                if *slot == u32::MAX {
                    // Direct ordinals cannot exceed the bounded slot count.
                    // Publish the position only after its payload is owned.
                    let position = u32::try_from(self.entries.values.len())
                        .map_err(|_| failed("join summary ordinal overflow"))?;
                    self.entries.push(Entry { key, value })?;
                    *slot = position;
                    *low = (*low).min(key);
                    *high = (*high).max(key);
                } else {
                    update(&mut self.entries.values[*slot as usize].value, value);
                }
                return Ok(());
            }
            // An outlier ends the completeness proof for the whole build.
            self.index_prefix(index, context)?;
        } else if let Build::Ordered(sequence) = &mut self.build {
            match sequence.observe(key) {
                Some(true) => return self.entries.push(Entry { key, value }),
                Some(false) => {
                    let entry = self
                        .entries
                        .values
                        .last_mut()
                        .ok_or_else(|| failed("ordered witness is absent"))?;
                    update(&mut entry.value, value);
                    return Ok(());
                }
                None => self.index_prefix(index, context)?,
            }
        }
        let entries = &mut self.entries;
        if let Some(position) = index.build_entry(key) {
            update(&mut entries.values[position].value, value);
            return Ok(());
        }
        let insert =
            index.prepare_insert(signed_key_hash(key), context.cancellation(), |prior| {
                Ok(entries.values[prior].key == key)
            })?;
        let (position, fresh) =
            insert.insert_unique(entries.values.len(), |_| entries.push(Entry { key, value }))?;
        index.remember_build_entry(key, position);
        if !fresh {
            update(&mut entries.values[position].value, value);
        }
        Ok(())
    }

    pub(super) fn merge(
        &mut self,
        index: &mut RowIndex,
        other: &Self,
        update: fn(&mut T, T),
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        if let (Build::Ordered(current), Build::Ordered(incoming)) = (&mut self.build, &other.build)
            && let Some(shared) = current.append_unique(incoming)
        {
            let (boundary, tail) = other.entries.values.split_at(usize::from(shared));
            if let [first] = boundary {
                let last = self
                    .entries
                    .values
                    .last_mut()
                    .ok_or_else(|| failed("ordered witness boundary is absent"))?;
                update(&mut last.value, first.value);
            }
            self.entries.reserve(tail.len())?;
            for block in tail.chunks(8192) {
                context.check_cancelled()?;
                self.entries.values.extend_from_slice(block);
            }
            return Ok(());
        }
        // When either owner saw an inversion, replay just the distinct
        // contributions in first-occurrence order through the same index.
        for (offset, entry) in other.entries.values.iter().enumerate() {
            if offset.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            self.observe(index, entry.key, entry.value, update, context)?;
        }
        Ok(())
    }

    pub(super) fn lookup(
        &self,
        index: &RowIndex,
        key: i64,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<usize>> {
        let entry = if let Some(order) = index.ordinals() {
            order.entry(key)
        } else if let Some(runs) = index.runs() {
            runs.entry(key)
        } else {
            index.find(signed_key_hash(key), context.cancellation(), |prior| {
                Ok(self.entries.values[prior].key == key)
            })?
        };
        Ok(entry)
    }

    pub(super) fn value(&self, position: usize) -> &T {
        &self.entries.values[position].value
    }

    /// Use the existing order proof for a forward merge. An out-of-order
    /// value on the other side must resume exact lookup at that very row.
    pub(super) fn ascending_keys(&self) -> Option<impl Fn(usize) -> Option<i64> + '_> {
        if matches!(&self.build, Build::Ordered(order) if !order.descending()) {
            Some(|i: usize| self.entries.values.get(i).map(|entry| entry.key))
        } else {
            None
        }
    }

    pub(super) fn value_mut(&mut self, position: usize) -> &mut T {
        &mut self.entries.values[position].value
    }

    pub(super) fn build_rows(
        &mut self,
        index: &mut RowIndex,
        batch: &Batch,
        rows: impl Iterator<Item = usize>,
        initial: T,
        update: impl Fn(&mut T, T) + Copy,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.prepare(index, batch.key(0)?, context)?;
        let key = signed_values(batch.key(0)?);
        for (position, row) in rows.enumerate() {
            if position.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if let Some(k) = key(row)? {
                self.observe(index, k, initial, update, context)?;
            }
        }
        context.check_cancelled()
    }
}

impl Witnesses<()> {
    pub(super) fn build(
        &mut self,
        columns: &[String],
        index: &mut RowIndex,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        let batch = Batch::new(array, columns, context)?;
        let before = self.len();
        self.build_rows(
            index,
            &batch,
            0..batch.array.len(),
            (),
            |(), ()| {},
            context,
        )?;
        Ok((self.len() - before) as u64)
    }

    // No payload addresses the ordinal of a plain existence key. Once the
    // complete index proves membership, its order is the only owner needed.
    pub(super) fn seal(
        &mut self,
        index: &mut RowIndex,
        pages: Option<ReservedVec<UniqueMarks>>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let order = self.finish(index, pages, context)?;
        let order = if let JoinKeys::Membership(Some(ordinals)) = order {
            // First occurrences proved a complete interval despite a late
            // duplicate. No later consumer can need the replay hash table.
            let len = index.unique_rows();
            *index = RowIndex::for_set(context.memory())?;
            JoinKeys::Consecutive(ordinals, len)
        } else {
            order
        };
        index.seal_join(order, context.cancellation())?;
        if index.ordinals().is_some() || index.runs().is_some() {
            self.entries = ReservedVec::new(context.memory())?;
        }
        Ok(())
    }
}

/// Build necessary membership for the opposite input. The original
/// records, including NULL keys and all repeats, stay with the replay owner.
/// Only the immutable membership can outlive this temporary directory.
pub(in crate::local_primitives) fn probe_domain(
    spec: &Spec,
    records: &[ArrayRef],
    context: &NativeExecutionContext<'_>,
) -> Result<Vec<super::super::native_relational_probe_filter::ProbeRuntimeFilter>> {
    let mut keys = Witnesses::new(context.memory())?;
    let mut index = RowIndex::for_set(context.memory())?;
    for record in records {
        context.check_cancelled()?;
        keys.build(&spec.left_keys, &mut index, record.clone(), context)?;
    }
    keys.seal(&mut index, None, context)?;
    let filters = super::super::native_relational_probe_filter::build_probe_filters(
        spec.kind,
        spec.asof.is_some(),
        spec.right_keys.iter(),
        true,
        &keys,
        &index,
        context,
    )?;
    context.record_native_join_work(&index.join_work()?)?;
    Ok(filters)
}

impl<T> BuildKeys for Witnesses<T> {
    fn representative(&self, row: usize) -> Result<Option<(Cell, bool)>> {
        let key = self
            .entries
            .values
            .get(row)
            .ok_or_else(|| failed("missing signed key representative"))?
            .key;
        let cell = if key < 0 {
            Cell::NegativeInteger(key)
        } else {
            Cell::NonnegativeInteger(key.cast_unsigned())
        };
        Ok(Some((cell, false)))
    }
}

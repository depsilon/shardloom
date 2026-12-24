//! One first-occurrence index for signed semi and anti joins. A plain
//! existence test pays only for the key. An ordered test adds its two
//! extrema at that same ordinal. Neither retains a producer's buffers.

use super::super::{
    native_relational_keys::{Cell, KeyColumn, ordinal, signed_key_hash},
    native_relational_probe_filter::BuildKeys,
};
use super::{
    ArrayRef, Batch, DType, JoinKeys, LiveMemoryPool, NativeExecutionContext, ReservedVec, Result,
    RowIndex, Sequence, Spec, failed,
};

struct Entry<T> {
    key: i64,
    value: T,
}

pub(super) struct Witnesses<T> {
    sequence: Option<Sequence>,
    entries: ReservedVec<Entry<T>>,
}

pub(super) fn signed(dtype: &DType) -> bool {
    matches!(dtype, DType::Primitive(p, _) if p.is_signed_int())
}

// The page owner has already checked both the logical width and validity.
// Nulls and other physical types still require the exact row conversion.
pub(super) fn dense_signed(key: &KeyColumn) -> Option<&[i64]> {
    match key {
        KeyColumn::Numeric(owner) => owner.i64_values(),
        _ => None,
    }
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
            sequence: Some(Sequence::default()),
        })
    }

    pub(super) fn len(&self) -> usize {
        self.entries.values.len()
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
                return Err(failed("ordered existence keys changed before hashing"));
            }
        }
        self.sequence = None;
        Ok(())
    }

    pub(super) fn finish(
        &mut self,
        index: &mut RowIndex,
        context: &NativeExecutionContext<'_>,
    ) -> Result<JoinKeys> {
        if let Some(sequence) = &self.sequence {
            if let Some(keys) = sequence
                .completed_unique(self.entries.values.iter().map(|entry| entry.key), context)?
            {
                return Ok(keys);
            }
            self.index_prefix(index, context)?;
        }
        // Repeated keys can invert the input even when first occurrences
        // still span the full interval. Check the actual compact order.
        let order = index.prove_ordinals(
            |row| Ok(Some(self.entries.values[row].key)),
            context.cancellation(),
        )?;
        Ok(JoinKeys::Membership(order))
    }

    /// Fold adjacent equal keys before touching the shared sequence or hash
    /// index. This is page-local, with no order assumption across runs or
    /// pages. The first occurrence of every key keeps its original ordinal.
    pub(super) fn observe_runs(
        &mut self,
        index: &mut RowIndex,
        keys: &[i64],
        value: impl Fn(usize) -> T,
        merge: impl Fn(&mut T, T) + Copy,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        let Some(&first) = keys.first() else {
            return Ok(());
        };
        let mut key = first;
        let mut state = value(0);
        for (row, &next) in keys.iter().enumerate().skip(1) {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if next == key {
                merge(&mut state, value(row));
            } else {
                self.observe(index, key, state, merge, context)?;
                key = next;
                state = value(row);
            }
        }
        self.observe(index, key, state, merge, context)?;
        context.check_cancelled()
    }

    pub(super) fn observe(
        &mut self,
        index: &mut RowIndex,
        key: i64,
        value: T,
        update: impl FnOnce(&mut T, T),
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.join_witness_updates += 1;
        });
        if let Some(sequence) = &mut self.sequence {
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
        let insert =
            index.prepare_insert(signed_key_hash(key), context.cancellation(), |prior| {
                Ok(entries.values[prior].key == key)
            })?;
        let (position, fresh) =
            insert.insert_unique(entries.values.len(), |_| entries.push(Entry { key, value }))?;
        if !fresh {
            update(&mut entries.values[position].value, value);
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
}

impl Witnesses<()> {
    pub(super) fn build(
        &mut self,
        spec: &Spec,
        index: &mut RowIndex,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let batch = Batch::new(array, &spec.right_keys, context)?;
        let key = batch.key(0)?;
        if let Some(keys) = dense_signed(key) {
            return self.observe_runs(index, keys, |_| (), |(), ()| {}, context);
        }
        let key = signed_values(key);
        for row in 0..batch.array.len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if let Some(k) = key(row)? {
                self.observe(index, k, (), |(), ()| {}, context)?;
            }
        }
        context.check_cancelled()
    }

    // No payload addresses the ordinal of a plain existence key. Once the
    // complete index proves membership, its order is the only owner needed.
    pub(super) fn seal(
        &mut self,
        index: &mut RowIndex,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let order = self.finish(index, context)?;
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

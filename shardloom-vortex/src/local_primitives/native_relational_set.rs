//! Exact row membership retaining only first-occurrence native payloads.

use super::{
    native_capacity::ReservedVec,
    native_local_selection::{LocalSelection, OrderedSelection},
    native_relational_batch::{Batch, Gather, Table, failed},
    native_relational_index::{JoinKeys, Ordinals, RowIndex},
    native_relational_keys::{IntegerGroups, KeyLookupCache, ShortGroups},
    native_relational_rows::Rows,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use shardloom_exec::live_memory::LiveMemoryPool;
use vortex::array::{ArrayRef, dtype::DType};

#[path = "native_relational_set_dictionary.rs"]
mod dictionary;
use dictionary::EpochDomainMap;

#[path = "native_relational_set_mixed.rs"]
mod mixed;

#[cfg(test)]
#[path = "native_relational_set_mixed_tests.rs"]
mod mixed_tests;

#[path = "native_relational_set_distinct.rs"]
mod distinct;
pub(super) use distinct::Contributions;

// A set retains at most one exact domain. None keeps the input batch
// or takes ownership of the full membership index.
enum Domain {
    Dictionary(EpochDomainMap),
    Mixed(Box<mixed::Directory>),
    Matched(IntegerGroups),
    Short(ShortGroups),
    Contributions(Contributions),
}

#[path = "native_relational_set_integer.rs"]
mod integer;
use integer::{Columns, Index};

#[cfg(test)]
#[path = "native_relational_set_selection_tests.rs"]
mod selection_tests;

#[cfg(test)]
#[path = "native_relational_set_cache_tests.rs"]
mod cache_tests;

#[cfg(test)]
#[path = "native_relational_set_inline_cache_tests.rs"]
mod inline_cache_tests;

#[cfg(test)]
#[path = "native_relational_set_retained_tests.rs"]
mod retained_tests;

#[cfg(test)]
#[path = "native_relational_set_integer_tests.rs"]
mod integer_tests;

type PublishedBatch<'a> = &'a mut dyn FnMut(&Batch) -> Result<()>;

/// A filtered set publishes a first occurrence, never a group map. Its
/// batch cache can therefore remember a rejected input position without
/// manufacturing an output ordinal for it.
enum Target<'a, 'fields> {
    Distinct(Option<(&'a RowSet<'fields>, bool)>),
    Groups(&'a mut ReservedVec<usize>),
}

pub(super) enum SharedRef<'a, T: ?Sized + 'static> {
    Borrowed(&'a T),
    Shared(std::sync::Arc<T>),
}

impl<T: ?Sized + 'static> Clone for SharedRef<'_, T> {
    fn clone(&self) -> Self {
        match self {
            Self::Borrowed(value) => Self::Borrowed(value),
            Self::Shared(arc) => Self::Shared(std::sync::Arc::clone(arc)),
        }
    }
}

impl<T: ?Sized + 'static> std::ops::Deref for SharedRef<'_, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(value) => value,
            Self::Shared(arc) => arc,
        }
    }
}

/// Keep each partial batch paired with the index that owns its compact ordinals.
/// The retained hash is valid only while every key component is unchanged.
#[derive(Clone, Copy)]
pub(super) struct IndexedBatch<'a> {
    batch: &'a Batch,
    start: usize,
    index: &'a Index,
}

impl<'a> IndexedBatch<'a> {
    pub(super) fn batch(&self) -> &'a Batch {
        self.batch
    }

    pub(super) fn start(&self) -> usize {
        self.start
    }

    pub(super) fn retained_hash(&self, row: usize) -> Result<u64> {
        let Index::Hash { index, .. } = self.index else {
            // Only a consumer with a different physical representation
            // needs a hash for these already unique group keys.
            return self
                .batch
                .hash(row, true)?
                .ok_or_else(|| failed("missing integer group hash"));
        };
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.key_merged_hash_reuses += 1;
        });
        self.start
            .checked_add(row)
            .and_then(|entry| index.entry_hash(entry))
            .ok_or_else(|| failed("retained group key has no matching index entry"))
    }
}

pub(super) struct RowSet<'a> {
    fields: SharedRef<'a, [(String, DType)]>,
    names: SharedRef<'a, [String]>,
    nulls_equal: bool,
    table: Table,
    index: Index,
    epoch_domain: Option<Domain>,
}

impl<'a> RowSet<'a> {
    pub(super) fn new(
        fields: &'a [(String, DType)],
        names: &'a [String],
        memory: &LiveMemoryPool,
    ) -> Result<Self> {
        Self::with_nulls_equal(fields, names, true, memory)
    }

    pub(super) fn new_shared(
        fields: std::sync::Arc<[(String, DType)]>,
        names: std::sync::Arc<[String]>,
        memory: &LiveMemoryPool,
    ) -> Result<RowSet<'static>> {
        Ok(RowSet {
            fields: SharedRef::Shared(fields),
            names: SharedRef::Shared(names),
            nulls_equal: true,
            table: Table::new(memory)?,
            index: Index::new(memory)?,
            epoch_domain: None,
        })
    }

    pub(super) fn with_nulls_equal(
        fields: &'a [(String, DType)],
        names: &'a [String],
        nulls_equal: bool,
        memory: &LiveMemoryPool,
    ) -> Result<Self> {
        Ok(Self {
            fields: SharedRef::Borrowed(fields),
            names: SharedRef::Borrowed(names),
            nulls_equal,
            table: Table::new(memory)?,
            index: Index::new(memory)?,
            epoch_domain: None,
        })
    }

    pub(super) fn into_shared(self) -> RowSet<'static> {
        fn share<T: Clone + 'static>(rf: SharedRef<'_, [T]>) -> SharedRef<'static, [T]> {
            match rf {
                SharedRef::Borrowed(slice) => SharedRef::Shared(std::sync::Arc::from(slice)),
                SharedRef::Shared(arc) => SharedRef::Shared(arc),
            }
        }
        RowSet {
            fields: share(self.fields),
            names: share(self.names),
            nulls_equal: self.nulls_equal,
            table: self.table,
            index: self.index,
            epoch_domain: self.epoch_domain,
        }
    }

    pub(super) fn contains(
        &self,
        batch: &impl Rows,
        row: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        let integer = self.direct_columns(batch).map(Columns::values);
        self.membership(batch, row, integer.as_ref(), context)
            .map(|(found, _)| found)
    }

    fn direct_columns<'input>(&self, batch: &'input impl Rows) -> Option<Columns<'input>> {
        match &self.index {
            Index::Direct(_) | Index::Ordered(_) => batch.key_batch().and_then(Columns::bind),
            Index::Hash { .. } => None,
        }
    }

    /// A successful lookup may also lend its hash to the output index.
    /// The hash only chooses candidates. Each set still compares full keys.
    fn membership(
        &self,
        batch: &impl Rows,
        row: usize,
        integer: Option<&integer::Bound<'_>>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(bool, Option<u64>)> {
        let keys = || {
            context.check_cancelled()?;
            integer.ok_or_else(|| failed("integer membership requires the bound key columns"))
        };
        let index = match &self.index {
            Index::Hash { index, .. } => index,
            Index::Direct(directory) => return Ok((directory.contains(keys()?, row)?, None)),
            Index::Ordered(proof) => {
                return Ok((
                    Index::ordered_contains(proof, &self.table, keys()?, row)?,
                    None,
                ));
            }
        };
        let Some(hash) = batch.hash(row, self.nulls_equal)? else {
            return Ok((false, None));
        };
        let found = index
            .find(hash, context.cancellation(), |old| {
                let (old_batch, old_row) = self.table.locate_batch(old)?;
                batch.equal_batch(row, old_batch, old_row, self.nulls_equal)
            })?
            .is_some();
        Ok((found, Some(hash)))
    }

    /// The index addresses compact retained ordinals. During this input batch,
    /// new ordinals refer through the reserved selection until native payloads
    /// are gathered. No duplicate input payload is retained across calls.
    pub(super) fn insert_batch(
        &mut self,
        array: ArrayRef,
        other: Option<(&Self, bool)>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: Option<&mut dyn FnMut(ArrayRef) -> Result<()>>,
    ) -> Result<u64> {
        let mut emit = consume.map(|consume| move |batch: &Batch| consume(batch.array.clone()));
        self.ingest(
            array,
            Target::Distinct(other),
            context,
            batch_rows,
            emit.as_mut().map(|emit| emit as &mut _),
        )
    }

    pub(super) fn insert_rows(
        &mut self,
        rows: &impl Rows,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: PublishedBatch<'_>,
    ) -> Result<()> {
        self.ingest_rows(
            rows,
            Target::Distinct(None),
            context,
            batch_rows,
            Some(consume),
        )?;
        Ok(())
    }

    /// Map each input row to a stable first-occurrence group ordinal, retaining
    /// only unique native key payload. No per-input duplicate chain is added.
    pub(super) fn intern_batch(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<ReservedVec<usize>> {
        #[cfg(test)]
        let _cost = super::native_relational_grouped_cost::scope(
            super::native_relational_grouped_cost::Phase::GroupInterning,
        );
        if !self.nulls_equal {
            return Err(failed("group ordinals require null-equal membership"));
        }
        let mut mapping = ReservedVec::new(context.memory())?;
        mapping.reserve(array.len())?;
        observe_computation!(also_debug; group_ordinal_rows += array.len() as u64, group_input_batches += 1);
        self.ingest(
            array,
            Target::Groups(&mut mapping),
            context,
            batch_rows,
            None,
        )?;
        observe_computation!(group_mapping_capacity_bytes += mapping.reserved_bytes());
        Ok(mapping)
    }

    pub(super) fn intern_rows(
        &mut self,
        rows: &impl Rows,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<ReservedVec<usize>> {
        if !self.nulls_equal {
            return Err(failed("group ordinals require null-equal membership"));
        }
        let mut mapping = ReservedVec::new(context.memory())?;
        mapping.reserve(rows.len())?;
        self.ingest_rows(
            rows,
            Target::Groups(&mut mapping),
            context,
            batch_rows,
            None,
        )?;
        observe_computation!(group_mapping_capacity_bytes += mapping.reserved_bytes());
        Ok(mapping)
    }

    pub(super) fn rows(&self) -> usize {
        self.table.rows()
    }

    /// An exact one-axis directory indexes every retained group once.
    /// The only nullable slot precedes the integer interval.
    pub(super) fn complete_integer_slots(&self) -> Option<(i128, &[u32])> {
        if !self.nulls_equal || self.fields.len() != 1 {
            return None;
        }
        self.index.complete_integer_slots(self.table.rows())
    }

    pub(super) fn seal_join(
        &mut self,
        order: Option<Ordinals>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.epoch_domain = None;
        let Index::Hash { index, .. } = &mut self.index else {
            return Err(failed("join keys cannot use null-equal integer groups"));
        };
        index.seal_join(JoinKeys::Membership(order), context.cancellation())
    }

    pub(super) fn review_count_sample(
        &mut self,
        input_rows: usize,
        range_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.index
            .review_count_sample(&self.table, input_rows, range_rows, context)
    }

    /// A successful short span borrows the caller's ordinal buffer. When
    /// the keys need ordinary preparation, give that exact owner to the
    /// normal insert path on a miss. Never decode the same key twice.
    pub(super) fn intern_delivery(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        slots: &mut [usize],
    ) -> Result<Option<ReservedVec<usize>>> {
        if let Some(Domain::Short(tile)) = &self.epoch_domain
            && !tile.funded(context.memory())?
        {
            self.epoch_domain = None;
        }
        let rows = array.len();
        let groups = self.table.rows();
        if rows == 0
            || rows > slots.len()
            || batch_rows == 0
            || !self.nulls_equal
            || !matches!(&self.epoch_domain,Some(Domain::Short(t)) if t.active(rows))
            || !self.index.can_reuse_ordinals(groups)
        {
            return self
                .intern_batch(array.clone(), context, batch_rows)
                .map(Some);
        }
        self.index.ensure_building()?;
        context.check_cancelled()?;
        let Some(Domain::Short(tile)) = &mut self.epoch_domain else {
            unreachable!("a live ordinal domain was established")
        };
        let [(name, dtype)] = &self.fields[..] else {
            return Err(failed("short group field domain changed"));
        };
        let slots = &mut slots[..rows];
        let key = super::logical_field_from_native_array(array, name)?;
        #[cfg(feature = "native-plan-observation")]
        crate::native_physical_observation::short_input(&key, context.memory());
        let mapped = if tile.resolve(&key, dtype, groups, slots, context)? {
            None
        } else {
            let batch = Batch::for_short_group(array.clone(), key, context)?;
            observe_computation!(group_key_preparations += self.names.len() as u64);
            #[cfg(all(test, debug_assertions))]
            batch.observe_membership_input(&self.names);
            if tile.prepared(batch.key(0)?, groups, slots)? {
                None
            } else {
                let mut mapping = ReservedVec::new(context.memory())?;
                mapping.reserve(rows)?;
                self.ingest_rows(
                    &batch,
                    Target::Groups(&mut mapping),
                    context,
                    batch_rows,
                    None,
                )?;
                observe_computation!(group_mapping_capacity_bytes += mapping.reserved_bytes());
                Some(mapping)
            }
        };
        observe_computation!(also_debug; group_ordinal_rows += rows as u64, group_input_batches += 1);
        Ok(mapped)
    }

    pub(super) fn release_short_groups(&mut self) {
        if matches!(self.epoch_domain, Some(Domain::Short(_))) {
            self.epoch_domain = None;
        }
    }

    pub(super) fn release_transient_caches(&mut self) {
        self.index.discard_count_sample();
        self.epoch_domain = None;
    }

    pub(super) fn indexed_batches(&self) -> Result<impl Iterator<Item = IndexedBatch<'_>>> {
        if !self.nulls_equal || self.table.rows() != self.index.unique_rows() {
            return Err(failed("partial groups require a complete null-equal index"));
        }
        Ok(self.table.batches().map(|(start, batch)| IndexedBatch {
            batch,
            start,
            index: &self.index,
        }))
    }

    /// Extend a provisional global order without moving any table. Until
    /// every range passes, the ordinary merge still owns all contributions.
    pub(super) fn extend_group_order(
        &self,
        order: &mut super::native_relational_index::Sequence,
    ) -> Result<Option<bool>> {
        let Index::Ordered(keys) = &self.index else {
            return Ok(None);
        };
        if !self.nulls_equal || self.rows() != keys.distinct_keys() {
            return Err(failed("ordered partial group ownership changed"));
        }
        Ok(order.append_unique(keys))
    }

    /// Two strictly monotone group directories can meet at only one key.
    /// Decline without consuming the source if the combined order is unproven.
    pub(super) fn append_ordered_groups(
        &mut self,
        source: &mut Option<Self>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<bool>> {
        let Some(other) = source.as_ref() else {
            return Ok(None);
        };
        let (Index::Ordered(prefix), Index::Ordered(suffix)) = (&self.index, &other.index) else {
            return Ok(None);
        };
        if !self.nulls_equal
            || !other.nulls_equal
            || self.rows() != prefix.distinct_keys()
            || other.rows() != suffix.distinct_keys()
            || *self.fields != *other.fields
            || *self.names != *other.names
        {
            return Err(failed("ordered partial group ownership changed"));
        }
        let mut combined = *prefix;
        let Some(shared) = combined.append_unique(suffix) else {
            return Ok(None);
        };
        let groups = source
            .take()
            .ok_or_else(|| failed("missing ordered groups"))?;
        self.table
            .append_owned(groups.table, shared.then_some(&*self.names), context)?;
        self.index = Index::Ordered(combined);
        self.epoch_domain = None;
        debug_assert_eq!(self.rows(), combined.distinct_keys());
        Ok(Some(shared))
    }

    /// Share only exact, stable ordinals with another null-equal partial.
    /// No references to the worker or its dictionary escape the comparison.
    pub(super) fn match_partial_groups(
        &self,
        source: &Self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ReservedVec<usize>>> {
        let (Some(Domain::Mixed(target)), Some(Domain::Mixed(other))) =
            (&self.epoch_domain, &source.epoch_domain)
        else {
            return Ok(None);
        };
        if !self.nulls_equal
            || !source.nulls_equal
            || *self.fields != *source.fields
            || *self.names != *source.names
            || source.rows() != source.index.unique_rows()
            || self.rows() != self.index.unique_rows()
        {
            return Ok(None);
        }
        target.match_groups(other, source.rows(), context)
    }

    /// Fill only the unproven positions, in the same first-occurrence order as
    /// a full merge. Publishing more rows cannot change an existing ordinal.
    pub(super) fn complete_partial_groups(
        &mut self,
        source: IndexedBatch<'_>,
        mapping: &mut [usize],
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        let Some(first) = mapping.iter().position(|&group| group == usize::MAX) else {
            return Ok(());
        };
        self.resolve_first_rows(&source, context, batch_rows, |resolve| {
            for (row, group) in mapping.iter_mut().enumerate().skip(first) {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if *group == usize::MAX {
                    *group = resolve(row)?;
                }
            }
            Ok(())
        })
    }

    /// Resolve only previously unseen coordinates, in first-encounter
    /// order. A caller's local coordinate is never a group identity.
    pub(super) fn resolve_first_rows(
        &mut self,
        source: &impl Rows,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        visit: impl FnOnce(&mut dyn FnMut(usize) -> Result<usize>) -> Result<()>,
    ) -> Result<()> {
        self.index.ensure_building()?;
        if batch_rows == 0 || !self.nulls_equal {
            return Err(failed(
                "group resolution requires a positive page and null-equal keys",
            ));
        }
        let mut selected = OrderedSelection::admitted(source.len(), context)?;
        if !matches!(self.index, Index::Hash { .. }) {
            self.index.prepare(&self.table, None, context)?;
        }
        visit(&mut |row| {
            self.intern_row(source, row, &mut selected, None, None, context)?
                .ok_or_else(|| failed("null-equal group has no ordinal"))
        })?;
        self.publish_selected_rows(source, &selected.finish(), context, batch_rows, None)?;
        Ok(())
    }

    /// Append to a caller-owned ordinal map only when later operations need it.
    pub(super) fn intern_merged_batch(
        &mut self,
        source: IndexedBatch<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        mut mapping: Option<&mut ReservedVec<usize>>,
    ) -> Result<()> {
        if !self.nulls_equal {
            return Err(failed("group ordinals require null-equal membership"));
        }
        if let Some(mapping) = &mut mapping {
            mapping.reserve(source.len())?;
        }
        let target = mapping.map_or(Target::Distinct(None), Target::Groups);
        self.ingest_rows(&source, target, context, batch_rows, None)?;
        Ok(())
    }

    /// The table remains unchanged until publication. Resolve older ordinals
    /// there and pending ordinals in this batch. A hash only selects candidates.
    fn intern_position(
        &mut self,
        batch: &impl Rows,
        row: usize,
        hash: u64,
        selected: &mut OrderedSelection,
        context: &NativeExecutionContext<'_>,
    ) -> Result<usize> {
        let prior_rows = self.table.rows();
        let equal = |old| {
            if old < prior_rows {
                let (old_batch, old_row) = self.table.locate_batch(old)?;
                batch.equal_batch(row, old_batch, old_row, self.nulls_equal)
            } else {
                let selected_row = selected
                    .rows()
                    .get(old - prior_rows)
                    .ok_or_else(|| failed("pending set ordinal is absent"))?;
                batch.equal(selected_row, row, self.nulls_equal)
            }
        };
        let ordinal = prior_rows
            .checked_add(selected.rows().len())
            .ok_or_else(|| failed("set cardinality overflow"))?;
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| counts.key_exact_lookups += 1);
        let Index::Hash { index, .. } = &mut self.index else {
            return Err(failed("missing integer group coordinates"));
        };
        let insertion = index.prepare_insert_in_batch(hash, context.cancellation(), equal)?;
        let (group, _) = insertion.insert_unique(ordinal, |group| {
            if group != ordinal {
                return Err(failed(
                    "interned group ordinal differs from insertion order",
                ));
            }
            selected.append(row, batch.len() - row, context)
        })?;
        Ok(group)
    }

    pub(super) fn join_work(&self) -> Result<shardloom_core::native_join_work::NativeJoinWork> {
        self.index()?.join_work()
    }

    pub(super) fn source_range(&self, rows: std::ops::Range<usize>) -> Result<Gather<'_>> {
        self.table.source_range(rows)
    }

    fn ingest(
        &mut self,
        array: ArrayRef,
        target: Target<'_, '_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: Option<PublishedBatch<'_>>,
    ) -> Result<u64> {
        self.index.ensure_building()?;
        if batch_rows == 0 {
            return Err(failed("set output batch rows must be positive"));
        }
        #[cfg(test)]
        let preparation_cost = matches!(target, Target::Groups(_)).then(|| {
            super::native_relational_grouped_cost::scope(
                super::native_relational_grouped_cost::Phase::GroupPreparation,
            )
        });
        let batch = if self.nulls_equal {
            let batch = Batch::for_membership(array, &self.names, context)?;
            #[cfg(feature = "native-plan-observation")]
            if matches!(target, Target::Groups(_)) {
                observe_computation!(group_key_preparations += self.names.len() as u64);
            }
            #[cfg(all(test, debug_assertions))]
            batch.observe_membership_input(&self.names);
            batch
        } else {
            Batch::new(array, &self.names, context)?
        };
        #[cfg(test)]
        drop(preparation_cost);
        self.ingest_rows(&batch, target, context, batch_rows, consume)
    }

    fn prepare_integer_keys<'input>(
        &mut self,
        batch: &'input impl Rows,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Columns<'input>>> {
        if !self.nulls_equal {
            return Ok(None);
        }
        let keys = self
            .index
            .prepare(&self.table, batch.key_batch(), context)?;
        #[cfg(all(test, debug_assertions))]
        if keys.is_some() {
            super::native_relational_observation::record(|counts| {
                counts.integer_directory_input_rows += batch.len() as u64;
            });
        }
        Ok(keys)
    }

    fn ingest_rows(
        &mut self,
        batch: &impl Rows,
        target: Target<'_, '_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: Option<PublishedBatch<'_>>,
    ) -> Result<u64> {
        self.index.ensure_building()?;
        if batch_rows == 0 {
            return Err(failed("set output batch rows must be positive"));
        }
        let mut selected = OrderedSelection::admitted(batch.len(), context)?;
        let next = self.select_rows(batch, target, &mut selected, context)?;
        let count =
            self.publish_selected_rows(batch, &selected.finish(), context, batch_rows, consume)?;
        self.epoch_domain = next;
        Ok(count)
    }

    // Every representation produces the same first occurrences. Publish
    // them once before installing a reusable dictionary or contribution map.
    fn select_rows(
        &mut self,
        batch: &impl Rows,
        target: Target<'_, '_>,
        selected: &mut OrderedSelection,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Domain>> {
        let (other, mut mapping) = match target {
            Target::Distinct(other) => (other, None),
            Target::Groups(mapping) => (None, Some(mapping)),
        };
        if self.fields.len() == 1
            && let Some(groups) = mapping.as_deref_mut()
            && let Some(keys) = batch.key_batch()
            && self.index.ordered_groups(keys, selected, groups, context)?
        {
            return Ok(None);
        }
        let integer = self.prepare_integer_keys(batch, context)?;
        if other.is_none()
            && self.fields.len() == 1
            && matches!(self.fields[0].1, DType::Utf8(_) | DType::Binary(_))
            && let Some((domain, valid, codes, binary)) =
                batch.fresh_input().and_then(Batch::variable_dict_epoch)
            && let Some(mut slots) = EpochDomainMap::admit(
                match self.epoch_domain.take() {
                    Some(Domain::Dictionary(domain)) => Some(domain),
                    _ => None,
                },
                domain,
                valid,
                binary,
                batch.len(),
                context,
            )?
        {
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.set_dictionary_rows += batch.len() as u64;
            });
            slots.visit(
                codes,
                valid,
                self.nulls_equal,
                context,
                |row| self.intern_row(batch, row, selected, None, None, context),
                mapping,
            )?;
            return Ok(slots.into_reusable().map(Domain::Dictionary));
        }
        if other.is_none()
            && self.nulls_equal
            && self.fields.len() == 2
            && let Some(pair) = batch.fresh_input().and_then(mixed::Pair::bind)
            && let Some(mut directory) = pair.admit(self.epoch_domain.take(), context)?
        {
            pair.visit(
                &mut directory,
                context,
                |row| self.intern_row(batch, row, selected, None, None, context),
                mapping,
            )?;
            return Ok(Some(Domain::Mixed(directory)));
        }
        if other.is_none()
            && mapping.is_none()
            && self.nulls_equal
            && integer.is_none()
            && let Some(coverage) = batch.visit_contributions(
                match self.epoch_domain.take() {
                    Some(Domain::Contributions(coverage)) => Some(coverage),
                    _ => None,
                },
                context,
                |row| self.intern_row(batch, row, selected, None, None, context),
            )?
        {
            return Ok(Some(Domain::Contributions(coverage)));
        }
        self.visit_row_keys(batch, integer, other, mapping, selected, context)
    }

    fn visit_row_keys(
        &mut self,
        batch: &impl Rows,
        integer: Option<Columns<'_>>,
        other: Option<(&RowSet<'_>, bool)>,
        mut mapping: Option<&mut ReservedVec<usize>>,
        selected: &mut OrderedSelection,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Domain>> {
        let carry = mapping.is_some()
            && integer.is_none()
            && self.nulls_equal
            && matches!(&self.fields[..], [(_, a), (_, b)] if a.is_int() && b.is_int());
        let previous = self.epoch_domain.take();
        let (span_rows, mut cache) = if integer.is_some() {
            (0, None)
        } else if mapping.is_some()
            && batch.len() < 64
            && self.nulls_equal
            && matches!(&self.fields[..], [(_,dtype)] if dtype.is_int())
            && let Some(key) = batch.fresh_input().and_then(|b| b.key_column(0))
        {
            let prior = match previous {
                Some(Domain::Short(domain)) => Some(domain),
                _ => None,
            };
            ShortGroups::bind(prior, key, self.rows(), context.memory())?
        } else {
            let previous = match previous {
                Some(Domain::Matched(groups)) if carry => Some(groups),
                _ => None,
            };
            (0, batch.key_cache(context, previous)?)
        };
        let bound = integer
            .or_else(|| other.and_then(|(members, _)| members.direct_columns(batch)))
            .map(Columns::values);
        // Either side can stop at a leading NULL. Never inspect a later
        // dictionary code just to establish an optional cache identity.
        let cache_nulls = self.nulls_equal && other.is_none_or(|(set, _)| set.nulls_equal);
        let mut outside = 0;
        for row in 0..batch.len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let mut probe = cache
                .as_ref()
                .map(|cache| cache.probe_with_nulls(row, cache_nulls))
                .transpose()?
                .flatten();
            if let Some(probe) = probe
                && let Some(group) = probe.group()
            {
                #[cfg(any(feature = "native-plan-observation", all(test, debug_assertions)))]
                if span_rows != 0 {
                    observe_computation!(also_debug; short_group_hits+=1);
                }
                if let Some(mapping) = &mut mapping {
                    mapping.values.push(group);
                }
                continue;
            }
            if carry && probe.is_none() {
                outside += 1;
            }
            let mut hash = None;
            if let Some((members, want_match)) = other {
                let (found, computed) = members.membership(batch, row, bound.as_ref(), context)?;
                // The right set is immutable for this batch. Duplicates
                // cannot emit another row, regardless of this decision.
                // Leave uncacheable keys on the ordinary exact lookup.
                if let (Some(cache), Some(probe)) = (&mut cache, probe.take()) {
                    cache.insert(probe, row);
                }
                if found != want_match {
                    continue;
                }
                if self.nulls_equal == members.nulls_equal {
                    hash = computed;
                }
            }
            let Some(group) =
                self.intern_row(batch, row, selected, bound.as_ref(), hash, context)?
            else {
                continue;
            };
            if let Some(mapping) = &mut mapping {
                mapping.values.push(group);
            }
            if let (Some(cache), Some(probe)) = (&mut cache, probe) {
                cache.insert(probe, group);
            }
        }
        // A shifted distribution should sample its new bounds on the
        // next frame. Misses have already used the exact row index.
        Ok(if span_rows != 0 {
            Some(Domain::Short(ShortGroups::complete(span_rows, cache)))
        } else if carry && outside <= batch.len() / 2 {
            cache
                .and_then(KeyLookupCache::into_integer_groups)
                .map(Domain::Matched)
        } else {
            None
        })
    }

    fn intern_row(
        &mut self,
        batch: &impl Rows,
        row: usize,
        selected: &mut OrderedSelection,
        integer: Option<&integer::Bound<'_>>,
        hash: Option<u64>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<usize>> {
        if let (Some(keys), Index::Direct(directory)) = (integer, &mut self.index) {
            let ordinal = self
                .table
                .rows()
                .checked_add(selected.rows().len())
                .ok_or_else(|| failed("set cardinality overflow"))?;
            return directory
                .intern(keys, row, ordinal, || {
                    selected.append(row, batch.len() - row, context)
                })
                .map(Some);
        }
        let hash = if let Some(hash) = hash {
            hash
        } else {
            let Some(hash) = batch.hash(row, self.nulls_equal)? else {
                return Ok(None);
            };
            hash
        };
        self.intern_position(batch, row, hash, selected, context)
            .map(Some)
    }

    fn publish_selected_rows(
        &mut self,
        batch: &impl Rows,
        selected: &LocalSelection,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        mut consume: Option<PublishedBatch<'_>>,
    ) -> Result<u64> {
        for start in (0..selected.len()).step_by(batch_rows) {
            let end = start.saturating_add(batch_rows).min(selected.len());
            let rows = selected.rows().slice(start..end);
            context.check_cancelled()?;
            let array = batch.gather(&self.fields, rows, context)?;
            // Keep only the first native key for each published ordinal.
            // Hash and integer directories share this exact table.
            let retained = if self.nulls_equal {
                Batch::for_membership(array, &self.names, context)?
            } else {
                Batch::new(array, &self.names, context)?
            };
            self.table.push(retained)?;
            if let Some(consume) = consume.as_mut() {
                let (_, published) = self
                    .table
                    .batches()
                    .next_back()
                    .ok_or_else(|| failed("published membership batch is absent"))?;
                consume(published)?;
            }
        }
        if self.table.rows() != self.index.unique_rows() {
            return Err(failed("set index and retained native payload disagree"));
        }
        context.check_cancelled().map(|()| selected.len() as u64)
    }

    pub(super) fn table(&self) -> &Table {
        &self.table
    }

    pub(super) fn index(&self) -> Result<&RowIndex> {
        match &self.index {
            Index::Hash { index, .. } => Ok(index),
            Index::Direct(_) | Index::Ordered(_) => {
                Err(failed("join keys cannot use null-equal integer groups"))
            }
        }
    }
}

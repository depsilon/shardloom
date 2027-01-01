//! Physical storage for exact membership. An integer slot names a complete key,
//! never a candidate fingerprint. Only one directory survives a batch boundary.
use super::{Batch, NativeExecutionContext, ReservedVec, Result, RowIndex, Rows, Table, failed};
use crate::local_primitives::{
    NativeNumericOwner,
    native_capacity::{bytes, has_headroom},
    native_local_selection::OrderedSelection,
    native_numeric_owner::BoundNumericColumn,
    native_relational_index::Sequence,
    native_relational_keys::{KeyColumn, ordinal},
};
use shardloom_exec::live_memory::LiveMemoryPool;

const FIRST_REVIEW: u32 = 1024;
const MAX_SLOTS: usize = 1 << 23;

// Only one review is due at any point. Both the next useful group
// threshold and the optional range allowance are bounded by MAX_SLOTS.
// A larger population cannot have one slot per distinct key.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Review {
    At(u32),
    CountSample(u32),
    Done,
}

impl Review {
    const FIRST: Self = Self::At(FIRST_REVIEW);

    fn allowance(self, groups: usize) -> Option<usize> {
        match self {
            Self::At(at) if groups >= at as usize => Some(0),
            Self::CountSample(slots) => Some(slots as usize),
            _ => None,
        }
    }

    fn after(groups: usize) -> Self {
        let next = groups.saturating_mul(2);
        if next > MAX_SLOTS {
            Self::Done
        } else {
            Self::At(u32::try_from(next).expect("bounded directory size"))
        }
    }
}

// Promotion does not allocate an uncharged box for each set.
#[allow(clippy::large_enum_variant)]
pub(super) enum Index {
    Hash {
        index: RowIndex,
        next_review: Review,
    },
    Direct(Directory),
    Ordered(Sequence),
}

#[derive(Clone, Copy)]
pub(super) struct KeyColumns<T> {
    first: T,
    second: Option<T>,
}

pub(super) type Columns<'a> = KeyColumns<&'a NativeNumericOwner>;
pub(super) type Bound<'a> = KeyColumns<BoundNumericColumn<'a>>;

impl<'a> Columns<'a> {
    pub(super) fn bind(batch: &'a Batch) -> Option<Self> {
        fn integer(column: Option<&KeyColumn>) -> Option<&NativeNumericOwner> {
            match column {
                Some(KeyColumn::Numeric(values)) if values.is_integer() => Some(values),
                _ => None,
            }
        }
        let first = integer(batch.key_column(0))?;
        let second = match batch.key_column(1) {
            None => None,
            field if batch.key_column(2).is_none() => Some(integer(field)?),
            _ => return None,
        };
        Some(Self { first, second })
    }

    // The owners prove the range of each axis before any insertion.
    // Both sides of a filtered set can borrow the same input views,
    // even when their directories have different bounds.
    pub(super) fn values(self) -> Bound<'a> {
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|work| {
            work.integer_directory_bindings += 1;
        });
        Bound {
            first: self.first.bind_column(),
            second: self.second.map(NativeNumericOwner::bind_column),
        }
    }
}

#[derive(Default)]
struct Bounds(Option<(i128, i128)>);

impl Bounds {
    fn include(
        &mut self,
        values: &NativeNumericOwner,
        limit: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        let Some((lo, width)) = values.bounded_integer_range(limit, context.cancellation())? else {
            return Ok(false);
        };
        if width == 0 {
            return Ok(true);
        }
        let hi = lo + width as i128 - 1;
        let (lo, hi) = self.0.map_or((lo, hi), |(a, b)| (a.min(lo), b.max(hi)));
        self.0 = Some((lo, hi));
        Ok(hi - lo < limit as i128)
    }

    fn axis(self, prior: Option<&Axis>) -> Axis {
        let Some((lo, hi)) = self.0 else {
            return Axis {
                minimum: 0,
                slots: 1,
            };
        };
        // Keep an unchanged dimension intact. Grow a moving edge
        // geometrically so successive ordered batches cannot repeatedly
        // rebuild a near-identical directory.
        let (lo, hi, extra) = if let Some(axis) = prior.filter(|axis| axis.slots > 1) {
            let upper = axis.minimum + axis.slots as i128 - 2;
            if lo >= axis.minimum && hi <= upper {
                return *axis;
            }
            (lo.min(axis.minimum), hi.max(upper), axis.slots.div_ceil(2))
        } else {
            (lo, hi, 0)
        };
        let span = usize::try_from(hi - lo + 1).expect("bounded integer domain");
        let pad = (span / 16).max(extra);
        Axis {
            minimum: lo - pad as i128,
            slots: span + 2 * pad + 1,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Axis {
    minimum: i128,
    pub(super) slots: usize,
}

impl Axis {
    /// Exactly one position per integer and one for NULL. The caller
    /// bounds the entire product before reserving any slot storage.
    pub(super) fn bounded(
        values: &NativeNumericOwner,
        limit: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let Some(max_span) = limit.checked_sub(1) else {
            return Ok(None);
        };
        Ok(values
            .bounded_integer_range(max_span, context.cancellation())?
            .map(|(minimum, span)| Self {
                minimum,
                slots: span + 1,
            }))
    }

    /// A later batch may reveal a wider compact axis. Preserve the
    /// zero slot and move old coordinates by the new minimum's offset.
    pub(super) fn extend(self, value: i128, limit: usize) -> Option<(Self, usize)> {
        let old = (self.slots > 1).then_some(&self);
        let lower = old.map_or(value, |axis| axis.minimum.min(value));
        let upper = old.map_or(value, |axis| {
            (axis.minimum + axis.slots as i128 - 2).max(value)
        });
        if upper - lower >= limit.saturating_sub(1) as i128 {
            return None;
        }
        let mut axis = Bounds(Some((value, value))).axis(old);
        if axis.slots > limit {
            // Use the last permitted allocation once. Near the bound,
            // successive edge values must not trigger linear reallocation.
            let minimum = if value < self.minimum {
                upper - limit as i128 + 2
            } else {
                lower
            };
            axis = Self {
                minimum,
                slots: limit,
            };
        }
        let shift = if old.is_some() {
            usize::try_from(self.minimum - axis.minimum).ok()?
        } else {
            0
        };
        Some((axis, shift))
    }

    fn covers(
        &self,
        values: &NativeNumericOwner,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        let Some((lo, span)) =
            values.bounded_integer_range(self.slots - 1, context.cancellation())?
        else {
            return Ok(false);
        };
        Ok(span == 0
            || (lo >= self.minimum && lo - self.minimum + (span as i128) < self.slots as i128))
    }

    #[inline]
    pub(super) fn position(&self, value: Option<i128>) -> Option<usize> {
        // NULL has a separate slot, including at the signed and unsigned limits.
        let Some(value) = value else { return Some(0) };
        let offset = usize::try_from(value - self.minimum).ok()?;
        (offset < self.slots - 1).then(|| offset + 1)
    }
}

pub(super) struct Directory {
    first: Axis,
    second: Option<Axis>,
    // Zero means absent. The entry is the first-seen ordinal plus one.
    slots: ReservedVec<u32>,
    rows: usize,
}

impl Directory {
    fn build(
        table: &Table,
        incoming: Columns<'_>,
        prior: Option<&Self>,
        range_slots: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        // The estimate affects only the first review. Both retained and
        // incoming keys must fit before any directory can replace the index.
        let limit = table
            .rows()
            .saturating_mul(16)
            .max(range_slots)
            .min(MAX_SLOTS);
        let paired = incoming.second.is_some();
        let mut left = Bounds::default();
        let mut right = Bounds::default();
        for candidate in std::iter::once(Some(incoming))
            .chain(table.batches().map(|(_, batch)| Columns::bind(batch)))
        {
            context.check_cancelled()?;
            let Some(columns) = candidate else {
                return Ok(None);
            };
            if columns.second.is_some() != paired || !left.include(columns.first, limit, context)? {
                return Ok(None);
            }
            if let Some(column) = columns.second
                && !right.include(column, limit, context)?
            {
                return Ok(None);
            }
        }
        let first = left.axis(prior.map(|directory| &directory.first));
        let second =
            paired.then(|| right.axis(prior.and_then(|directory| directory.second.as_ref())));
        let Some(len) = first
            .slots
            .checked_mul(second.as_ref().map_or(1, |axis| axis.slots))
            .filter(|&len| len <= limit)
        else {
            return Ok(None);
        };
        if !has_headroom(context.memory(), bytes::<u32>(len)?) {
            return Ok(None);
        }
        let Some(mut slots) = ReservedVec::try_with_capacity(context.memory(), len)? else {
            return Ok(None);
        };
        for start in (0..len).step_by(4096) {
            context.check_cancelled()?;
            slots.values.resize((start + 4096).min(len), 0_u32);
        }
        let mut directory = Self {
            first,
            second,
            slots,
            rows: 0,
        };
        for (start, batch) in table.batches() {
            let keys = Columns::bind(batch)
                .ok_or_else(|| failed("retained integer keys changed"))?
                .values();
            for row in 0..batch.len() {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let ordinal = start + row;
                let assigned = directory.intern(&keys, row, ordinal, || Ok(()))?;
                if assigned != ordinal {
                    return Err(failed("retained integer keys must be unique"));
                }
            }
        }
        context.check_cancelled()?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.integer_directory_builds += 1;
            counts.integer_directory_seed_rows += table.rows() as u64;
        });
        Ok(Some(directory))
    }

    fn covers(&self, keys: Columns<'_>, context: &NativeExecutionContext<'_>) -> Result<bool> {
        if !self.first.covers(keys.first, context)? {
            return Ok(false);
        }
        match (&self.second, keys.second) {
            (Some(axis), Some(values)) => axis.covers(values, context),
            (None, None) => Ok(true),
            _ => Ok(false),
        }
    }

    #[inline]
    fn slot(&self, keys: &Bound<'_>, row: usize) -> Result<Option<usize>> {
        let Some(first) = self.first.position(ordinal(keys.first, row)?) else {
            return Ok(None);
        };
        match (&self.second, keys.second) {
            (None, None) => Ok(Some(first)),
            (Some(axis), Some(values)) => {
                let second = axis.position(ordinal(values, row)?);
                Ok(second.map(|second| first * axis.slots + second))
            }
            _ => Err(failed("integer membership arity changed")),
        }
    }

    pub(super) fn contains(&self, keys: &Bound<'_>, row: usize) -> Result<bool> {
        Ok(self
            .slot(keys, row)?
            .is_some_and(|slot| self.slots.values[slot] != 0))
    }

    pub(super) fn intern(
        &mut self,
        keys: &Bound<'_>,
        row: usize,
        ordinal: usize,
        admit: impl FnOnce() -> Result<()>,
    ) -> Result<usize> {
        let slot = self
            .slot(keys, row)?
            .ok_or_else(|| failed("integer key escaped its checked domain"))?;
        let entry = &mut self.slots.values[slot];
        if *entry != 0 {
            return Ok((*entry - 1) as usize);
        }
        if ordinal != self.rows {
            return Err(failed("integer group ordinal differs from insertion order"));
        }
        // Every slot represents one key. MAX_SLOTS bounds the next ordinal.
        admit()?;
        self.rows += 1;
        *entry = u32::try_from(self.rows).expect("bounded integer slots");
        Ok(ordinal)
    }
}

impl Index {
    pub(super) fn new(memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self::Hash {
            index: RowIndex::for_set(memory)?,
            next_review: Review::FIRST,
        })
    }

    pub(super) fn ensure_building(&self) -> Result<()> {
        match self {
            Self::Hash { index, .. } => index.ensure_building(),
            Self::Direct(_) | Self::Ordered(_) => Ok(()),
        }
    }

    pub(super) fn complete_integer_slots(&self, rows: usize) -> Option<(i128, &[u32])> {
        let Self::Direct(directory) = self else {
            return None;
        };
        let (null, values) = directory.slots.values.split_first()?;
        if *null != 0
            || directory.rows != rows
            || directory.second.is_some()
            || values.len() + 1 != directory.first.slots
        {
            return None;
        }
        Some((directory.first.minimum, values))
    }

    pub(super) fn unique_rows(&self) -> usize {
        match self {
            Self::Hash { index, .. } => index.unique_rows(),
            Self::Direct(directory) => directory.rows,
            Self::Ordered(proof) => proof.distinct_keys(),
        }
    }

    /// A monotone prefix has only one open group. An incoming worker can
    /// share the last ordinal, then append consecutive new ones. Check *all*
    /// the incoming keys before changing the caller's selection or mapping.
    /// The retained table remains the authority if any later batch reverses.
    pub(super) fn ordered_groups(
        &mut self,
        batch: &Batch,
        selected: &mut OrderedSelection,
        mapping: &mut ReservedVec<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        const SAMPLE: usize = 128;
        let prefix = match self {
            Self::Ordered(prefix) => *prefix,
            Self::Hash { index, .. } if index.unique_rows() == 0 && batch.len() >= SAMPLE => {
                Sequence::default()
            }
            _ => return Ok(false),
        };
        let Some(keys) = Columns::bind(batch)
            .filter(|columns| columns.second.is_none())
            .and_then(|columns| columns.first.i64_values())
        else {
            return Ok(false);
        };
        if keys.len() != batch.len() {
            return Err(failed("ordered keys differ from the group input extent"));
        }
        if prefix.distinct_keys().checked_add(keys.len()).is_none() {
            return Ok(false);
        }
        let mut proof = prefix;
        for (row, &value) in keys.iter().enumerate() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if proof.observe(value).is_none() {
                return Ok(false);
            }
            // Avoid a full scan just to decline a mostly unique sample.
            // Once admitted, a worker may append entirely unique keys.
            if row + 1 == SAMPLE
                && prefix.distinct_keys() == 0
                && proof.distinct_keys() > SAMPLE - SAMPLE / 8
            {
                return Ok(false);
            }
        }
        let mut previous = prefix.last_key();
        let mut groups = prefix.distinct_keys();
        for (row, &value) in keys.iter().enumerate() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if previous != Some(value) {
                selected.append(row, keys.len() - row, context)?;
                groups += 1;
                previous = Some(value);
            }
            mapping.values.push(groups - 1);
        }
        debug_assert_eq!(groups, proof.distinct_keys());
        *self = Self::Ordered(proof);
        Ok(true)
    }

    // The table itself is a strict ordered index. Check actual retained
    // values, including holes and both signed endpoints, without owning a
    // second copy of the keys.
    pub(super) fn ordered_contains(
        proof: &Sequence,
        table: &Table,
        keys: &Bound<'_>,
        row: usize,
    ) -> Result<bool> {
        if keys.second.is_some() {
            return Err(failed("integer membership arity changed"));
        }
        let Some(value) = ordinal(keys.first, row)? else {
            return Ok(false);
        };
        let (mut first, mut end) = (0, table.rows());
        while first < end {
            let mid = first + (end - first) / 2;
            let (batch, offset) = table.locate_batch(mid)?;
            let key = Columns::bind(batch)
                .and_then(|columns| columns.first.i64_values())
                .and_then(|values| values.get(offset))
                .ok_or_else(|| failed("retained ordered key changed"))?;
            let current = i128::from(*key);
            if current == value {
                return Ok(true);
            }
            if (current < value) == proof.descending() {
                end = mid;
            } else {
                first = mid + 1;
            }
        }
        Ok(false)
    }

    // Re-index only previously published keys. They are already unique,
    // so neither candidates nor a second payload table are needed.
    fn reindex(table: &Table, context: &NativeExecutionContext<'_>) -> Result<Self> {
        let mut index = RowIndex::for_set(context.memory())?;
        let token = context.cancellation();
        for (start, batch) in table.batches() {
            for row in 0..batch.len() {
                let hash = batch
                    .hash(row, true)?
                    .ok_or_else(|| failed("missing integer group hash"))?;
                let ordinal = start + row;
                index
                    .prepare_insert(hash, token, |_| Ok(false))?
                    .insert_unique(ordinal, |assigned| {
                        if assigned != ordinal {
                            return Err(failed("integer index changed retained order"));
                        }
                        Ok(())
                    })?;
            }
        }
        context.check_cancelled()?;
        Ok(Self::Hash {
            index,
            next_review: Review::Done,
        })
    }

    /// Wait for the next real batch before allocating. The first sample
    /// alone may cover only a prefix of an ordered integer domain.
    pub(super) fn review_count_sample(
        &mut self,
        table: &Table,
        input_rows: usize,
        range_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        let groups = table.rows();
        let slots_per_row = 1 + size_of::<u64>() / size_of::<u32>();
        let slots = range_rows.saturating_mul(slots_per_row).min(MAX_SLOTS);
        if let Self::Hash { next_review, .. } = self
            && *next_review == Review::FIRST
            && groups >= FIRST_REVIEW as usize
            && groups <= input_rows
            && input_rows - groups <= input_rows / 8
            && slots > groups.saturating_mul(16)
        {
            *next_review =
                Review::CountSample(u32::try_from(slots).expect("bounded directory size"));
        }
        Ok(())
    }

    pub(super) fn discard_count_sample(&mut self) {
        if let Self::Hash { next_review, .. } = self
            && matches!(next_review, Review::CountSample(_))
        {
            *next_review = Review::FIRST;
        }
    }

    pub(super) fn can_reuse_ordinals(&self, groups: usize) -> bool {
        matches!(self, Self::Hash { next_review, .. } if next_review.allowance(groups).is_none())
    }

    pub(super) fn prepare<'a>(
        &mut self,
        table: &Table,
        batch: Option<&'a Batch>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Columns<'a>>> {
        match self {
            Self::Ordered(_) => {
                // The entire current batch is still pending. Index only
                // distinct published representatives in first-seen order.
                if let Some(columns) = batch.and_then(Columns::bind)
                    && let Some(directory) = Directory::build(table, columns, None, 0, context)?
                {
                    *self = Self::Direct(directory);
                    return Ok(Some(columns));
                }
                *self = Self::reindex(table, context)?;
            }
            Self::Direct(directory) => {
                if let Some(columns) = batch.and_then(Columns::bind) {
                    if directory.covers(columns, context)? {
                        return Ok(Some(columns));
                    }
                    if let Some(next) =
                        Directory::build(table, columns, Some(directory), 0, context)?
                    {
                        *directory = next;
                        return Ok(Some(columns));
                    }
                }
                *self = Self::reindex(table, context)?;
            }
            Self::Hash { next_review, .. } => {
                let Some(allowance) = next_review.allowance(table.rows()) else {
                    return Ok(None);
                };
                // At most one review per doubling, never a scan on every
                // batch of a growing sparse domain.
                *next_review = Review::after(table.rows());
                if let Some(columns) = batch.and_then(Columns::bind)
                    && let Some(directory) =
                        Directory::build(table, columns, None, allowance, context)?
                {
                    *self = Self::Direct(directory);
                    return Ok(Some(columns));
                }
            }
        }
        Ok(None)
    }
}

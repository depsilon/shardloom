//! Physical storage for exact membership. An integer slot names a complete key,
//! never a candidate fingerprint. Only one directory survives a batch boundary.
use super::{Batch, NativeExecutionContext, ReservedVec, Result, RowIndex, Rows, Table, failed};
use crate::local_primitives::{
    NativeNumericOwner,
    native_capacity::{bytes, has_headroom},
    native_relational_keys::KeyColumn,
};
use shardloom_exec::live_memory::LiveMemoryPool;

const FIRST_REVIEW: usize = 1024;
const MAX_SLOTS: usize = 1 << 23;

// Promotion does not allocate an uncharged box for each set.
#[allow(clippy::large_enum_variant)]
pub(super) enum Index {
    Hash { index: RowIndex, next_review: usize },
    Direct(Directory),
}

#[derive(Clone, Copy)]
pub(super) struct Columns<'a> {
    first: &'a NativeNumericOwner,
    second: Option<&'a NativeNumericOwner>,
}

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

#[derive(Clone, Copy)]
struct Axis {
    minimum: i128,
    slots: usize,
}

impl Axis {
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
    fn position(&self, value: Option<i128>) -> Option<usize> {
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
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        // Bound optional memory by actual group count as well as free credit.
        let limit = table.rows().saturating_mul(16).min(MAX_SLOTS);
        let mut left = Bounds::default();
        let mut right = Bounds::default();
        for candidate in std::iter::once(Some(incoming))
            .chain(table.batches().map(|(_, batch)| Columns::bind(batch)))
        {
            context.check_cancelled()?;
            let Some(columns) = candidate else {
                return Ok(None);
            };
            if columns.second.is_some() != incoming.second.is_some()
                || !left.include(columns.first, limit, context)?
            {
                return Ok(None);
            }
            if let Some(column) = columns.second
                && !right.include(column, limit, context)?
            {
                return Ok(None);
            }
        }
        let first = left.axis(prior.map(|directory| &directory.first));
        let second = incoming
            .second
            .map(|_| right.axis(prior.and_then(|directory| directory.second.as_ref())));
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
            let keys =
                Columns::bind(batch).ok_or_else(|| failed("retained integer keys changed"))?;
            for row in 0..batch.len() {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let ordinal = start + row;
                let assigned = directory.intern(keys, row, ordinal, || Ok(()))?;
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
    fn slot(&self, keys: Columns<'_>, row: usize) -> Result<Option<usize>> {
        let Some(first) = self.first.position(keys.first.integer_ordinal(row)?) else {
            return Ok(None);
        };
        match (&self.second, keys.second) {
            (None, None) => Ok(Some(first)),
            (Some(axis), Some(values)) => {
                let second = axis.position(values.integer_ordinal(row)?);
                Ok(second.map(|second| first * axis.slots + second))
            }
            _ => Err(failed("integer membership arity changed")),
        }
    }

    pub(super) fn contains(&self, keys: Columns<'_>, row: usize) -> Result<bool> {
        Ok(self
            .slot(keys, row)?
            .is_some_and(|slot| self.slots.values[slot] != 0))
    }

    pub(super) fn intern(
        &mut self,
        keys: Columns<'_>,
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
            next_review: FIRST_REVIEW,
        })
    }

    pub(super) fn ensure_building(&self) -> Result<()> {
        match self {
            Self::Hash { index, .. } => index.ensure_building(),
            Self::Direct(_) => Ok(()),
        }
    }

    pub(super) fn unique_rows(&self) -> usize {
        match self {
            Self::Hash { index, .. } => index.unique_rows(),
            Self::Direct(directory) => directory.rows,
        }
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
            next_review: usize::MAX,
        })
    }

    pub(super) fn prepare<'a>(
        &mut self,
        table: &Table,
        batch: Option<&'a Batch>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Columns<'a>>> {
        match self {
            Self::Direct(directory) => {
                if let Some(columns) = batch.and_then(Columns::bind) {
                    if directory.covers(columns, context)? {
                        return Ok(Some(columns));
                    }
                    if let Some(next) = Directory::build(table, columns, Some(directory), context)?
                    {
                        *directory = next;
                        return Ok(Some(columns));
                    }
                }
                *self = Self::reindex(table, context)?;
            }
            Self::Hash { next_review, .. } if table.rows() >= *next_review => {
                // At most one review per doubling, never a scan on every
                // batch of a growing sparse domain.
                *next_review = table.rows().saturating_mul(2);
                if let Some(columns) = batch.and_then(Columns::bind)
                    && let Some(directory) = Directory::build(table, columns, None, context)?
                {
                    *self = Self::Direct(directory);
                    return Ok(Some(columns));
                }
            }
            Self::Hash { .. } => {}
        }
        Ok(None)
    }
}

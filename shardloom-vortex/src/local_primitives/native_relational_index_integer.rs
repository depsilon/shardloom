//! Direct addressing by exact entry number. A partial directory supplies
//! positive hits. A complete directory can also prove absence.

use super::super::{
    native_capacity::{bytes, has_headroom},
    native_relational_batch::{Table, failed},
    native_relational_keys::KeyColumn,
    native_relational_matches::IntegerKey,
};
use super::{EMPTY, Ordinals, ReservedVec, Result, RowIndex};
use crate::resident_session::NativeExecutionContext;

pub(in super::super) const MIN_KEYS: usize = 128;

// A first page bounds the reservation, never the legal domain. Rehashing
// moves buckets, but each entry keeps its ordinal for the life of the build.
// Empty, out-of-page and unrepresentable entries keep using the exact index.
pub(super) struct BuildSlots {
    minimum: i64,
    entries: ReservedVec<u32>,
}

impl BuildSlots {
    pub(super) fn prepare(
        key: &KeyColumn,
        summary: bool,
        memory: &shardloom_exec::live_memory::LiveMemoryPool,
        cancellation: &shardloom_exec::compute_pool::CancellationToken,
    ) -> Result<Option<Self>> {
        const MAX_SLOTS: usize = 1 << 20;
        let KeyColumn::Numeric(owner) = key else {
            return Ok(None);
        };
        let Some((values, valid)) = owner.i64_values_with_validity() else {
            return Ok(None);
        };
        // Avoid a second pass on small or ordered pages. This sample only
        // controls allocation. It is never evidence for logical ordering.
        if values.len() < 1024
            || !values[..64]
                .windows(2)
                .enumerate()
                .any(|(i, pair)| pair[0] > pair[1] && valid.value(i) && valid.value(i + 1))
        {
            return Ok(None);
        }
        // A summary can consume several delivery pages from one read
        // before the full set of keys is known. Allow four pages of the
        // ordinary sizing estimate. The pool limit still applies here,
        // and sealing checks density against the actual distinct count.
        let pages = if summary { 4 } else { 1 };
        let limit = values.len().saturating_mul(pages * 32).min(MAX_SLOTS);
        let Some((low, span)) = owner.bounded_integer_range(limit, cancellation)? else {
            return Ok(None);
        };
        // Leave room at both edges for keys omitted by the first page.
        let len = (span + span.div_ceil(16)).min(limit);
        let minimum = i64::try_from(low - ((len - span) / 2) as i128).unwrap_or(i64::MIN);
        if !has_headroom(memory, bytes::<u32>(len)?) {
            return Ok(None);
        }
        let Some(mut entries) = ReservedVec::try_with_capacity(memory, len)? else {
            return Ok(None);
        };
        while entries.values.len() < len {
            cancellation.check()?;
            entries
                .values
                .resize((entries.values.len() + 4096).min(len), u32::MAX);
        }
        Ok(Some(Self { minimum, entries }))
    }

    fn offset(&self, key: i64) -> Option<usize> {
        usize::try_from(i128::from(key) - i128::from(self.minimum)).ok()
    }

    pub(super) fn entry(&self, key: i64) -> Option<usize> {
        let entry = *self.entries.values.get(self.offset(key)?)?;
        (entry != u32::MAX).then_some(entry as usize)
    }

    pub(super) fn slot(&mut self, key: i64) -> Option<&mut u32> {
        let offset = self.offset(key)?;
        self.entries.values.get_mut(offset)
    }

    pub(super) fn capacity(&self) -> usize {
        self.entries.values.capacity()
    }

    pub(super) fn remember(&mut self, key: i64, entry: usize) {
        if let Some(slot) = self.slot(key)
            && let Ok(entry) = u32::try_from(entry)
        {
            *slot = entry;
        }
    }
}

pub(in super::super) enum Directory {
    Ordered(Ordinals),
    Runs(std::sync::Arc<super::runs::Runs>),
    Slots {
        minimum: i64,
        entries: ReservedVec<usize>,
    },
}

impl Directory {
    pub(in super::super) fn entry(&self, value: i64) -> Option<usize> {
        #[cfg(feature = "native-plan-observation")]
        crate::native_physical_observation::record_probe(|p| {
            p.directory_lookups = p.directory_lookups.saturating_add(1);
        });
        match self {
            Self::Ordered(order) => order.entry(value),
            Self::Runs(runs) => runs.entry(value),
            Self::Slots { minimum, entries } => {
                usize::try_from(i128::from(value) - i128::from(*minimum))
                    .ok()
                    .and_then(|offset| entries.values.get(offset).copied())
                    .filter(|entry| *entry != EMPTY)
            }
        }
    }
}

pub(in super::super) enum Admission {
    Shape,
    Small,
    Range,
    Memory,
    Admitted(Directory),
}

impl Directory {
    pub(in super::super) fn from_order(index: &RowIndex) -> Option<Self> {
        index
            .ordinals()
            .map(Self::Ordered)
            .or_else(|| index.runs().cloned().map(Self::Runs))
    }

    pub(in super::super) fn prepare(
        right: &Table,
        index: &RowIndex,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Admission> {
        context.check_cancelled()?;
        if let Some(directory) = Self::from_order(index) {
            return Ok(Admission::Admitted(directory));
        }
        let keys = index.unique_rows();
        if keys < MIN_KEYS {
            return Ok(Admission::Small);
        }
        // Prove the actual build domain from each existing typed representative.
        let mut minimum = i64::MAX;
        let mut maximum = i64::MIN;
        for (entry, row) in index.representative_rows() {
            if entry.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(value) = representative(right, row)? else {
                return Ok(Admission::Shape);
            };
            minimum = minimum.min(value);
            maximum = maximum.max(value);
        }
        // Widen before subtraction: MIN..MAX is a legitimate sparse decline.
        let Ok(span) = usize::try_from(i128::from(maximum) - i128::from(minimum) + 1) else {
            return Ok(Admission::Range);
        };
        if span as u128 > keys as u128 * 2 {
            return Ok(Admission::Range);
        }
        let capacity = bytes::<usize>(span)?;
        if !index.has_adaptive_headroom(capacity) {
            return Ok(Admission::Memory);
        }
        let Some(mut entries) = ReservedVec::try_with_capacity(context.memory(), span)? else {
            return Ok(Admission::Memory);
        };
        entries.values.resize(span, EMPTY);
        for (entry, row) in index.representative_rows() {
            if entry.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let value = representative(right, row)?
                .ok_or_else(|| failed("integer join build domain changed during admission"))?;
            let offset = usize::try_from(i128::from(value) - i128::from(minimum))
                .map_err(|_| failed("integer join directory offset overflow"))?;
            let slot = entries
                .values
                .get_mut(offset)
                .ok_or_else(|| failed("integer join key exceeds its completed bounds"))?;
            if *slot != EMPTY {
                return Err(failed("integer join directory repeats a distinct key"));
            }
            *slot = entry;
        }
        context.check_cancelled()?;
        Ok(Admission::Admitted(Self::Slots { minimum, entries }))
    }
}

pub(in super::super) fn representative(right: &Table, row: usize) -> Result<Option<i64>> {
    let (batch, local) = right.locate_batch(row)?;
    let Some(key) = IntegerKey::bind(batch)? else {
        return Ok(None);
    };
    let value = key
        .value(local)
        .ok_or_else(|| failed("integer join index retained a null representative"))?;
    Ok(Some(value))
}

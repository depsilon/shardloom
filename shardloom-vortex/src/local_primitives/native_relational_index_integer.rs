//! Direct addressing into a complete native index. The directory borrows the
//! index's exact entry numbers, never representative positions or hash values.

use super::super::{
    native_capacity::bytes,
    native_relational_batch::{Table, failed},
    native_relational_matches::IntegerKey,
};
use super::{EMPTY, Ordinals, ReservedVec, Result, RowIndex};
use crate::resident_session::NativeExecutionContext;

pub(in super::super) const MIN_KEYS: usize = 128;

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

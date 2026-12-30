//! The group index is append-only. Carry only exact integer offsets and
//! its own published ordinals. Each frame supplies its current values,
//! validity and positions.

use super::{
    Directory, Domain, Field, KeyColumn, KeyLookupCache, KeyView, ReservedVec, Result, bytes,
    has_headroom, inline,
};
use crate::resident_session::NativeExecutionContext;

/// Offset zero represents SQL NULL. Empty slots and values outside either
/// sampled axis always consult the original exact group index.
struct Axis {
    min: i128,
    slots: usize,
}

pub(in crate::local_primitives) struct IntegerGroups {
    first: Axis,
    second: Axis,
    groups: ReservedVec<usize>,
}

impl<'a> Field<'a> {
    pub(super) fn sampled(view: KeyView<'a>, min: i128, slots: usize) -> Self {
        let domain = match view.flat() {
            Some((KeyColumn::Numeric(owner), positions)) if owner.is_integer() => {
                Domain::Selected {
                    values: owner.bind_column(),
                    positions,
                    min,
                }
            }
            _ => Domain::Sampled { view, min },
        };
        Self { domain, slots }
    }

    fn axis(self) -> Option<Axis> {
        let (Domain::Sampled { min, .. } | Domain::Selected { min, .. }) = self.domain else {
            return None;
        };
        Some(Axis {
            min,
            slots: self.slots,
        })
    }
}

impl KeyLookupCache<'_> {
    pub(in crate::local_primitives) fn into_integer_groups(self) -> Option<IntegerGroups> {
        let Self::Directory(Directory {
            first,
            second: Some(second),
            groups,
        }) = self
        else {
            return None;
        };
        Some(IntegerGroups {
            first: first.axis()?,
            second: second.axis()?,
            groups,
        })
    }
}

impl IntegerGroups {
    pub(in crate::local_primitives) fn bind<'a>(
        self,
        first: KeyView<'a>,
        second: KeyView<'a>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<KeyLookupCache<'a>>> {
        context.check_cancelled()?;
        let rows = first.len();
        let slots = self.groups.values.len();
        if rows != second.len()
            || !inline::candidate(rows, 2)
            || slots > rows / 4
            || !has_headroom(context.memory(), bytes::<usize>(slots.max(8))?)
        {
            return Ok(None);
        }
        // The owning RowSet has already required two logical integer
        // fields. No pointer, dictionary code or source ordinal crosses
        // this boundary. A different minimum is harmless, even if it is
        // exactly one below the sampled interval.
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.key_cache_batches += 1;
        });
        Ok(Some(KeyLookupCache::Directory(Directory {
            first: Field::sampled(first, self.first.min, self.first.slots),
            second: Some(Field::sampled(second, self.second.min, self.second.slots)),
            groups: self.groups,
        })))
    }
}

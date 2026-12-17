//! Optional direct addressing into the existing sealed, duplicate-preserving index.

use super::super::{
    native_capacity::bytes,
    native_relational_index::Ordinals,
    native_relational_matches::{IntegerKey, ProbeRows},
};
use super::{
    DType, Kind, NativeExecutionContext, ReservedVec, Result, RowIndex, Spec, Table, failed,
};

const MIN_KEYS: usize = 128;
const EMPTY: usize = usize::MAX;

#[derive(Default)]
pub(super) struct State {
    considered: bool,
    directory: Option<Directory>,
}

fn signed_probe(spec: &Spec, left_fields: &[(String, DType)]) -> bool {
    spec.left_keys.len() == 1
        && left_fields.iter().any(|(name, dtype)| {
            name == &spec.left_keys[0]
                && matches!(dtype, DType::Primitive(vortex::array::dtype::PType::I64, _))
        })
}

fn eligible(spec: &Spec) -> bool {
    matches!(
        spec.kind,
        Kind::Inner | Kind::Left | Kind::Right | Kind::Full
    ) && spec.asof.is_none()
        && spec.condition.is_none()
        && spec.left_keys.len() == 1
        && spec.right_keys.len() == 1
}

/// The binder supplies only the probe type. The completed build must prove
/// every entry against its own key before it can replace a hash filter.
pub(super) fn checked_ordinals(
    spec: &Spec,
    right: &Table,
    index: &RowIndex,
    left_fields: Option<&[(String, DType)]>,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Ordinals>> {
    let membership = spec.short_circuit()
        && spec.condition.is_none()
        && spec.asof.is_none()
        && spec.right_keys.len() == 1;
    if !(eligible(spec) || membership)
        || !left_fields.is_some_and(|fields| signed_probe(spec, fields))
    {
        return Ok(None);
    }
    index.prove_ordinals(|row| representative(right, row), context.cancellation())
}

/// A contiguous sequence of physical rows can lend the sealed index its
/// row number directly. Nothing is published until the join seals the build.
#[derive(Default)]
pub(super) struct Sequence(Option<Ordinals>);

impl Sequence {
    pub(super) fn bind(spec: &Spec, fields: &[(String, DType)]) -> Option<Self> {
        (eligible(spec) && signed_probe(spec, fields)).then(Self::default)
    }

    pub(super) fn completed(
        &self,
        spec: &Spec,
        fields: Option<&[(String, DType)]>,
        rows: usize,
    ) -> Option<Ordinals> {
        self.0
            .filter(|_| rows >= MIN_KEYS && fields.is_some_and(|f| signed_probe(spec, f)))
    }

    /// Check every key once. The last verified key anchors the direction
    /// across boundaries. A one-row prefix still permits either direction.
    pub(super) fn extend(
        &mut self,
        batch: &super::Batch,
        start: usize,
        end: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        if end <= start || batch.array.len() != end - start || (start == 0) != self.0.is_none() {
            return Err(failed(
                "consecutive join keys lost their retained row boundary",
            ));
        }
        let Some(key) = IntegerKey::bind(batch)? else {
            return Ok(false);
        };
        let first = self.0.map(Ordinals::first).or_else(|| key.value(0));
        let Some((first, last)) = first.zip(key.value(end - start - 1)) else {
            return Ok(false);
        };
        let Some(next) = Ordinals::spanning(first, last, end) else {
            return Ok(false);
        };
        if let Some(previous) = self.0
            && next.entry(previous.last()) != start.checked_sub(1)
        {
            return Ok(false);
        }
        for local in 0..end - start {
            if local.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if key.value(local).and_then(|v| next.entry(v)) != Some(start + local) {
                return Ok(false);
            }
        }
        self.0 = Some(next);
        Ok(true)
    }
}

enum Directory {
    Ordered(Ordinals),
    Slots {
        minimum: i64,
        entries: ReservedVec<usize>,
    },
}

impl Directory {
    fn entry(&self, value: i64) -> Option<usize> {
        match self {
            Self::Ordered(order) => order.entry(value),
            Self::Slots { minimum, entries } => {
                usize::try_from(i128::from(value) - i128::from(*minimum))
                    .ok()
                    .and_then(|offset| entries.values.get(offset).copied())
                    .filter(|entry| *entry != EMPTY)
            }
        }
    }
}

enum Admission {
    Shape,
    Small,
    Range,
    Memory,
    Admitted(Directory),
}

impl State {
    pub(super) fn prepare_from_fields(
        &mut self,
        spec: &Spec,
        right: &Table,
        index: &RowIndex,
        left_fields: &[(String, DType)],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if self.considered || right.rows() == 0 {
            return Ok(());
        }
        let left_is_i64 = signed_probe(spec, left_fields);
        self.prepare(spec, right, index, left_is_i64, context)
    }

    pub(super) fn prepare_once(
        &mut self,
        spec: &Spec,
        right: &Table,
        index: &RowIndex,
        left: &impl ProbeRows,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if self.considered || left.len() == 0 {
            return Ok(());
        }
        let left_is_i64 = spec.left_keys.len() == 1 && IntegerKey::bind(left)?.is_some();
        self.prepare(spec, right, index, left_is_i64, context)
    }

    fn prepare(
        &mut self,
        spec: &Spec,
        right: &Table,
        index: &RowIndex,
        left_is_i64: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.considered = true;
        let admission = Directory::prepare(spec, right, index, left_is_i64, context)?;
        self.install(index, admission);
        Ok(())
    }

    /// The sealed membership index remains the authority for all physical
    /// representations. Only its exact ordinal proof can replace a lookup.
    pub(super) fn reuse_membership(&mut self, index: &RowIndex) {
        if let Some(order) = index.ordinals() {
            self.considered = true;
            self.install(index, Admission::Admitted(Directory::Ordered(order)));
        }
    }

    fn install(&mut self, index: &RowIndex, admission: Admission) {
        #[cfg(not(test))]
        let _ = index;
        #[cfg(test)]
        super::super::native_relational_join_cost::integer_lookup_record(|work| {
            work.considered += 1;
            work.build_keys += index.unique_rows() as u64;
            match &admission {
                Admission::Shape => work.declined_shape += 1,
                Admission::Small => work.declined_small += 1,
                Admission::Range => work.declined_range += 1,
                Admission::Memory => work.declined_memory += 1,
                Admission::Admitted(directory) => {
                    work.admitted += 1;
                    if let Directory::Slots { entries, .. } = directory {
                        work.directory_slots += entries.values.len() as u64;
                        work.retained_bytes += bytes::<usize>(entries.values.len()).unwrap();
                    }
                }
            }
        });
        if let Admission::Admitted(directory) = admission {
            self.directory = Some(directory);
        }
    }

    pub(super) fn probe<'a>(&'a self, left: &'a impl ProbeRows) -> Result<Option<Probe<'a>>> {
        let Some(directory) = &self.directory else {
            return Ok(None);
        };
        // A changed physical key domain retains ordinary native lookup for
        // that batch. It never reconstructs or mutates the completed directory.
        let Some(key) = IntegerKey::bind(left)? else {
            return Ok(None);
        };
        Ok(Some(Probe {
            directory,
            key,
            #[cfg(test)]
            work: std::cell::Cell::new((0, 0, 0)),
        }))
    }
}

impl Directory {
    fn prepare(
        spec: &Spec,
        right: &Table,
        index: &RowIndex,
        left_is_i64: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Admission> {
        context.check_cancelled()?;
        if !eligible(spec) || !left_is_i64 {
            return Ok(Admission::Shape);
        }
        if let Some(ordinals) = index.ordinals() {
            return Ok(Admission::Admitted(Self::Ordered(ordinals)));
        }
        let keys = index.unique_rows();
        if keys < MIN_KEYS {
            return Ok(Admission::Small);
        }
        // Ordinary joins do not populate membership-only right_key_fields.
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

fn representative(right: &Table, row: usize) -> Result<Option<i64>> {
    let (batch, local) = right.locate_batch(row)?;
    let Some(key) = IntegerKey::bind(batch)? else {
        return Ok(None);
    };
    let value = key
        .value(local)
        .ok_or_else(|| failed("integer join index retained a null representative"))?;
    Ok(Some(value))
}

pub(super) struct Probe<'a> {
    directory: &'a Directory,
    key: IntegerKey<'a>,
    #[cfg(test)]
    work: std::cell::Cell<(u64, u64, u64)>,
}

impl Probe<'_> {
    pub(super) fn entry(&self, row: usize) -> Option<usize> {
        let value = self.key.value(row);
        let entry = value.and_then(|value| self.directory.entry(value));
        #[cfg(test)]
        {
            let (rows, nulls, matches) = self.work.get();
            self.work.set((
                rows + 1,
                nulls + u64::from(value.is_none()),
                matches + u64::from(entry.is_some()),
            ));
        }
        entry
    }
}

#[cfg(test)]
impl Drop for Probe<'_> {
    fn drop(&mut self) {
        let (rows, nulls, matches) = self.work.get();
        super::super::native_relational_join_cost::integer_lookup_record(|work| {
            work.probe_batches += 1;
            work.probe_rows += rows;
            work.null_rows += nulls;
            work.matched_rows += matches;
        });
    }
}

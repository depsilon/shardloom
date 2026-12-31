//! Optional direct addressing into the existing sealed, duplicate-preserving index.

#[cfg(test)]
use super::super::native_capacity::bytes;
use super::super::{
    native_relational_index::{
        Ordinals,
        integer::{Admission, Directory, representative},
    },
    native_relational_matches::{IntegerKey, Operand, ProbeRows},
};
use super::{DType, Kind, NativeExecutionContext, Result, RowIndex, Spec, Table};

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

pub(super) fn admits_sequence(spec: &Spec, fields: &[(String, DType)]) -> bool {
    eligible(spec) && signed_probe(spec, fields)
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
        let admission = if eligible(spec) && left_is_i64 {
            Directory::prepare(right, index, context)?
        } else {
            context.check_cancelled()?;
            Admission::Shape
        };
        self.install(index, admission);
        Ok(())
    }

    /// The sealed membership index remains the authority for all physical
    /// representations. Only its exact interval or run proof replaces a lookup.
    pub(super) fn reuse_membership(&mut self, index: &RowIndex) {
        if let Some(directory) = Directory::from_order(index) {
            self.considered = true;
            self.install(index, Admission::Admitted(directory));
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

    pub(super) fn directory(&self) -> Option<&Directory> {
        self.directory.as_ref()
    }

    pub(super) fn probe<'a>(&'a self, left: &'a impl ProbeRows) -> Result<Option<Probe<'a>>> {
        let Some(directory) = &self.directory else {
            return Ok(None);
        };
        // A changed physical key domain retains ordinary native lookup for
        // that batch. It never reconstructs or mutates the completed directory.
        let Some(key) = Operand::probe(left)? else {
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

pub(super) struct Probe<'a> {
    directory: &'a Directory,
    key: Operand<'a>,
    #[cfg(test)]
    work: std::cell::Cell<(u64, u64, u64)>,
}

impl Probe<'_> {
    pub(super) fn visit(
        &self,
        rows: std::ops::Range<usize>,
        context: &NativeExecutionContext<'_>,
        mut apply: impl FnMut(usize, Option<usize>) -> Result<()>,
    ) -> Result<()> {
        use super::probe::visit_rows;

        let mut next = |row, value: Option<i64>| {
            let entry = value.and_then(|key| self.directory.entry(key));
            #[cfg(test)]
            {
                let (rows, nulls, matches) = self.work.get();
                self.work.set((
                    rows + 1,
                    nulls + u64::from(value.is_none()),
                    matches + u64::from(entry.is_some()),
                ));
            }
            apply(row, entry)
        };
        // Resolve the key representation before walking the page. Both
        // selected and multi-owner keys retain their original coordinates.
        if let Operand::Flat(key) = &self.key {
            if let Some(values) = key.dense_values() {
                #[cfg(test)]
                super::super::native_relational_join_cost::integer_lookup_record(|work| {
                    work.dense_pages += 1;
                });
                return visit_rows(rows, context, |row| next(row, Some(values[row])));
            }
            return visit_rows(rows, context, |row| next(row, key.value(row)));
        }
        visit_rows(rows, context, |row| next(row, self.key.value(row)?))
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

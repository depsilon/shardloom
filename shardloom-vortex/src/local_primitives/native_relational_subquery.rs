//! SQL subquery predicates and cardinality-checked values over native row owners.

use super::{
    logical_field_from_native_array,
    native_capacity::ReservedVec,
    native_local_selection::LocalSelection,
    native_relational_batch::{Batch, SourceRow, Table, failed, take_column},
    native_relational_expression::Expression,
    native_relational_index::{
        RowIndex,
        integer::{Admission, Directory},
    },
    native_relational_matches::IntegerKey,
    native_relational_set::SharedRef,
    result_batch, vortex_error,
};
use crate::{
    relational_query::VortexRelationalQuantifier as Quantifier,
    resident_session::NativeExecutionContext,
};
use shardloom_core::{ComparisonOp, Result};
use shardloom_exec::live_memory::LiveMemoryPool;
use std::{cmp::Ordering, sync::OnceLock};
use vortex::array::{
    ArrayRef,
    arrays::StructArray,
    dtype::{DType, FieldNames},
    memory::HostMemorySessionExt as _,
    validity::Validity,
};

#[path = "native_relational_subquery_ready.rs"]
mod ready;
#[cfg(all(test, feature = "vortex-write"))]
pub(crate) use ready::spill::BEFORE_CACHE_HIT;
pub(super) use ready::{Ready, Report};

pub(super) enum Kind {
    In,
    Quantified {
        comparison: ComparisonOp,
        quantifier: Quantifier,
    },
    Exists,
    Scalar {
        column: String,
    },
}

pub(super) struct Spec {
    pub(super) kind: Kind,
    pub(super) guard: Option<Expression>,
    // Fields stay in observable validation order, including the last marker.
    pub(super) fields: Vec<(String, DType)>,
    pub(super) retained: Option<Vec<bool>>,
    pub(super) left_keys: Vec<String>,
    pub(super) right_keys: Vec<String>,
    pub(super) correlation: usize,
    pub(super) negated: bool,
}

pub(super) struct Subquery<'a> {
    spec: SharedRef<'a, Spec>,
    right: Table,
    correlation: RowIndex,
    matches: RowIndex,
    nullable: ReservedVec<usize>,
    integer: OnceLock<Result<Admission>>,
}

/// Per-outer-batch results. Scalar values remain native columns in outer order;
/// the existing retained-payload owner compacts them for bounded delivery.
pub(super) enum Results {
    Predicate(result_batch::BooleanOutput),
    Scalar(ReservedVec<Option<ArrayRef>>),
}

impl Results {
    pub(super) fn new(
        spec: &Spec,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        if matches!(spec.kind, Kind::Scalar { .. }) {
            let mut values = ReservedVec::new(context.memory())?;
            values.reserve(rows)?;
            values.values.resize(rows, None);
            Ok(Self::Scalar(values))
        } else {
            let dtype = spec.output_dtype()?;
            if !matches!(dtype, DType::Bool(_)) {
                return Err(failed("subquery predicate requires a Boolean output"));
            }
            // Inactive EXISTS rows start false. The other predicates start
            // unknown. Guarded rows can be visited in any physical order.
            let values = result_batch::BooleanOutput::new(
                dtype.is_nullable(),
                rows,
                spec.inactive_value(),
                &context.native_session().host_allocator(),
            )?;
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|work| {
                work.subquery_marker_rows += rows as u64;
                work.subquery_marker_bytes +=
                    rows.div_ceil(8) as u64 * (1 + u64::from(dtype.is_nullable()));
            });
            Ok(Self::Predicate(values))
        }
    }

    pub(super) fn finish(
        self,
        spec: &Spec,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        match self {
            Self::Predicate(values) => {
                let column = values.finish(&context.native_session().host_allocator())?;
                spec.append(input, column, context)
            }
            Self::Scalar(mut values) => {
                let column = super::native_payload::retained_column(
                    spec.output_dtype()?,
                    input.len(),
                    context,
                    |row| Ok(values.values[row].take()),
                )?;
                spec.append(input, column, context)
            }
        }
    }
}

impl<'a> Subquery<'a> {
    pub(super) fn new(spec: &'a Spec, memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            spec: SharedRef::Borrowed(spec),
            right: Table::new(memory)?,
            correlation: RowIndex::new(memory)?,
            matches: RowIndex::new(memory)?,
            nullable: ReservedVec::new(memory)?,
            integer: OnceLock::new(),
        })
    }

    pub(super) fn build(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if matches!(self.spec.kind, Kind::Scalar { .. }) {
            context.check_cancelled()?;
            if array.len() > 1 || (array.len() == 1 && self.right.rows() != 0) {
                return Err(failed(
                    "scalar subquery cardinality violation: more than one row",
                ));
            }
            if array.is_empty() {
                return Ok(());
            }
            self.right.push(Batch::new(array, &[], context)?)?;
            return context.check_cancelled();
        }
        self.integer.take();
        let batch = Batch::new(array, &self.spec.right_keys, context)?;
        let rows = self.right.push(batch)?;
        if rows.is_empty() {
            return context.check_cancelled();
        }
        // The pushed range belongs to one batch. Keep global coordinates
        // in the index and avoid relocating each row to read the same keys.
        let (batch, _) = self.right.locate_batch(rows.start)?;
        for (local, row) in rows.enumerate() {
            if local.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let (prefix, exact) = batch.membership_hashes(local, self.spec.correlation)?;
            if self.spec.correlation > 0 {
                let Some(hash) = prefix else {
                    continue;
                };
                let equal = |old| {
                    self.right
                        .equal_prefix(row, old, self.spec.correlation, false)
                };
                if matches!(self.spec.kind, Kind::Exists) {
                    self.correlation
                        .insert_unique(hash, row, context.cancellation(), equal)?;
                } else {
                    // Correlated row comparisons still need every candidate.
                    self.correlation
                        .insert(hash, row, context.cancellation(), equal)?;
                }
            }
            if matches!(self.spec.kind, Kind::In) {
                if let Some(hash) = exact {
                    self.matches
                        .insert_unique(hash, row, context.cancellation(), |old| {
                            self.right.equal(row, old, false)
                        })?;
                } else if self.spec.correlation == 0
                    && (!self.spec.single_membership() || self.nullable.values.is_empty())
                {
                    self.nullable.push(row)?;
                }
            }
        }
        context.check_cancelled()
    }

    fn broadcast_scalar(
        &self,
        column: &str,
        array: &ArrayRef,
        selected: &LocalSelection,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let mut rows = ReservedVec::new(context.memory())?;
        rows.reserve(array.len())?;
        rows.values.resize(array.len(), SourceRow::default());
        if self.right.rows() == 1 {
            let first = SourceRow::new(Some(0))?;
            for row in selected.iter() {
                rows.values[row] = first;
            }
        }
        let value = self.right.gather(&rows.values, true, context)?.column(
            column,
            self.spec.output_dtype()?,
            context,
        )?;
        self.spec.append(array, value, context)
    }

    /// Compact a selected scalar into an owned one-value native column so its
    /// inner execution can release all unrelated buffers before the next row.
    pub(super) fn scalar_value(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ArrayRef>> {
        let Kind::Scalar { column } = &self.spec.kind else {
            return Err(failed("scalar value requested from a predicate subquery"));
        };
        if self.right.rows() == 0 {
            return Ok(None);
        }
        self.right
            .gather(&[Some(0)], true, context)?
            .column(column, self.spec.output_dtype()?, context)
            .map(Some)
    }

    /// Do not reserve a directory for an inactive guard or an empty probe.
    /// The first real key can prepare it once for every reader of this build.
    fn bind_membership<'b>(
        &self,
        left: &'b Batch,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<IntegerKey<'b>>> {
        if !self.spec.single_membership()
            || matches!(self.integer.get(), Some(Ok(decision)) if !matches!(decision, Admission::Admitted(_)))
        {
            return Ok(None);
        }
        let Some(key) = IntegerKey::bind(left)? else {
            return Ok(None);
        };
        let decision = self
            .integer
            .get_or_init(|| {
                let admission = Directory::prepare(&self.right, &self.matches, context)?;
                #[cfg(all(test, debug_assertions))]
                super::native_relational_observation::record(|work| {
                    work.membership_directories +=
                        u64::from(matches!(admission, Admission::Admitted(_)));
                });
                Ok(admission)
            })
            .as_ref()
            .map_err(Clone::clone)?;
        Ok(matches!(decision, Admission::Admitted(_)).then_some(key))
    }

    fn result(
        &self,
        left: &Batch,
        row: usize,
        key: Option<&IntegerKey<'_>>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<bool>> {
        context.check_cancelled()?;
        if matches!(self.spec.kind, Kind::Scalar { .. }) {
            return Err(failed("scalar subquery cannot produce a predicate value"));
        }
        let value = if let (Some(key), Some(Ok(Admission::Admitted(directory)))) =
            (key, self.integer.get())
        {
            // A directory proves a nonempty, complete single-column domain.
            // One null on either side makes a miss UNKNOWN, never a match.
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|work| work.membership_direct_probes += 1);
            match key.value(row) {
                Some(value) if directory.entry(value).is_some() => Some(true),
                other => self.single_miss(other.is_some()),
            }
        } else {
            self.evaluate(left, row, context)?
        };
        Ok(if self.spec.negated {
            value.map(|value| !value)
        } else {
            value
        })
    }

    // Empty is FALSE even for NULL IN (). Otherwise a single null
    // witness on either side suffices, including for the integer directory.
    fn single_miss(&self, present: bool) -> Option<bool> {
        (self.right.rows() == 0 || (present && self.nullable.values.is_empty())).then_some(false)
    }

    fn evaluate(
        &self,
        left: &Batch,
        row: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<bool>> {
        let (prefix, exact_hash) = left.membership_hashes(row, self.spec.correlation)?;
        let correlation = if self.spec.correlation > 0 {
            let Some(hash) = prefix else {
                return Ok(Some(self.empty()));
            };
            let entry = self
                .correlation
                .find(hash, context.cancellation(), |right| {
                    self.right
                        .equal_prefix_batch(right, left, row, self.spec.correlation, false)
                })?;
            let Some(entry) = entry else {
                return Ok(Some(self.empty()));
            };
            Some(entry)
        } else {
            None
        };
        if matches!(self.spec.kind, Kind::Exists) {
            return Ok(Some(correlation.is_some() || self.right.rows() > 0));
        }
        if matches!(self.spec.kind, Kind::In)
            && let Some(hash) = exact_hash
            && self
                .matches
                .find(hash, context.cancellation(), |right| {
                    self.right.equal_batch(right, left, row, false)
                })?
                .is_some()
        {
            return Ok(Some(true));
        }
        if self.spec.single_membership() {
            return Ok(self.single_miss(exact_hash.is_some()));
        }
        // An unmatched complete IN key can only become UNKNOWN through a null
        // candidate; avoid scanning every nonnull row after the indexed miss.
        let only_nullable = matches!(self.spec.kind, Kind::In) && exact_hash.is_some();
        if let Some(entry) = correlation {
            self.reduce(
                left,
                row,
                self.correlation.rows(entry)?,
                only_nullable,
                context,
            )
        } else if only_nullable {
            self.reduce(
                left,
                row,
                self.nullable.values.iter().copied(),
                false,
                context,
            )
        } else {
            self.reduce(left, row, 0..self.right.rows(), false, context)
        }
    }

    fn empty(&self) -> bool {
        self.spec.empty()
    }

    fn reduce(
        &self,
        left: &Batch,
        row: usize,
        candidates: impl Iterator<Item = usize>,
        only_nullable: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<bool>> {
        let all = self.empty();
        let mut unknown = false;
        for (visited, right) in candidates.enumerate() {
            if visited.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if only_nullable && self.right.hash(right, false)?.is_some() {
                continue;
            }
            let value = self.compare(left, row, right)?;
            if self.spec.decides_reduction(value) {
                return Ok(value);
            }
            unknown |= value.is_none();
        }
        Ok(if unknown { None } else { Some(all) })
    }

    fn compare(&self, left: &Batch, row: usize, right: usize) -> Result<Option<bool>> {
        self.spec.compare(|key| {
            if left.key_is_null(row, key)? || self.right.key_is_null(right, key)? {
                return Ok(None);
            }
            self.right
                .compare_batch_key(right, left, row, key)
                .map(|order| Some(order.reverse()))
        })
    }
}

impl Spec {
    fn single_membership(&self) -> bool {
        matches!(self.kind, Kind::In)
            && self.correlation == 0
            && self.left_keys.len() == 1
            && self.right_keys.len() == 1
    }

    fn decides_reduction(&self, value: Option<bool>) -> bool {
        match value {
            Some(value) => value != self.empty(),
            // IN checks its complete-key index first. The remaining candidates
            // contain a null on at least one side, so none can compare TRUE.
            // Once one compares UNKNOWN, later rows cannot change that result.
            None => matches!(self.kind, Kind::In),
        }
    }

    fn empty(&self) -> bool {
        matches!(
            self.kind,
            Kind::Quantified {
                quantifier: Quantifier::All,
                ..
            }
        )
    }

    /// Shared three-valued row comparison for resident and native-run keys.
    fn compare(
        &self,
        mut key_order: impl FnMut(usize) -> Result<Option<Ordering>>,
    ) -> Result<Option<bool>> {
        let comparison = match self.kind {
            Kind::Quantified { comparison, .. } => comparison,
            _ => ComparisonOp::Eq,
        };
        let mut unknown = false;
        for key in self.correlation..self.left_keys.len() {
            match key_order(key)? {
                None => unknown = true,
                Some(order) if !compare(order, comparison) => return Ok(Some(false)),
                Some(_) => {}
            }
        }
        Ok(if unknown { None } else { Some(true) })
    }

    pub(super) fn selected_rows(
        &self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<LocalSelection> {
        if let Some(guard) = &self.guard {
            guard.filter_rows(array, context)
        } else {
            context.check_cancelled()?;
            Ok(LocalSelection::all(array.len()))
        }
    }

    pub(super) fn inactive_value(&self) -> Option<bool> {
        matches!(self.kind, Kind::Exists).then_some(false)
    }

    fn retains(&self, index: usize) -> bool {
        self.retained.as_ref().is_none_or(|keep| keep[index])
    }

    pub(super) fn visible_fields(&self) -> impl Iterator<Item = &(String, DType)> {
        self.fields
            .iter()
            .enumerate()
            .filter_map(|(index, field)| self.retains(index).then_some(field))
    }

    pub(super) fn output_dtype(&self) -> Result<&DType> {
        self.fields
            .last()
            .map(|(_, dtype)| dtype)
            .ok_or_else(|| failed("subquery output field is absent"))
    }

    pub(super) fn append(
        &self,
        array: &ArrayRef,
        column: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        if column.len() != array.len() || column.dtype() != self.output_dtype()? {
            return Err(failed(
                "subquery result differs from its bound schema or cardinality",
            ));
        }
        let mut columns = ReservedVec::new(context.memory())?;
        columns.reserve(self.fields.len())?;
        for (index, (name, dtype)) in self.fields[..self.fields.len() - 1].iter().enumerate() {
            let source = logical_field_from_native_array(array, name)?;
            if self.retains(index) {
                columns
                    .values
                    .push(take_column(&source, None, dtype, context)?);
            } else {
                // Even a row discarded by a later filter is observable here.
                super::native_payload::validate_selection(&source, None, dtype, context)?;
                #[cfg(all(test, debug_assertions))]
                super::native_relational_observation::record(|counts| {
                    counts.subquery_hidden_values_checked += array.len() as u64;
                });
            }
        }
        columns.values.push(column);
        let (columns, _ownership) = columns.into_parts();
        StructArray::try_new(
            self.visible_fields()
                .map(|(name, _)| name.as_str())
                .collect::<FieldNames>(),
            columns,
            array.len(),
            Validity::NonNullable,
        )
        .map_err(vortex_error)
        .map(vortex::array::IntoArray::into_array)
    }
}

fn compare(order: Ordering, op: ComparisonOp) -> bool {
    match op {
        ComparisonOp::Eq => order == Ordering::Equal,
        ComparisonOp::NotEq => order != Ordering::Equal,
        ComparisonOp::Lt => order == Ordering::Less,
        ComparisonOp::LtEq => order != Ordering::Greater,
        ComparisonOp::Gt => order == Ordering::Greater,
        ComparisonOp::GtEq => order != Ordering::Less,
    }
}

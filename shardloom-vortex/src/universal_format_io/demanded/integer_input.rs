//! Bind exact, complete integer inputs once. Providers own physical access,
//! while the same destinations validate each contribution and range.

use super::{
    Arc, ColumnarReadReport, DataType, IntegerColumn, MemoryLease, NativeExecutionContext,
    PreparedColumnarSource, Result, failed, integer_pages,
};
use crate::{
    local_primitives::{
        native_capacity::{ReservedVec, bytes},
        native_integer::Destination,
    },
    resident_session::columnar_coverage::Region,
};
use std::ops::Range;
use vortex::array::dtype::PType;

#[cfg(test)]
pub(crate) mod fixture;

pub(super) struct Slot {
    pub(super) column: usize,
    nullable: bool,
    extrema: bool,
}

pub(crate) struct IntegerInput {
    pub(crate) source: Arc<PreparedColumnarSource>,
    access: Access,
    pub(super) slots: ReservedVec<Slot>,
    pub(crate) workspace: u64,
    pub(crate) rows: u64,
    _binding: MemoryLease,
    #[cfg(test)]
    pub(super) cancel_after_rows: Option<u64>,
}

pub(crate) struct IntegerPartial {
    pub(super) totals: ReservedVec<Destination>,
    pub(crate) report: ColumnarReadReport,
    #[cfg(test)]
    pub(super) work: Work,
}

#[cfg(any(test, feature = "native-plan-observation"))]
#[derive(Default, Debug, PartialEq, Eq)]
pub(super) struct Work {
    pub(super) dictionary_entries: usize,
    pub(super) codes: usize,
    pub(super) repeated: usize,
    pub(super) plain: usize,
    pub(super) to_plain: usize,
}

#[cfg(any(test, feature = "native-plan-observation"))]
impl Work {
    pub(super) fn merge(&mut self, other: &Self) {
        self.dictionary_entries = self
            .dictionary_entries
            .saturating_add(other.dictionary_entries);
        self.codes = self.codes.saturating_add(other.codes);
        self.repeated = self.repeated.saturating_add(other.repeated);
        self.plain = self.plain.saturating_add(other.plain);
        self.to_plain = self.to_plain.saturating_add(other.to_plain);
    }
}

impl PreparedColumnarSource {
    pub(crate) fn bind_integers(
        self: &Arc<Self>,
        columns: &[IntegerColumn<'_>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<IntegerInput>> {
        let evidence = self.evidence();
        if columns.is_empty()
            || !evidence.unrestricted()
            || !self.direct_integer_fields()
            || self.source.collection.union_by_name
            || !self.source.collection.is_single_file()
            || self.source.files.len() != 1
            || self.projection.len() != columns.len()
            || !self.projection.is_sorted_by(|a, b| a < b)
        {
            return Ok(None);
        }
        let (Some(rows), Some(groups)) =
            (evidence.population().complete(), evidence.exact_groups())
        else {
            return Ok(None);
        };
        if groups.is_empty() {
            return Ok(None);
        }
        if !context.memory().owns(&self.metadata)
            || !context.memory().owns(&self.source.metadata_credit)
        {
            return Err(failed("integer input requires the held metadata owner"));
        }
        let Some(binding) = context
            .memory()
            .try_reserve(size_of::<IntegerInput>() as u64 + 64)?
        else {
            return Ok(None);
        };
        let Some(mut slots) = ReservedVec::try_with_capacity(context.memory(), columns.len())?
        else {
            return Ok(None);
        };
        let file = &self.source.files[0];
        for &index in &self.projection {
            context.check_cancelled()?;
            let field = self.source.schema.field(index);
            let Some(column) = columns.iter().position(|c| c.name == field.name()) else {
                return Ok(None);
            };
            if file.schema.fields().get(index).map(AsRef::as_ref) != Some(field)
                || !columns[column].matches_field(field)
            {
                return Ok(None);
            }
            slots.push(Slot {
                column,
                nullable: field.is_nullable(),
                extrema: columns[column].needs_bounds,
            })?;
        }
        if let Some((store, operation)) = context.columnar_coverage() {
            for group in groups {
                context.check_cancelled()?;
                if store.has_native_field(
                    &file.identity,
                    Region::from(*group),
                    &self.projection,
                    operation,
                ) {
                    return Ok(None);
                }
            }
        }
        let Some((access, cost)) = self.bind_blocks(context)? else {
            return Ok(None);
        };
        let workspace = cost.saturating_add(bytes::<Destination>(columns.len())?);
        let live = context.memory().snapshot();
        if workspace > live.limit_bytes.saturating_sub(live.reserved_bytes) {
            return Ok(None);
        }
        self.source
            .validate_generation_controlled(context.cancellation())?;
        Ok(Some(IntegerInput {
            source: Arc::clone(self),
            access,
            rows,
            workspace,
            slots,
            _binding: binding,
            #[cfg(test)]
            cancel_after_rows: None,
        }))
    }
}

impl IntegerColumn<'_> {
    pub(super) fn matches_field(&self, field: &arrow_schema::Field) -> bool {
        field.metadata().is_empty()
            && matches!(
                (field.data_type(), self.ptype),
                (DataType::Int8, PType::I8)
                    | (DataType::Int16, PType::I16)
                    | (DataType::Int32, PType::I32)
                    | (DataType::Int64, PType::I64)
            )
    }
}

impl IntegerInput {
    pub(crate) fn read(
        &self,
        range: Range<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<IntegerPartial> {
        context.check_cancelled()?;
        let groups = self
            .source
            .row_groups
            .get(range.clone())
            .filter(|groups| !groups.is_empty())
            .ok_or_else(|| failed("integer input range is outside the binding"))?;
        let rows = groups
            .iter()
            .try_fold(0_u64, |n, group| n.checked_add(group.rows))
            .ok_or_else(|| failed("integer range exceeds its row domain"))?;
        let mut totals = ReservedVec::try_with_capacity(context.memory(), self.slots.values.len())?
            .ok_or_else(|| failed("integer partial exceeds its memory grant"))?;
        for slot in &self.slots.values {
            totals.push(Destination::new(slot.extrema))?;
        }
        #[cfg(any(test, feature = "native-plan-observation"))]
        let mut work = Work::default();
        let report = match &self.access {
            Access::Pages(binding) => self.source.read_pages(
                range,
                binding,
                &mut totals.values,
                context,
                #[cfg(any(test, feature = "native-plan-observation"))]
                &mut work,
                #[cfg(test)]
                self.cancel_after_rows,
            )?,
            #[cfg(test)]
            Access::Fixture(proof) => {
                proof.read(&self.source, range, &mut totals.values, context)?
            }
        };
        context.check_cancelled()?;
        self.source
            .source
            .validate_generation_controlled(context.cancellation())?;
        if report.rows_decoded != rows || report.row_groups_read != groups.len() {
            return Err(failed(
                "integer population does not match the admitted range",
            ));
        }
        for (slot, total) in self.slots.values.iter().zip(&totals.values) {
            total.finish(rows, slot.nullable).map_err(failed)?;
        }
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|execution| {
            let input = &mut execution.integer_input;
            input.ranges = input.ranges.saturating_add(1);
            input.rows = input.rows.saturating_add(rows);
            input.cells = input
                .cells
                .saturating_add(rows.saturating_mul(totals.values.len() as u64));
            for total in &totals.values {
                input.valid = input.valid.saturating_add(total.reduction.facts().count);
            }
            input.dictionary_entries = input
                .dictionary_entries
                .saturating_add(work.dictionary_entries as u64);
            input.codes = input.codes.saturating_add(work.codes as u64);
            input.repeated = input.repeated.saturating_add(work.repeated as u64);
            input.plain = input.plain.saturating_add(work.plain as u64);
            input.to_plain = input.to_plain.saturating_add(work.to_plain as u64);
        })?;
        Ok(IntegerPartial {
            totals,
            report,
            #[cfg(test)]
            work,
        })
    }

    pub(crate) fn merge(
        &self,
        columns: &mut [IntegerColumn<'_>],
        partial: IntegerPartial,
    ) -> Result<ColumnarReadReport> {
        if columns.len() != self.slots.values.len() || partial.totals.values.len() != columns.len()
        {
            return Err(failed("incomplete integer source partial"));
        }
        for (slot, total) in self.slots.values.iter().zip(&partial.totals.values) {
            columns[slot.column]
                .facts
                .merge(total.reduction.facts())
                .ok_or_else(|| failed("integer population overflow"))?;
        }
        Ok(partial.report)
    }
}

// This is the only dispatch between physical block readers. No provider
// owns a relational aggregate, reduction policy or completion path.
enum Access {
    Pages(integer_pages::Binding),
    #[cfg(test)]
    Fixture(Arc<fixture::ContributionFixture>),
}

impl PreparedColumnarSource {
    fn bind_blocks(&self, context: &NativeExecutionContext<'_>) -> Result<Option<(Access, u64)>> {
        #[cfg(test)]
        if let Some(proof) = &self.source.contributions {
            return Ok(proof
                .bind(self, context)?
                .map(|cost| (Access::Fixture(Arc::clone(proof)), cost)));
        }
        Ok(self
            .bind_pages(context)?
            .map(|(binding, cost)| (Access::Pages(binding), cost)))
    }
}

//! Repeated indexed selections over independent native text batches.

use super::{
    DType, NativeExecutionContext, ReservedVec, Result, Segment, SegmentPositions, TakeIndices,
    failed, native_payload::Rows, result_batch, vortex_error,
};
use crate::native_provider_memory::selected_text::Prepared;
use shardloom_core::native_io_decisions::{
    NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason, NativeIoObservedWork,
};
use std::sync::OnceLock;
use vortex::array::{
    ArrayRef, ExecutionCtx, VortexSessionExecute as _,
    arrays::{Struct, struct_::StructArrayExt as _},
};

#[cfg(test)]
#[path = "native_relational_gather_text_tests.rs"]
mod tests;

#[derive(Default)]
pub(super) struct Slot(OnceLock<Option<Box<Prepared>>>);

impl Slot {
    // Only one worker may reserve and initialize this segment's metadata.
    // A second field must still prove its identity or use native take.
    fn prepared(
        &self,
        array: &ArrayRef,
        execution: &mut ExecutionCtx,
        context: &NativeExecutionContext<'_>,
        count: usize,
    ) -> Result<Option<&Prepared>> {
        let mut failure = None;
        let ready = self.0.get_or_init(|| {
            match Prepared::bind(array, execution, context.memory(), count) {
                Ok(prepared) => {
                    #[cfg(all(test, debug_assertions))]
                    if prepared.is_some() {
                        crate::local_primitives::native_relational_observation::record(|work| {
                            work.text_gather_preparations += 1;
                        });
                    }
                    prepared
                }
                Err(error) => {
                    failure = Some(error);
                    None
                }
            }
        });
        if let Some(error) = failure {
            return Err(error);
        }
        context.check_cancelled()?;
        Ok(ready.as_deref().filter(|p| p.owns(array)))
    }
}

struct Bound<'a> {
    start: usize,
    offset: usize,
    prepared: &'a Prepared,
}

// Keep the logical length for layout and the physical offset for the codec.
// A view crossing two leaves stays on the regular native take.
fn segment_field(record: &Segment, name: &str) -> Option<(ArrayRef, usize)> {
    let source = &record.batch.array;
    let fields = source
        .as_opt::<Struct>()
        .filter(|_| !source.dtype().is_nullable())?;
    let array = fields.unmasked_field_by_name_opt(name)?;
    if array.len() != source.len() || array.is_empty() {
        return None;
    }
    let (leaf, range) = super::native_payload::resident_leaf(array)?;
    (Prepared::supports(&leaf) && leaf.dtype() == array.dtype()).then_some((leaf, range.start))
}

pub(super) fn try_segments<'a>(
    records: impl ExactSizeIterator<Item = &'a Segment>,
    name: &str,
    indices: &TakeIndices,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    let count = records.len();
    if !(2..=4096).contains(&count)
        || (!dtype.is_nullable() && indices.array().dtype().is_nullable())
        || !super::native_payload::bounded_view_bytes(indices.array().len())
    {
        return Ok(None);
    }
    let Some(mut segments) = ReservedVec::try_with_capacity(context.memory(), count)? else {
        return Ok(None);
    };
    let mut layout = SegmentPositions::default();
    let mut execution = context.native_session().create_execution_ctx();
    let mut start = 0_usize;
    for (i, record) in records.enumerate() {
        context.check_cancelled()?;
        let Some((leaf, offset)) = segment_field(record, name) else {
            return Ok(None);
        };
        let length = record.batch.array.len();
        let Some(prepared) = record
            .text
            .prepared(&leaf, &mut execution, context, count)?
        else {
            return Ok(None);
        };
        layout.observe(i, start, length);
        segments.values.push(Bound {
            start,
            offset,
            prepared,
        });
        start = start
            .checked_add(length)
            .ok_or_else(|| failed("gather offset overflow"))?;
    }
    let (owner, _) = indices.checked(start)?;
    let rows = Rows::Native(owner);
    let locate = |row| {
        let (index, local) = layout.locate(row).unwrap_or_else(|| {
            let index = layout.partition(&segments.values, row, |s| s.start) - 1;
            (index, row - segments.values[index].start)
        });
        let segment = &segments.values[index];
        (segment.prepared, segment.offset + local)
    };
    let column = result_batch::build_selected_utf8(
        dtype,
        rows.len(),
        &mut execution,
        |i| {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            rows.at(i)
                .map(|row| {
                    let (part, local) = locate(row);
                    part.length(local).map_err(vortex_error)
                })
                .transpose()
        },
        |i, target| {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let (part, local) = locate(
                rows.at(i)
                    .ok_or_else(|| failed("missing selected text row"))?,
            );
            part.write(local, target).map_err(vortex_error)
        },
    )?;
    context.check_cancelled()?;
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|work| {
        work.text_gather_encoded_rows += (0..rows.len())
            .filter(|&row| rows.at(row).is_some())
            .count() as u64;
    });
    context.record_capability_decision(
        NativeIoCapability::RepresentationRetention,
        NativeIoDecisionOutcome::Executed,
        NativeIoDecisionReason::ValidatedRowSelection,
        NativeIoObservedWork {
            input_rows: Some(rows.len() as u64),
            output_rows: Some(column.len() as u64),
            ..NativeIoObservedWork::default()
        },
    )?;
    Ok(Some(column))
}

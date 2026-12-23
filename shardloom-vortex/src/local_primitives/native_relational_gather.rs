//! Verified coordinates for retained native input. A contiguous projection
//! borrows its segments. A permutation or a nullable mapping owns indices.

use super::{
    IndexInput, ReservedVec, Segment, Table, consecutive_start, failed, float16_promotion,
    logical_field_from_native_array, native_payload, result_batch, select_column,
    take_column_with_policy, vortex_error,
};
use crate::{
    local_primitives::{native_local_selection::Take, native_relational_order::Rows},
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use std::ops::Range;
use vortex::array::{
    ArrayRef, IntoArray as _, VortexSessionExecute as _, arrays::ChunkedArray, dtype::DType,
    memory::HostMemorySessionExt as _,
};

#[cfg(test)]
use vortex::array::arrays::PrimitiveArray;

#[cfg(test)]
#[path = "native_relational_gather_tests.rs"]
mod tests;

#[path = "native_relational_gather_segments.rs"]
mod segments;
use segments::Sources;

/// A nullable position in mutable operator state. A valid zero-based row
/// is always below its source length, so the one-based value fits in one
/// word even when the source length is `usize::MAX`. Wire ordinals stay U64.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::local_primitives) struct SourceRow(Option<std::num::NonZeroUsize>);

impl SourceRow {
    pub(in crate::local_primitives) fn new(row: Option<usize>) -> Result<Self> {
        let Some(row) = row else {
            return Ok(Self::default());
        };
        let present = row
            .checked_add(1)
            .and_then(std::num::NonZeroUsize::new)
            .ok_or_else(|| failed("row ordinal exceeds retained native input"))?;
        Ok(Self(Some(present)))
    }

    pub(in crate::local_primitives) fn get(self) -> Option<usize> {
        self.0.map(|present| present.get() - 1)
    }
}

impl From<SourceRow> for Option<usize> {
    fn from(row: SourceRow) -> Self {
        row.get()
    }
}

impl Table {
    /// The caller supplies a nonempty interval in original input order.
    /// Only its two endpoints need resolving, even for irregular batches.
    pub(in crate::local_primitives) fn source_range(
        &self,
        rows: Range<usize>,
    ) -> Result<Gather<'_>> {
        if rows.is_empty() {
            return Err(failed("retained source range must be nonempty"));
        }
        let (first, offset) = self.locate(rows.start)?;
        let (last, _) = self.locate(rows.end - 1)?;
        let (sources, take) =
            Sources::interval(&self.segments.values[first..=last], offset, rows.len())?;
        Ok(Gather { sources, take })
    }

    pub(in crate::local_primitives) fn gather<'a>(
        &'a self,
        rows: &[impl Copy + Into<Option<usize>>],
        nullable: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Gather<'a>> {
        self.gather_positions(rows.len(), nullable, |index| rows[index].into(), context)
    }

    pub(in crate::local_primitives) fn gather_ordered(
        &self,
        rows: Rows<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Gather<'_>> {
        match rows {
            Rows::Range { first, len } if len != 0 => self.source_range(first..first + len),
            _ => self.gather_positions(rows.len(), false, |index| Some(rows.at(index)), context),
        }
    }

    fn gather_positions(
        &self,
        count: usize,
        nullable: bool,
        ordinal: impl Fn(usize) -> Option<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Gather<'_>> {
        if !nullable
            && count != 0
            && let Some(first) = consecutive_start(count, context, &ordinal)?
            && let Some(end) = first.checked_add(count)
        {
            #[cfg(all(test, debug_assertions))]
            super::super::native_relational_observation::record(|counts| {
                counts.gather_checked_consecutive_rows += count as u64;
            });
            return self.source_range(first..end);
        }
        let sources = Sources::resolve(self, count, &ordinal, context)?;
        let take = sources.take(count, nullable, ordinal, context)?;
        #[cfg(test)]
        crate::local_primitives::native_relational_join_cost::gathered_coordinates(
            count,
            sources.len(),
        );
        Ok(Gather { sources, take })
    }
}

pub(in crate::local_primitives) struct Gather<'a> {
    sources: Sources<'a>,
    take: Take,
}

impl Gather<'_> {
    pub(in crate::local_primitives) fn len(&self) -> usize {
        self.take.len()
    }

    #[cfg(test)]
    fn indices(&self) -> Option<&ArrayRef> {
        self.take.indices().map(super::TakeIndices::array)
    }

    fn no_source(&self) -> bool {
        self.sources.len() == 0
    }

    pub(in crate::local_primitives) fn validate_column(
        &self,
        name: &str,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if self.no_source() {
            return self.column(name, dtype, context).map(drop);
        }
        let (array, indices) = self.source_column(name, context)?;
        native_payload::validate_selection(&array, indices, dtype, context)
    }

    pub(in crate::local_primitives) fn column(
        &self,
        name: &str,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        self.column_with_policy(
            name,
            dtype,
            native_payload::CopyPolicy::ValidateValues,
            context,
        )
    }

    pub(in crate::local_primitives) fn column_with_policy(
        &self,
        name: &str,
        dtype: &DType,
        policy: native_payload::CopyPolicy,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        self.selected_column(name, dtype, policy, None, context)
    }

    /// The join built each batch with exactly this key order. Spill
    /// candidates need not retain any key, so absence still declines reuse.
    pub(in crate::local_primitives) fn build_column(
        &self,
        name: &str,
        dtype: &DType,
        keys: &[String],
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let key = keys.iter().position(|key| key == name);
        self.selected_column(
            name,
            dtype,
            native_payload::CopyPolicy::ValidateValues,
            key,
            context,
        )
    }

    fn selected_column(
        &self,
        name: &str,
        dtype: &DType,
        policy: native_payload::CopyPolicy,
        key: Option<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        if self.no_source() {
            if native_payload::is_nested(dtype) {
                return native_payload::defaults(dtype, self.len(), context);
            }
            return result_batch::build_column_with_float_policy(
                dtype,
                self.len(),
                &context.native_session().host_allocator(),
                context.float_policy(),
                |_| Ok(result_batch::Value::Null),
            );
        }
        if let Some(indices) = self.take.indices()
            && matches!(dtype, DType::Utf8(_))
            && self.sources.len() > 1
            && let Some(column) = super::text_gather::try_segments(
                self.sources.segments(),
                name,
                indices,
                dtype,
                context,
            )?
        {
            return Ok(column);
        }
        if let Some(indices) = self.take.indices()
            && (dtype.is_int()
                || crate::native_temporal::accepts_all_storage_values(dtype)
                || (dtype.is_float() && policy == native_payload::CopyPolicy::ValidateValues))
            && self.sources.len() > 1
            && let Some(column) = super::numeric_gather::try_segments(
                self.sources.segments().map(|s| &s.batch),
                name,
                key,
                indices,
                dtype,
                context,
            )?
        {
            return Ok(column);
        }
        let (array, indices) = self.source_column(name, context)?;
        if self.take.indices().is_none()
            && let Some((column, _)) = native_payload::whole_integer(&array, dtype, context, None)
        {
            return Ok(column);
        }
        take_column_with_policy(&array, indices, dtype, policy, context)
    }

    /// Validate the complete selected field before copying its retained prefix.
    /// Rich values keep the recursive masks and field order; flat values keep
    /// their original selection/cast boundary before shared typed validation.
    pub(in crate::local_primitives) fn column_prefix(
        &self,
        name: &str,
        dtype: &DType,
        retained: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        context.check_cancelled()?;
        let (array, indices) = self.source_column(name, context)?;
        if native_payload::is_nested(dtype) || matches!(dtype, DType::Decimal(..)) {
            native_payload::validate_selection(&array, indices, dtype, context)?;
            // Vortex has no canonical empty for Variant, including nested
            // variants. Validate the full field before constructing its empty.
            if retained == 0 {
                return native_payload::defaults(dtype, 0, context);
            }
        } else {
            let mut execution = context.native_session().create_execution_ctx();
            // The scalar prefix builder widens only retained registers. A
            // provider Float16 cast would quiet signaling NaNs before copying.
            let selected_dtype = if float16_promotion(array.dtype(), dtype) {
                array.dtype()
            } else {
                dtype
            };
            let selected = select_column(
                &array,
                indices.array(array.len())?,
                selected_dtype,
                &mut execution,
            )?;
            let numeric = if selected_dtype == dtype {
                native_payload::selected_numeric(&selected, dtype, &mut execution)?
            } else {
                None
            };
            if !native_payload::validate_typed_column(
                &selected,
                dtype,
                self.len(),
                numeric.as_ref(),
                &mut execution,
                context,
            )? {
                return result_batch::build_column_prefix_with_float_policy(
                    dtype,
                    self.len(),
                    retained,
                    &context.native_session().host_allocator(),
                    context.float_policy(),
                    |row| {
                        if row.is_multiple_of(1024) {
                            context.check_cancelled()?;
                        }
                        result_batch::scalar_value(&selected, row, &mut execution)
                    },
                );
            }
            // Validation's selected buffers and numeric views drop before
            // prefix copying acquires its independently retained ownership.
        }
        let retained_indices = self
            .take
            .indices()
            .map(|indices| indices.prefix(retained, context))
            .transpose()?;
        let array = if retained_indices.is_none() {
            array.slice(0..retained).map_err(vortex_error)?
        } else {
            array
        };
        take_column_with_policy(
            &array,
            IndexInput::optional(retained_indices.as_ref()),
            dtype,
            native_payload::CopyPolicy::ValidateValues,
            context,
        )
    }

    fn source_column(
        &self,
        name: &str,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(ArrayRef, IndexInput<'_>)> {
        context.check_cancelled()?;
        let source = match &self.sources {
            Sources::Span([segment]) => {
                logical_field_from_native_array(&segment.batch.array, name)?
            }
            sources => chunked_column(sources.segments(), name, context)?,
        };
        self.take.parts(&source, context)
    }
}

fn chunked_column<'a>(
    segments: impl ExactSizeIterator<Item = &'a Segment>,
    name: &str,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    if segments.len() == 0 {
        return Err(failed("prefix gathering requires retained source rows"));
    }
    let mut chunks = ReservedVec::new(context.memory())?;
    chunks.reserve(segments.len())?;
    for (index, segment) in segments.enumerate() {
        if index.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        chunks
            .values
            .push(logical_field_from_native_array(&segment.batch.array, name)?);
    }
    let source_dtype = chunks.values[0].dtype().clone();
    let (chunks, _ownership) = chunks.into_parts();
    Ok(ChunkedArray::try_new(chunks, source_dtype)
        .map_err(vortex_error)?
        .into_array())
}

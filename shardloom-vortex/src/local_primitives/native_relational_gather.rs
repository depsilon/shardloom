//! Verified coordinates for retained native input. A contiguous projection
//! borrows its segments. A permutation or a nullable mapping owns indices.

use super::{
    NativeNumericOwner, ReservedVec, Segment, Table, consecutive_start, failed, float16_promotion,
    logical_field_from_native_array, native_payload, result_batch, select_column,
    take_column_with_policy, take_indices, vortex_error,
};
use crate::{
    local_primitives::native_relational_order::Rows, resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use std::ops::Range;
use vortex::array::{
    ArrayRef, IntoArray as _, VortexSessionExecute as _,
    arrays::{ChunkedArray, PrimitiveArray},
    dtype::DType,
    memory::HostMemorySessionExt as _,
};

#[cfg(test)]
#[path = "native_relational_gather_tests.rs"]
mod tests;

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
        let end = rows.end - self.segments.values[first].start;
        Ok(Gather(Selection::Range {
            segments: &self.segments.values[first..=last],
            rows: offset..end,
        }))
    }

    pub(in crate::local_primitives) fn gather<'a>(
        &'a self,
        rows: &[Option<usize>],
        nullable: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Gather<'a>> {
        self.gather_positions(rows.len(), nullable, |index| rows[index], context)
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
            return self.source_range(first..end);
        }
        let mut segments = ReservedVec::new(context.memory())?;
        segments.reserve(count)?;
        for row in (0..count).filter_map(&ordinal) {
            segments.values.push(self.locate(row)?.0);
        }
        segments.values.sort_unstable();
        segments.values.dedup();
        // Upstream chunked take allocates one bucket per input chunk. Supply only
        // touched chunks, bounding that metadata by the output batch size.
        let mut offsets = ReservedVec::new(context.memory())?;
        offsets.reserve(segments.values.len())?;
        let mut end = 0usize;
        for &segment in &segments.values {
            offsets.values.push(end);
            end = end
                .checked_add(self.segments.values[segment].batch.array.len())
                .ok_or_else(|| failed("gather offset overflow"))?;
        }
        let indices = take_indices(end, count, nullable, context, |position| {
            ordinal(position)
                .map(|row| {
                    let (segment, local) = self.locate(row)?;
                    let position = segments
                        .values
                        .binary_search(&segment)
                        .map_err(|_| failed("gather segment is absent"))?;
                    offsets.values[position]
                        .checked_add(local)
                        .ok_or_else(|| failed("gather index overflow"))
                })
                .transpose()
        })?;
        #[cfg(test)]
        crate::local_primitives::native_relational_join_cost::gathered_coordinates(
            count,
            segments.values.len(),
        );
        Ok(Gather(Selection::Positions {
            table: self,
            segments,
            indices,
        }))
    }
}

pub(in crate::local_primitives) struct Gather<'a>(Selection<'a>);

enum Selection<'a> {
    Range {
        segments: &'a [Segment],
        // Relative to the first retained segment, not the whole input.
        rows: Range<usize>,
    },
    Positions {
        table: &'a Table,
        segments: ReservedVec<usize>,
        indices: ArrayRef,
    },
}

impl Gather<'_> {
    pub(in crate::local_primitives) fn len(&self) -> usize {
        match &self.0 {
            Selection::Range { rows, .. } => rows.len(),
            Selection::Positions { indices, .. } => indices.len(),
        }
    }

    fn indices(&self) -> Option<&ArrayRef> {
        match &self.0 {
            Selection::Range { .. } => None,
            Selection::Positions { indices, .. } => Some(indices),
        }
    }

    fn no_source(&self) -> bool {
        matches!(&self.0, Selection::Positions { segments, .. } if segments.values.is_empty())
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
        native_payload::validate_selection(
            &self.source_column(name, context)?,
            self.indices(),
            dtype,
            context,
        )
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
        let array = self.source_column(name, context)?;
        if self.indices().is_none()
            && let Some((column, _)) = native_payload::whole_integer(&array, dtype, context, None)
        {
            return Ok(column);
        }
        take_column_with_policy(&array, self.indices(), dtype, policy, context)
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
        let array = self.source_column(name, context)?;
        if native_payload::is_nested(dtype) || matches!(dtype, DType::Decimal(..)) {
            native_payload::validate_selection(&array, self.indices(), dtype, context)?;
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
            let selected = select_column(&array, self.indices(), selected_dtype, &mut execution)?;
            let numeric = if selected_dtype == dtype
                && (matches!(dtype, DType::Primitive(..))
                    || crate::native_payload_schema::temporal_storage(dtype).is_some())
            {
                let primitive = result_batch::scalar_storage(&selected, &mut execution)?
                    .execute::<PrimitiveArray>(&mut execution)
                    .map_err(vortex_error)?;
                Some(NativeNumericOwner::new(primitive, &mut execution)?)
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
            .indices()
            .map(|indices| indices.slice(0..retained).map_err(vortex_error))
            .transpose()?;
        let array = if retained_indices.is_none() {
            array.slice(0..retained).map_err(vortex_error)?
        } else {
            array
        };
        take_column_with_policy(
            &array,
            retained_indices.as_ref(),
            dtype,
            native_payload::CopyPolicy::ValidateValues,
            context,
        )
    }

    fn source_column(&self, name: &str, context: &NativeExecutionContext<'_>) -> Result<ArrayRef> {
        context.check_cancelled()?;
        match &self.0 {
            Selection::Range { segments, rows } => {
                let source = if let [segment] = *segments {
                    logical_field_from_native_array(&segment.batch.array, name)?
                } else {
                    chunked_column(segments.iter(), name, context)?
                };
                source.slice(rows.clone()).map_err(vortex_error)
            }
            Selection::Positions {
                table, segments, ..
            } => chunked_column(
                segments.values.iter().map(|&i| &table.segments.values[i]),
                name,
                context,
            ),
        }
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

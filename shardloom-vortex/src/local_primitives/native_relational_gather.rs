//! Verified coordinates for retained native input. A contiguous projection
//! borrows its segments. A permutation or a nullable mapping owns indices.

use super::{
    NativeNumericOwner, ReservedVec, Segment, Table, failed, float16_promotion, index_array,
    logical_field_from_native_array, native_payload, result_batch, select_column, take_column,
    take_column_with_policy, vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use std::ops::Range;
use vortex::array::{
    ArrayRef, IntoArray as _, VortexSessionExecute as _,
    arrays::{ChunkedArray, Primitive, PrimitiveArray, primitive::PrimitiveArrayExt},
    dtype::DType,
    memory::HostMemorySessionExt as _,
    validity::Validity,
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
    ) -> Result<SourceRange<'_>> {
        if rows.is_empty() {
            return Err(failed("retained source range must be nonempty"));
        }
        let (first, offset) = self.locate(rows.start)?;
        let (last, _) = self.locate(rows.end - 1)?;
        let end = rows.end - self.segments.values[first].start;
        Ok(SourceRange {
            segments: &self.segments.values[first..=last],
            rows: offset..end,
        })
    }

    pub(in crate::local_primitives) fn gather<'a>(
        &'a self,
        rows: &[Option<usize>],
        nullable: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Gather<'a>> {
        let mut segments = ReservedVec::new(context.memory())?;
        segments.reserve(rows.len())?;
        for row in rows.iter().flatten() {
            segments.values.push(self.locate(*row)?.0);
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
        let indices = index_array(rows.len(), nullable, context, |position| {
            rows[position]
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
            rows.len(),
            segments.values.len(),
        );
        Ok(Gather {
            table: self,
            segments,
            indices,
        })
    }
}

pub(in crate::local_primitives) struct Gather<'a> {
    table: &'a Table,
    segments: ReservedVec<usize>,
    indices: ArrayRef,
}

impl Gather<'_> {
    pub(in crate::local_primitives) fn validate_column(
        &self,
        name: &str,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if self.segments.values.is_empty() {
            return self.column(name, dtype, context).map(drop);
        }
        native_payload::validate_selection(
            &self.source_column(name, context)?,
            &self.indices,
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
        if self.segments.values.is_empty() {
            if native_payload::is_nested(dtype) {
                return native_payload::defaults(dtype, self.indices.len(), context);
            }
            return result_batch::build_column_with_float_policy(
                dtype,
                self.indices.len(),
                &context.native_session().host_allocator(),
                context.float_policy(),
                |_| Ok(result_batch::Value::Null),
            );
        }
        let array = self.source_column(name, context)?;
        take_column_with_policy(&array, Some(&self.indices), dtype, policy, context)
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
            native_payload::validate_selection(&array, &self.indices, dtype, context)?;
        } else {
            let mut execution = context.native_session().create_execution_ctx();
            // The scalar prefix builder widens only retained registers. A
            // provider Float16 cast would quiet signaling NaNs before copying.
            let selected_dtype = if float16_promotion(array.dtype(), dtype) {
                array.dtype()
            } else {
                dtype
            };
            let selected =
                select_column(&array, Some(&self.indices), selected_dtype, &mut execution)?;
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
                self.indices.len(),
                numeric.as_ref(),
                &mut execution,
                context,
            )? {
                return result_batch::build_column_prefix_with_float_policy(
                    dtype,
                    self.indices.len(),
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
        let retained_indices = self.indices.slice(0..retained).map_err(vortex_error)?;
        take_column_with_policy(
            &array,
            Some(&retained_indices),
            dtype,
            native_payload::CopyPolicy::ValidateValues,
            context,
        )
    }

    fn source_column(&self, name: &str, context: &NativeExecutionContext<'_>) -> Result<ArrayRef> {
        chunked_column(
            self.segments
                .values
                .iter()
                .map(|&i| &self.table.segments.values[i]),
            name,
            context,
        )
    }
}

pub(in crate::local_primitives) struct SourceRange<'a> {
    segments: &'a [Segment],
    // Relative to the first retained segment, not the whole input.
    rows: Range<usize>,
}

impl SourceRange<'_> {
    pub(in crate::local_primitives) fn column(
        &self,
        name: &str,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        context.check_cancelled()?;
        let source = if let [segment] = self.segments {
            let source = logical_field_from_native_array(&segment.batch.array, name)?;
            if self.rows == (0..source.len())
                && let Some((column, _)) = whole_integer(&source, dtype, context)
            {
                return Ok(column);
            }
            source
        } else {
            chunked_column(self.segments.iter(), name, context)?
        };
        // Slice before validation. The existing checked copy owns the result,
        // so a small output cannot pin a larger input or a sibling's credit.
        let selected = source.slice(self.rows.clone()).map_err(vortex_error)?;
        take_column(&selected, None, dtype, context)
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

/// Caller proves complete identity. Keep only the independently charged
/// integer buffer, never parent metadata, slices or a separate validity mask.
pub(in crate::local_primitives) fn whole_integer(
    source: &ArrayRef,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Option<(ArrayRef, u64)> {
    if source.dtype() == dtype
        && let DType::Primitive(ptype, _) = dtype
        && ptype.is_int()
        && let Some(leaf) = source.as_opt::<Primitive>()
        && let validity @ (Validity::NonNullable | Validity::AllValid) =
            PrimitiveArrayExt::validity(&leaf)
        && let Some(buffer) = leaf.buffer_handle().as_host_opt()
        && source.len().checked_mul(ptype.byte_width()) == Some(buffer.len())
        && let Some(capacity) = crate::owned_buffers::whole_allocation(buffer, context.memory())
    {
        return Some((
            PrimitiveArray::from_byte_buffer(buffer.clone(), *ptype, validity).into_array(),
            capacity,
        ));
    }
    None
}

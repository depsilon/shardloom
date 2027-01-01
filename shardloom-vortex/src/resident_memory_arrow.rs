//! Direct columnar intake using the existing Arrow-to-Vortex ownership boundary.

use super::{
    MemorySourceBounds, MemorySourceOwner, ResidentMemorySource, memory_error, native_error,
};
use crate::resident_session::{NativeExecutionContext, ResidentVortexSession};
use crate::vortex_ingest::{arrow_ownership, nested};
use arrow_array::{RecordBatch, cast::AsArray as _};
use shardloom_core::Result;
use shardloom_exec::compute_pool::CancellationToken;
use std::sync::Arc;
use vortex::arrow::ArrowSessionExt as _;

#[derive(Clone, Copy)]
enum Origin {
    Caller,
    LocalFile,
}

impl ResidentMemorySource {
    /// Copy a caller-owned columnar batch directly into admitted native buffers.
    /// No Python rows, JSON cells, intermediate file or query engine participates.
    /// Every referenced Arrow buffer is copied because its visible capacity does
    /// not establish its producer's complete retained allocation or immutability.
    /// The native `DType` retains field names, nullability and admitted logical types;
    /// arbitrary Arrow application metadata is not retained. Admitted duration
    /// and dense embedding extension identity is preserved through native dtypes.
    /// # Errors
    /// Rejects unsupported schemas, malformed arrays, values outside the session's
    /// floating policy, cancellation, overflow or shared-memory denial before
    /// publishing the source.
    pub fn from_arrow_record_batch(
        session: &ResidentVortexSession,
        batch: RecordBatch,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        session.with_native_execution_context(cancellation, |context| {
            Self::from_arrow_in_context(session, batch, context, false)
        })
    }

    /// Decode a bounded Arrow IPC stream directly into admitted native buffers.
    ///
    /// # Errors
    /// Rejects malformed IPC streams, unsupported schemas, nonfinite floats under
    /// strict policy, > 2,048 rows, cancellation, or shared-memory denial.
    pub fn from_arrow_ipc_stream(
        session: &ResidentVortexSession,
        bytes: &[u8],
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        Self::from_arrow_ipc_stream_with_mode(session, bytes, cancellation, false)
    }

    /// Decode a bounded Arrow IPC stream as a single streaming batch owner.
    ///
    /// # Errors
    /// Rejects malformed IPC streams, unsupported schemas, > 2,048 rows,
    /// cancellation, or shared-memory denial.
    pub fn from_arrow_ipc_stream_batch(
        session: &ResidentVortexSession,
        bytes: &[u8],
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        Self::from_arrow_ipc_stream_with_mode(session, bytes, cancellation, true)
    }

    fn from_arrow_ipc_stream_with_mode(
        session: &ResidentVortexSession,
        bytes: &[u8],
        cancellation: &CancellationToken,
        is_batch: bool,
    ) -> Result<Self> {
        session.with_native_execution_context(cancellation, |context| {
            Self::from_arrow_ipc_stream_in_context(session, bytes, context, is_batch)
        })
    }

    /// Decode a bounded Arrow IPC stream using the caller's already-admitted
    /// native execution context so streaming providers do not re-enter the lock.
    pub(crate) fn from_arrow_ipc_stream_in_context(
        session: &ResidentVortexSession,
        bytes: &[u8],
        context: &NativeExecutionContext<'_>,
        is_batch: bool,
    ) -> Result<Self> {
        context.check_cancelled()?;
        let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
            .map_err(native_error)?;
        let schema = reader.schema();
        let mut total_rows = 0usize;
        let mut first_batch: Option<(RecordBatch, shardloom_exec::live_memory::MemoryLease)> = None;
        let mut builder: Option<super::batches::MemoryBatchSourceBuilder> = None;
        for batch in reader {
            context.check_cancelled()?;
            let batch = batch.map_err(native_error)?;
            total_rows = total_rows
                .checked_add(batch.num_rows())
                .filter(|rows| *rows <= super::batches::MAX_BATCH_ROWS)
                .ok_or_else(|| {
                    memory_error("Arrow IPC input stream exceeds 2,048 rows per batch")
                })?;
            let batch_bytes = u64::try_from(batch.get_array_memory_size()).map_err(native_error)?;
            let batch_credit = context.memory().reserve(batch_bytes)?;
            if let Some(active) = builder.as_mut() {
                active.push_arrow_in_context(batch, context)?;
                drop(batch_credit);
            } else if let Some((prev, prev_credit)) = first_batch.take() {
                let mut active = super::batches::MemoryBatchSourceBuilder::new(
                    session,
                    context.cancellation().clone(),
                )?;
                active.set_is_batch(is_batch);
                active.push_arrow_in_context(prev, context)?;
                drop(prev_credit);
                active.push_arrow_in_context(batch, context)?;
                drop(batch_credit);
                builder = Some(active);
            } else {
                first_batch = Some((batch, batch_credit));
            }
        }
        if let Some(active) = builder {
            return active.finish();
        }
        if let Some((single, single_credit)) = first_batch {
            let source = Self::from_arrow_in_context(session, single, context, is_batch)?;
            drop(single_credit);
            return Ok(source);
        }
        Self::from_arrow_in_context(session, RecordBatch::new_empty(schema), context, is_batch)
    }

    /// Reuse the source consumer's already admitted execution context. A private
    /// streaming batch releases its credits before another producer demand.
    pub(crate) fn from_arrow_in_context(
        session: &ResidentVortexSession,
        batch: RecordBatch,
        context: &NativeExecutionContext<'_>,
        is_batch: bool,
    ) -> Result<Self> {
        Self::from_arrow_with_ownership(
            session,
            batch,
            context,
            is_batch,
            arrow_ownership::ArrowOwnershipPolicy::ValidatedCopy,
        )
    }

    // Only the private decoder adapter grants ControlledParquet. A public
    // producer's format label or caller-owned RecordBatch cannot grant it.
    pub(crate) fn from_arrow_with_ownership(
        session: &ResidentVortexSession,
        batch: RecordBatch,
        context: &NativeExecutionContext<'_>,
        is_batch: bool,
        ownership: arrow_ownership::ArrowOwnershipPolicy,
    ) -> Result<Self> {
        Self::from_arrow_admitted(session, batch, context, is_batch, ownership, Origin::Caller)
            .map(|(source, _)| source)
    }

    /// File adapters retain the existing ingest dictionary contract. This does
    /// not enable the separate experimental public encoded-Arrow boundary.
    pub(crate) fn from_local_arrow_with_ownership(
        session: &ResidentVortexSession,
        batch: RecordBatch,
        context: &NativeExecutionContext<'_>,
        ownership: arrow_ownership::ArrowOwnershipPolicy,
    ) -> Result<Self> {
        Self::from_arrow_admitted(session, batch, context, true, ownership, Origin::LocalFile)
            .map(|(source, _)| source)
    }

    #[cfg(unix)]
    pub(crate) fn from_local_arrow_with_coverage(
        session: &ResidentVortexSession,
        batch: RecordBatch,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(Self, Option<super::DetachedColumnarBatch>)> {
        let (source, capacity) = Self::from_arrow_admitted(
            session,
            batch,
            context,
            true,
            arrow_ownership::ArrowOwnershipPolicy::ControlledParquet,
            Origin::LocalFile,
        )?;
        let detached = capacity.map(|bytes| super::DetachedColumnarBatch::new(&source, bytes));
        Ok((source, detached))
    }

    #[allow(clippy::too_many_lines)] // Keep allocation, validation and final owner publication together.
    fn from_arrow_admitted(
        session: &ResidentVortexSession,
        batch: RecordBatch,
        context: &NativeExecutionContext<'_>,
        is_batch: bool,
        ownership: arrow_ownership::ArrowOwnershipPolicy,
        origin: Origin,
    ) -> Result<(Self, Option<u64>)> {
        session.validate_execution_context(context)?;
        let memory = context.memory();
        let schema = batch.schema();
        let mut metadata =
            crate::native_payload_schema::reserve_names(memory, schema.fields().len(), |index| {
                schema.field(index).name().as_str()
            })?;
        let mut metadata_bytes = metadata.bytes();
        for field in schema.fields() {
            context.check_cancelled()?;
            if !crate::native_payload_schema::arrow_field_metadata_admitted(field) {
                return Err(memory_error(
                    "direct columnar intake does not admit Arrow extension fields",
                ));
            }
            metadata_bytes = metadata_bytes
                .checked_add(schema_metadata_bytes(field, origin, context)?)
                .ok_or_else(|| memory_error("columnar schema metadata overflow"))?;
        }
        // Controlled transfers may retain arbitrarily many backing buffers at a
        // single view schema node. Charge their handle vectors before to_data
        // clones them, retaining credit with every imported buffer/child. Public
        // validated-copy intake keeps its existing schema metadata admission.
        if ownership.allows_zero_copy_transfer() {
            for column in batch.columns() {
                metadata_bytes = metadata_bytes
                    .checked_add(variadic_metadata_bytes(column.as_ref(), context)?)
                    .ok_or_else(|| memory_error("columnar buffer metadata overflow"))?;
            }
        }
        metadata.resize(metadata_bytes)?;
        // Keep the same validated physical descriptions for ownership admission.
        // Per-field metadata credit covers this vector and its child descriptors.
        let mut columns = Vec::new();
        columns
            .try_reserve_exact(batch.num_columns())
            .map_err(native_error)?;
        for (field, column) in schema.fields().iter().zip(batch.columns()) {
            context.check_cancelled()?;
            let data = column.to_data();
            let scratch = nested::validation_workspace_bytes(&data)?;
            let _validation = (scratch != 0)
                .then(|| memory.reserve(scratch))
                .transpose()?;
            data.validate_full().map_err(native_error)?;
            if matches!(origin, Origin::LocalFile)
                && matches!(field.data_type(), arrow_schema::DataType::Dictionary(..))
                && context.float_policy() == shardloom_core::FloatPolicy::Strict
            {
                crate::vortex_ingest::reject_dictionary_non_finite_float_values(
                    field.name(),
                    column.as_ref(),
                )?;
            }
            nested::validate_field_values(field, column.as_ref(), context.float_policy())?;
            columns.push(data);
        }
        let metadata = Arc::new(metadata);
        let allocator = crate::owned_buffers::with_shared_credit(
            session.native_allocator(),
            Arc::clone(&metadata),
        );
        let rows = batch.num_rows();
        // Original arrays must release their buffer references before the
        // controlled owner asks Arrow to prove a unique standard allocation.
        drop(batch);
        let (retained, counts) = arrow_ownership::admit_batch_data_counted(
            Arc::clone(&schema),
            columns,
            rows,
            allocator.as_ref(),
            ownership,
        )?;
        let retained =
            nested::provider_batch(retained, Some(memory), &|| context.check_cancelled())?;
        // These pinned conversions only wrap already credited buffers. Nonzero
        // string offsets can allocate rebased offsets in Vortex, so decline that
        // retention receipt instead of using visible nbytes as capacity proof.
        let retained_capacity = (matches!(origin, Origin::LocalFile)
            && ownership.allows_zero_copy_transfer()
            && direct_coverage_buffers(&retained))
        .then(|| {
            // The transfer counters describe payload allocations. A decoder
            // can also retain a separate credit record per transferred buffer.
            let extra = match ownership {
                arrow_ownership::ArrowOwnershipPolicy::Leased(proof) => {
                    proof.retained_metadata(counts.transferred_buffer_regions)?
                }
                _ => 0,
            };
            counts
                .copied_allocation_bytes
                .checked_add(counts.transferred_allocation_bytes)?
                .checked_add(extra)?
                .checked_add(metadata.bytes())
        })
        .flatten();
        context.check_cancelled()?;
        // A view can retain variadic backing beyond a compact replay copy.
        let local_batch_capacity = retained_capacity.filter(|_| {
            schema.fields().iter().all(|field| {
                !matches!(
                    field.data_type(),
                    arrow_schema::DataType::Utf8
                        | arrow_schema::DataType::LargeUtf8
                        | arrow_schema::DataType::Utf8View
                )
            })
        });
        let schema = crate::native_temporal::arrow::schema(schema.as_ref())?;
        let array = context
            .native_session()
            .arrow()
            .with_preserved_decimal_storage()
            .from_arrow_record_batch(retained, &schema)
            .map_err(native_error)?;
        #[cfg(feature = "native-binary-objects")]
        crate::binary_object::validate_descriptors(&array, context)?;
        let input_logical_bytes = usize::try_from(array.nbytes()).map_err(native_error)?;
        context.check_cancelled()?;
        Ok((
            Self(Arc::new(MemorySourceOwner {
                bounds: MemorySourceBounds {
                    max_input_rows: array.len().max(1),
                    max_input_bytes: input_logical_bytes.max(1),
                    max_output_rows: array.len().max(1),
                    ..MemorySourceBounds::default()
                },
                array,
                session: session.clone(),
                input_logical_bytes,
                intake_payload_bytes_copied: 0,
                intake_columnar_buffer_bytes_copied: counts.copied_buffer_bytes,
                intake_columnar_copy_reasons: counts.copy_reasons,
                intake_columnar_buffer_bytes_transferred: counts.transferred_buffer_bytes,
                intake_columnar_buffer_regions_transferred: counts.transferred_buffer_regions,
                intake_columnar_allocation_bytes_transferred: counts.transferred_allocation_bytes,
                transfer_report: super::NativeTransferReport::default(),
                metadata: Some(metadata),
                local_batch_capacity,
                origin: super::MemoryOrigin::from_batch(is_batch),
                generated_range: None,
            })),
            retained_capacity,
        ))
    }
}

fn direct_coverage_buffers(batch: &RecordBatch) -> bool {
    use arrow_schema::DataType;
    batch
        .schema()
        .fields()
        .iter()
        .zip(batch.columns())
        .all(|(field, column)| {
            if !field.metadata().is_empty() {
                return false;
            }
            match field.data_type() {
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Utf8View
                // The local importer preserves the decimal physical width
                // and wraps the original temporal integer buffer.
                | DataType::Decimal32(..)
                | DataType::Decimal64(..)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Timestamp(..) => true,
                DataType::Utf8 => column
                    .as_string_opt::<i32>()
                    .is_some_and(|values| values.offsets()[0] == 0),
                DataType::LargeUtf8 => column
                    .as_string_opt::<i64>()
                    .is_some_and(|values| values.offsets()[0] == 0),
                _ => false,
            }
        })
}

fn schema_metadata_bytes(
    field: &arrow_schema::Field,
    origin: Origin,
    context: &NativeExecutionContext<'_>,
) -> Result<u64> {
    match origin {
        Origin::Caller => crate::native_payload_schema::arrow_field_metadata_bytes(field, context),
        Origin::LocalFile => {
            crate::native_payload_schema::arrow_file_metadata_bytes(field, context)
        }
    }
}

// Called only after the existing schema depth/type admission. Traversal
// borrows typed arrays; it neither clones buffer vectors nor visits row values.
fn variadic_metadata_bytes(
    array: &dyn arrow_array::Array,
    context: &NativeExecutionContext<'_>,
) -> Result<u64> {
    use crate::local_primitives::native_capacity::ReservedVec;
    use arrow_schema::DataType;

    // A flat field has no traversal state. Check its view handles in
    // place. Only enter the memory-accounted worklist for descendants.
    context.check_cancelled()?;
    let invalid = || memory_error("columnar array does not match its declared layout");
    let view_bytes = |buffers: usize| {
        u64::try_from(buffers)
            .ok()
            .and_then(|count| count.checked_mul(512))
            .ok_or_else(|| memory_error("columnar buffer metadata overflow"))
    };
    let leaf = |current: &dyn arrow_array::Array| match current.data_type() {
        DataType::Utf8View => view_bytes(
            current
                .as_string_view_opt()
                .ok_or_else(invalid)?
                .data_buffers()
                .len(),
        ),
        DataType::BinaryView => view_bytes(
            current
                .as_binary_view_opt()
                .ok_or_else(invalid)?
                .data_buffers()
                .len(),
        ),
        _ => Ok(0),
    };
    if !matches!(
        array.data_type(),
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::Dictionary(..)
            | DataType::RunEndEncoded(..)
    ) {
        return leaf(array);
    }
    let mut traversal = context.memory().reserve(0)?;
    let mut stack = ReservedVec::<(&dyn arrow_array::Array, usize)>::new(context.memory())?;
    let mut root = Some((array, 0));
    let mut total = 0_u64;

    while let Some((current, depth)) = root.take().or_else(|| stack.values.pop()) {
        context.check_cancelled()?;
        if depth > 24 {
            return Err(memory_error(
                "columnar buffer metadata exceeds schema traversal bounds",
            ));
        }
        traversal.resize(
            traversal
                .bytes()
                .checked_add(1024)
                .ok_or_else(|| memory_error("columnar metadata traversal overflow"))?,
        )?;
        match current.data_type() {
            DataType::Struct(_) => {
                let columns = current.as_struct_opt().ok_or_else(invalid)?.columns();
                stack.reserve(columns.len())?;
                for child in columns.iter().rev() {
                    stack.push((child.as_ref(), depth + 1))?;
                }
            }
            DataType::List(_) => {
                let child = current.as_list_opt::<i32>().ok_or_else(invalid)?.values();
                stack.push((child.as_ref(), depth + 1))?;
            }
            DataType::LargeList(_) => {
                let child = current.as_list_opt::<i64>().ok_or_else(invalid)?.values();
                stack.push((child.as_ref(), depth + 1))?;
            }
            DataType::FixedSizeList(..) => {
                let child = current
                    .as_fixed_size_list_opt()
                    .ok_or_else(invalid)?
                    .values();
                stack.push((child.as_ref(), depth + 1))?;
            }
            DataType::Dictionary(..) => {
                let child = current
                    .as_any_dictionary_opt()
                    .ok_or_else(invalid)?
                    .values();
                stack.push((child.as_ref(), depth + 1))?;
            }
            DataType::RunEndEncoded(..) => {
                let child = current.as_any_ree_opt().ok_or_else(invalid)?.values();
                stack.push((child.as_ref(), depth + 1))?;
            }
            _ => {
                total = total
                    .checked_add(leaf(current)?)
                    .ok_or_else(|| memory_error("columnar buffer metadata overflow"))?;
            }
        }
    }
    Ok(total)
}

#[cfg(test)]
#[path = "resident_memory_arrow_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "resident_memory_arrow_encoded_tests.rs"]
mod encoded_tests;

#[cfg(all(test, feature = "native-encoded-exchange-experiment"))]
#[path = "resident_memory_exchange_fixture_tests.rs"]
mod exchange_fixture_tests;

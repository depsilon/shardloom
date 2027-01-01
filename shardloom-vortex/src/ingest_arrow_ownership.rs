//! Admission at the Arrow-to-native ingest boundary. External buffers keep
//! validated native copies. A private decoder can transfer a unique standard
//! allocation only after complete capacity and alignment proof. This includes
//! Parquet and admitted independent buffers from projected IPC files.
//! A private decoder can also supply a full allocation already leased to
//! the same pool. Custom owners' reported capacity alone proves nothing.
//! Reader internals and provider allocations bypassing this boundary remain
//! outside this scope. Admitted buffers own credits for their full lifetime.

#[cfg(test)]
use std::sync::Arc;

#[cfg(test)]
use arrow_array::BooleanArray;
use arrow_array::{Array as _, ArrayRef, RecordBatch};
use shardloom_core::{Result, ShardLoomError};
use vortex::array::memory::HostAllocator;
use vortex::buffer::Alignment;

use super::stage_timing::{ArrowCopyReason, ArrowOwnershipCounts};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArrowOwnershipPolicy {
    #[default]
    ValidatedCopy,
    ControlledParquet,
    #[cfg(any(all(feature = "vortex-local-primitives", unix), test))]
    ControlledOwnedReader,
    #[cfg(all(
        feature = "vortex-local-primitives",
        feature = "universal-format-io",
        unix
    ))]
    Leased(crate::universal_format_io::demanded::ExactPayload),
}

impl ArrowOwnershipPolicy {
    pub(crate) const fn allows_zero_copy_transfer(self) -> bool {
        !matches!(self, Self::ValidatedCopy)
    }

    fn leased_multiple(self) -> Option<std::num::NonZeroUsize> {
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        if let Self::Leased(proof) = self {
            return Some(proof.allocation_multiple());
        }
        None
    }
}

struct CopyObservation {
    leased: Option<std::num::NonZeroUsize>,
    counts: ArrowOwnershipCounts,
    // The values keep every observed region alive until this synchronous batch
    // admission finishes. Addresses alone can be recycled (including temporary
    // buffers synthesized by Array::to_data) and cannot identify repeated work.
    // Query intake needs exact copy/transfer counts, but not repeat profiling.
    // Leave the map absent there: fixed counters need no observer heap owner.
    held: Option<std::collections::HashMap<(usize, usize), arrow_buffer::Buffer>>,
}

#[derive(Clone, Copy)]
enum RegionDisposition {
    Copied(ArrowCopyReason),
    Transferred { capacity: u64 },
}

impl Default for CopyObservation {
    fn default() -> Self {
        Self {
            counts: ArrowOwnershipCounts::default(),
            leased: None,
            held: Some(std::collections::HashMap::new()),
        }
    }
}

impl CopyObservation {
    fn observe_region(
        &mut self,
        buffer: &arrow_buffer::Buffer,
        disposition: RegionDisposition,
    ) -> Result<()> {
        let bytes = u64::try_from(buffer.len())
            .map_err(|_| ownership_error("Arrow observed buffer length overflow"))?;
        let charge = buffer_copy_allocation_bytes(buffer.len())?;
        self.counts.buffer_regions = self
            .counts
            .buffer_regions
            .checked_add(1)
            .ok_or_else(|| ownership_error("Arrow observed region count overflow"))?;
        match disposition {
            RegionDisposition::Transferred { capacity } => {
                self.counts.transferred_buffer_regions = self
                    .counts
                    .transferred_buffer_regions
                    .checked_add(1)
                    .ok_or_else(|| ownership_error("Arrow transferred region count overflow"))?;
                self.counts.transferred_buffer_bytes = self
                    .counts
                    .transferred_buffer_bytes
                    .checked_add(bytes)
                    .ok_or_else(|| ownership_error("Arrow transferred bytes overflow"))?;
                self.counts.transferred_allocation_bytes = self
                    .counts
                    .transferred_allocation_bytes
                    .checked_add(capacity)
                    .ok_or_else(|| ownership_error("Arrow transferred allocation overflow"))?;
            }
            RegionDisposition::Copied(reason) => {
                self.counts.copied_buffer_bytes = self
                    .counts
                    .copied_buffer_bytes
                    .checked_add(bytes)
                    .ok_or_else(|| ownership_error("Arrow observed copied bytes overflow"))?;
                self.counts.copied_allocation_bytes = self
                    .counts
                    .copied_allocation_bytes
                    .checked_add(charge)
                    .ok_or_else(|| ownership_error("Arrow observed allocation charge overflow"))?;
                self.counts.copy_reasons.record(reason, bytes);
            }
        }
        let Some(held) = &mut self.held else {
            return Ok(());
        };
        match held.entry((buffer.as_ptr().addr(), buffer.len())) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(buffer.clone());
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                self.counts.repeated_buffer_regions = self
                    .counts
                    .repeated_buffer_regions
                    .checked_add(1)
                    .ok_or_else(|| ownership_error("Arrow repeated region count overflow"))?;
                self.counts.repeated_buffer_bytes = self
                    .counts
                    .repeated_buffer_bytes
                    .checked_add(bytes)
                    .ok_or_else(|| ownership_error("Arrow repeated buffer bytes overflow"))?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
use crate::owned_buffers::ReservedHostAllocator;

/// Exact allocation charges for the copied buffer regions, including alignment
/// headroom and aligned empty buffers. This does not size original Arrow owners.
pub(crate) fn batch_copy_allocation_bytes(batch: &RecordBatch) -> Result<u64> {
    batch.columns().iter().try_fold(0_u64, |sum, array| {
        sum.checked_add(array_copy_allocation_bytes(array)?)
            .ok_or_else(|| ownership_error("Arrow intake size overflow"))
    })
}

fn array_copy_allocation_bytes(array: &ArrayRef) -> Result<u64> {
    let root = array.to_data();
    let mut sum = 0_u64;
    let mut stack = vec![&root];
    while let Some(data) = stack.pop() {
        for buffer in data.buffers() {
            sum = sum
                .checked_add(buffer_copy_allocation_bytes(buffer.len())?)
                .ok_or_else(|| ownership_error("Arrow intake size overflow"))?;
        }
        if let Some(nulls) = data.nulls() {
            sum = sum
                .checked_add(buffer_copy_allocation_bytes(nulls.buffer().len())?)
                .ok_or_else(|| ownership_error("Arrow validity size overflow"))?;
        }
        stack.extend(data.child_data().iter().rev());
    }
    Ok(sum)
}

fn buffer_copy_allocation_bytes(length: usize) -> Result<u64> {
    length
        .max(1)
        .checked_add(Alignment::DEFAULT_ALIGNMENT.as_usize())
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(|| ownership_error("Arrow copy allocation overflow"))
}

#[cfg(test)]
pub(crate) fn copy_batch(batch: RecordBatch, allocator: &dyn HostAllocator) -> Result<RecordBatch> {
    copy_batch_observed(batch, allocator, None)
}

/// Observe actual copies made by the existing credited allocator, without
/// changing ownership admission. No original owner survives the returned batch.
pub(crate) fn copy_batch_profiled(
    batch: RecordBatch,
    allocator: &dyn HostAllocator,
) -> Result<(RecordBatch, ArrowOwnershipCounts)> {
    let mut observation = CopyObservation::default();
    let retained = copy_batch_observed(batch, allocator, Some(&mut observation))?;
    Ok((retained, observation.counts))
}

/// The controlled-reader policy permits a transfer attempt, not unconditional
/// adoption. Every unsuitable buffer still receives the existing credited copy.
pub(crate) fn admit_batch_profiled(
    batch: RecordBatch,
    allocator: &dyn HostAllocator,
    policy: ArrowOwnershipPolicy,
) -> Result<(RecordBatch, ArrowOwnershipCounts)> {
    if !policy.allows_zero_copy_transfer() {
        return copy_batch_profiled(batch, allocator);
    }
    admit_batch_observed(
        batch,
        allocator,
        CopyObservation {
            leased: policy.leased_multiple(),
            ..CopyObservation::default()
        },
    )
}

/// Consume the query intake's validated physical descriptions without rebuilding
/// them from arrays. Its structural owner covers these descriptors and wrappers.
/// The original batch must be dropped first to permit unique-allocation proof;
/// aliased regions still require copies. These fixed-size counters never retain
/// original buffers or allocate the ingest profiler's repeated-region index.
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) fn admit_batch_data_counted(
    schema: arrow_schema::SchemaRef,
    columns: Vec<arrow_data::ArrayData>,
    rows: usize,
    allocator: &dyn HostAllocator,
    policy: ArrowOwnershipPolicy,
) -> Result<(RecordBatch, ArrowOwnershipCounts)> {
    let mut observation = CopyObservation {
        counts: ArrowOwnershipCounts::default(),
        leased: policy.leased_multiple(),
        held: None,
    };
    let columns = columns
        .into_iter()
        .map(|data| {
            if policy.allows_zero_copy_transfer() {
                admit_array_data(data, allocator, &mut observation)
            } else {
                copy_array_data(data, allocator, Some(&mut observation))
            }
            .map(arrow_array::make_array)
        })
        .collect::<Result<Vec<_>>>()?;
    let retained = RecordBatch::try_new_with_options(
        schema,
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(|error| {
        ownership_error(&format!("Arrow retained batch validation failed: {error}"))
    })?;
    Ok((retained, observation.counts))
}

fn admit_batch_observed(
    batch: RecordBatch,
    allocator: &dyn HostAllocator,
    mut observation: CopyObservation,
) -> Result<(RecordBatch, ArrowOwnershipCounts)> {
    let (schema, columns, rows) = batch.into_parts();
    let columns = columns
        .into_iter()
        .map(|array| {
            let data = array.to_data();
            // ArrayRef::into_data still clones its underlying buffers. Release
            // the original Arc before asking Arrow for unique allocation proof.
            drop(array);
            admit_array_data(data, allocator, &mut observation).map(arrow_array::make_array)
        })
        .collect::<Result<Vec<_>>>()?;
    let retained = RecordBatch::try_new_with_options(
        schema,
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(|error| {
        ownership_error(&format!("Arrow retained batch validation failed: {error}"))
    })?;
    Ok((retained, observation.counts))
}

struct ArrayTransformFrame {
    dtype: arrow_schema::DataType,
    length: usize,
    nulls: Option<arrow_buffer::NullBuffer>,
    offset: usize,
    buffers: Vec<arrow_buffer::Buffer>,
    remaining_children: std::vec::IntoIter<arrow_data::ArrayData>,
    built_children: Vec<arrow_data::ArrayData>,
}

fn transform_array_data(
    root: arrow_data::ArrayData,
    mut transform_buffers: impl FnMut(
        &arrow_schema::DataType,
        usize,
        Vec<arrow_buffer::Buffer>,
        Option<arrow_buffer::NullBuffer>,
    ) -> Result<(
        Vec<arrow_buffer::Buffer>,
        Option<arrow_buffer::NullBuffer>,
    )>,
) -> Result<arrow_data::ArrayData> {
    let mut stack = Vec::<ArrayTransformFrame>::new();
    let mut current = root;
    loop {
        let (dtype, length, nulls, offset, buffers, children) = current.into_parts();
        let (buffers, nulls) = transform_buffers(&dtype, offset, buffers, nulls)?;
        let child_count = children.len();
        let mut remaining_children = children.into_iter();
        if let Some(first_child) = remaining_children.next() {
            stack.push(ArrayTransformFrame {
                dtype,
                length,
                nulls,
                offset,
                buffers,
                remaining_children,
                built_children: Vec::with_capacity(child_count),
            });
            current = first_child;
            continue;
        }
        let mut completed = arrow_data::ArrayData::builder(dtype)
            .len(length)
            .offset(offset)
            .buffers(buffers)
            .nulls(nulls)
            .build()
            .map_err(|error| {
                ownership_error(&format!("Arrow retained array validation failed: {error}"))
            })?;
        loop {
            let Some(mut frame) = stack.pop() else {
                return Ok(completed);
            };
            frame.built_children.push(completed);
            if let Some(next_child) = frame.remaining_children.next() {
                stack.push(frame);
                current = next_child;
                break;
            }
            completed = arrow_data::ArrayData::builder(frame.dtype)
                .len(frame.length)
                .offset(frame.offset)
                .buffers(frame.buffers)
                .nulls(frame.nulls)
                .child_data(frame.built_children)
                .build()
                .map_err(|error| {
                    ownership_error(&format!("Arrow retained array validation failed: {error}"))
                })?;
        }
    }
}

fn admit_array_data(
    data: arrow_data::ArrayData,
    allocator: &dyn HostAllocator,
    observation: &mut CopyObservation,
) -> Result<arrow_data::ArrayData> {
    transform_array_data(data, |dtype, offset, buffers, nulls| {
        let layout = arrow_data::layout(dtype);
        let buffers = buffers
            .into_iter()
            .enumerate()
            .map(|(index, buffer)| {
                let alignment = match layout.buffers.get(index) {
                    Some(arrow_data::BufferSpec::FixedWidth { alignment, .. }) => Some(*alignment),
                    Some(
                        arrow_data::BufferSpec::VariableWidth | arrow_data::BufferSpec::BitMap,
                    ) => Some(1),
                    None if layout.variadic => Some(1),
                    _ => None,
                };
                admit_buffer(
                    buffer,
                    alignment.filter(|_| offset == 0),
                    allocator,
                    observation,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let nulls = nulls
            .map(|nulls| -> Result<_> {
                let bits = nulls.into_inner();
                let bit_offset = bits.offset();
                let bit_length = bits.len();
                let buffer = admit_buffer(
                    bits.into_inner(),
                    (bit_offset == 0).then_some(1),
                    allocator,
                    observation,
                )?;
                Ok(arrow_buffer::NullBuffer::new(
                    arrow_buffer::BooleanBuffer::new(buffer, bit_offset, bit_length),
                ))
            })
            .transpose()?;
        Ok((buffers, nulls))
    })
}

fn admit_buffer(
    buffer: arrow_buffer::Buffer,
    alignment: Option<usize>,
    allocator: &dyn HostAllocator,
    observation: &mut CopyObservation,
) -> Result<arrow_buffer::Buffer> {
    let copy_charge = buffer_copy_allocation_bytes(buffer.len())?;
    let (buffer, reason) = if buffer.is_empty() {
        (buffer, ArrowCopyReason::EmptyRegion)
    } else if buffer.ptr_offset() != 0 {
        (buffer, ArrowCopyReason::NonzeroPointerOffset)
    } else if alignment.is_none() {
        (buffer, ArrowCopyReason::UnknownAlignment)
    } else if alignment.is_some_and(|align| !buffer.as_ptr().addr().is_multiple_of(align)) {
        (buffer, ArrowCopyReason::MisalignedPointer)
    } else if let Some(multiple) = observation.leased {
        // These controlled constructors expose the entire decoded length
        // before Arrow may shorten a child. Include the provider's padding.
        // Opaque public buffers never enter this branch.
        let capacity = buffer
            .capacity()
            .checked_next_multiple_of(multiple.get())
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(|| ownership_error("Arrow leased allocation size overflow"))?;
        if capacity >= buffer.len() as u64 && capacity <= copy_charge {
            return retain_transfer(buffer, capacity, 0, allocator, observation);
        }
        (buffer, ArrowCopyReason::ExcessCapacity)
    } else {
        match buffer.into_mutable() {
            Ok(mutable) => {
                // Arrow 60.2.0 succeeds only for Arc-unique Standard(Layout)
                // owners. MutableBuffer capacity is that complete Layout size;
                // opaque allocations never reach this branch.
                let capacity = mutable.capacity();
                let buffer = arrow_buffer::Buffer::from(mutable);
                let capacity_u64 = u64::try_from(capacity)
                    .map_err(|_| ownership_error("Arrow standard allocation size overflow"))?;
                if capacity_u64 <= copy_charge {
                    return retain_transfer(buffer, capacity_u64, capacity, allocator, observation);
                }
                (buffer, ArrowCopyReason::ExcessCapacity)
            }
            Err(buffer) => (buffer, ArrowCopyReason::UniqueStandardOwnerUnproved),
        }
    };
    observation.observe_region(&buffer, RegionDisposition::Copied(reason))?;
    let length = buffer.len();
    let mut admitted = allocator
        .allocate(length.max(1), Alignment::DEFAULT_ALIGNMENT)
        .map_err(|error| ownership_error(&error.to_string()))?;
    admitted.as_mut_slice()[..length].copy_from_slice(buffer.as_slice());
    let retained = arrow_buffer::Buffer::from(bytes::Bytes::from_owner(admitted.freeze()));
    Ok(if length == 0 {
        retained.slice_with_length(0, 0)
    } else {
        retained
    })
}

fn retain_transfer(
    buffer: arrow_buffer::Buffer,
    capacity: u64,
    additional: usize,
    allocator: &dyn HostAllocator,
    observation: &mut CopyObservation,
) -> Result<arrow_buffer::Buffer> {
    let reservation = allocator
        .reserve_external(additional)
        .map_err(|error| ownership_error(&error.to_string()))?;
    let retained = arrow_buffer::Buffer::from(bytes::Bytes::from_owner(TransferredArrowOwner {
        buffer,
        _reservation: reservation,
    }));
    observation.observe_region(&retained, RegionDisposition::Transferred { capacity })?;
    Ok(retained)
}

// Field order releases allocation storage before the last native credit.
struct TransferredArrowOwner {
    buffer: arrow_buffer::Buffer,
    _reservation: vortex::array::memory::HostMemoryReservation,
}

impl AsRef<[u8]> for TransferredArrowOwner {
    fn as_ref(&self) -> &[u8] {
        self.buffer.as_slice()
    }
}

fn copy_batch_observed(
    batch: RecordBatch,
    allocator: &dyn HostAllocator,
    mut observation: Option<&mut CopyObservation>,
) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .map(|array| copy_array(array, allocator, observation.as_deref_mut()))
        .collect::<Result<Vec<_>>>()?;
    let schema = batch.schema();
    let rows = batch.num_rows();
    // Only newly admitted copies survive this boundary. The optional observer
    // retains original regions until validation finishes to prevent address
    // reuse from masquerading as repeated copy work.
    drop(batch);
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(|error| ownership_error(&format!("Arrow retained batch validation failed: {error}")))
}

fn copy_array(
    array: &ArrayRef,
    allocator: &dyn HostAllocator,
    observation: Option<&mut CopyObservation>,
) -> Result<ArrayRef> {
    copy_array_data(array.to_data(), allocator, observation).map(arrow_array::make_array)
}

fn copy_owned_buffer(
    buffer: &arrow_buffer::Buffer,
    allocator: &dyn HostAllocator,
    observation: Option<&mut CopyObservation>,
) -> Result<arrow_buffer::Buffer> {
    // Pinned Arrow 59.3 exposes the custom owner's visible byte length as
    // capacity, so neither capacity nor pointer identity proves ownership.
    // Copy every referenced region. Empty typed buffers still need an
    // aligned pointer: retain a one-byte allocation behind an empty slice.
    let length = buffer.len();
    if let Some(observation) = observation {
        observation.observe_region(
            buffer,
            RegionDisposition::Copied(ArrowCopyReason::CopyPolicy),
        )?;
    }
    let mut admitted = allocator
        .allocate(length.max(1), Alignment::DEFAULT_ALIGNMENT)
        .map_err(|error| ownership_error(&error.to_string()))?;
    admitted.as_mut_slice()[..length].copy_from_slice(buffer.as_slice());
    let retained: arrow_buffer::Buffer = bytes::Bytes::from_owner(admitted.freeze()).into();
    Ok(if length == 0 {
        retained.slice_with_length(0, 0)
    } else {
        retained
    })
}

fn copy_array_data(
    data: arrow_data::ArrayData,
    allocator: &dyn HostAllocator,
    mut observation: Option<&mut CopyObservation>,
) -> Result<arrow_data::ArrayData> {
    transform_array_data(data, |_, _, mut buffers, nulls| {
        for buffer in &mut buffers {
            *buffer = copy_owned_buffer(buffer, allocator, observation.as_deref_mut())?;
        }
        let nulls = nulls
            .map(|nulls| -> Result<_> {
                let bits = nulls.into_inner();
                let bit_offset = bits.offset();
                let bit_length = bits.len();
                let copied =
                    copy_owned_buffer(&bits.into_inner(), allocator, observation.as_deref_mut())?;
                Ok(arrow_buffer::NullBuffer::new(
                    arrow_buffer::BooleanBuffer::new(copied, bit_offset, bit_length),
                ))
            })
            .transpose()?;
        Ok((buffers, nulls))
    })
}

fn ownership_error(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native ingest ownership: {message}; no fallback execution was attempted"
    ))
}

/// Copied bytes at this boundary, including validity, offsets and every referenced
/// child region. Unlike the allocation charge, this excludes alignment headroom.
#[cfg(test)]
pub(crate) fn batch_copy_buffer_bytes(batch: &RecordBatch) -> Result<u64> {
    fn array_bytes(array: &ArrayRef) -> Result<u64> {
        let root = array.to_data();
        let mut bytes = 0_u64;
        let mut stack = vec![&root];
        while let Some(data) = stack.pop() {
            for buffer in data.buffers() {
                bytes = bytes
                    .checked_add(buffer.len() as u64)
                    .ok_or_else(|| ownership_error("Arrow copied buffer size overflow"))?;
            }
            if let Some(nulls) = data.nulls() {
                bytes = bytes
                    .checked_add(nulls.buffer().len() as u64)
                    .ok_or_else(|| ownership_error("Arrow copied validity size overflow"))?;
            }
            stack.extend(data.child_data().iter().rev());
        }
        Ok(bytes)
    }
    batch.columns().iter().try_fold(0_u64, |bytes, array| {
        bytes
            .checked_add(array_bytes(array)?)
            .ok_or_else(|| ownership_error("Arrow copied batch size overflow"))
    })
}

#[cfg(test)]
#[path = "ingest_arrow_transfer_tests.rs"]
mod transfer_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use shardloom_exec::live_memory::LiveMemoryPool;
    use vortex::{VortexSessionDefault as _, arrow::ArrowSessionExt as _};

    fn batch() -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("renamed_id", DataType::Int64, true),
                Field::new("renamed_text", DataType::Utf8, true),
                Field::new("renamed_flag", DataType::Boolean, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(1_i64 << 60),
                    None,
                    Some(-7),
                    Some(5),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("λ"),
                    Some(""),
                    None,
                    Some("tail"),
                ])),
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    None,
                    Some(false),
                    Some(true),
                ])),
            ],
        )
        .unwrap()
        .slice(1, 2)
    }

    #[test]
    fn native_copies_and_imported_slices_retain_allocation_credit() {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let input = batch();
        let expected = input.clone();
        let bytes = batch_copy_allocation_bytes(&input).unwrap();
        let pointer = input.column(0).to_data().buffers()[0].as_ptr();
        let retained = copy_batch(input, &ReservedHostAllocator::new(memory.clone())).unwrap();
        assert_eq!(&retained, &expected);
        assert_ne!(retained.column(0).to_data().buffers()[0].as_ptr(), pointer);
        assert_eq!(memory.snapshot().reserved_bytes, bytes);
        let session = vortex::session::VortexSession::default();
        let schema = retained.schema();
        let native = session
            .arrow()
            .from_arrow_record_batch(retained, schema.as_ref())
            .unwrap();
        let imported_bytes = memory.snapshot().reserved_bytes;
        assert!(imported_bytes > 0 && imported_bytes <= bytes);
        let slice = native.slice(0..1).unwrap();
        drop(native);
        assert!(memory.snapshot().reserved_bytes > 0);
        assert!(memory.snapshot().reserved_bytes <= imported_bytes);
        drop(slice);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn repeated_intake_copies_and_denial_releases_every_credit() {
        let input = batch();
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let external =
            copy_batch(input.clone(), &ReservedHostAllocator::new(memory.clone())).unwrap();
        let original_pointer = external.column(0).to_data().buffers()[0].as_ptr();
        let copy_memory = LiveMemoryPool::new(1 << 20).unwrap();
        let copied =
            copy_batch(external, &ReservedHostAllocator::new(copy_memory.clone())).unwrap();
        assert_eq!(copied, input);
        assert_ne!(
            copied.column(0).to_data().buffers()[0].as_ptr(),
            original_pointer
        );
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        assert!(copy_memory.snapshot().reserved_bytes > 0);
        drop(copied);
        assert_eq!(copy_memory.snapshot().reserved_bytes, 0);
        // Admit the first buffer, then reject a later allocation. Every earlier
        // successful allocation must release its credit on the error path.
        let denied = LiveMemoryPool::new(512).unwrap();
        assert!(copy_batch(input, &ReservedHostAllocator::new(denied.clone())).is_err());
        assert!(denied.snapshot().peak_reserved_bytes > 0);
        assert_eq!(denied.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn string_views_preserve_sliced_values_and_buffer_credit_until_last_owner() {
        use arrow_array::builder::StringViewBuilder;
        use vortex::array::{
            VortexSessionExecute as _,
            arrays::{Struct, struct_::StructArrayExt as _},
            dtype::{DType, Nullability},
            scalar::Scalar,
        };

        let values = [
            Some("prefix outside slice"),
            Some("λ"),
            None,
            Some("first outlined value in its own buffer"),
            Some("second outlined value in a different buffer"),
            Some("tail outside slice"),
        ];
        let mut builder = StringViewBuilder::new().with_fixed_block_size(32);
        builder.extend(values);
        let array = builder.finish();
        assert!(array.data_buffers().len() > 1);
        let input = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "text",
                DataType::Utf8View,
                true,
            )])),
            vec![Arc::new(array)],
        )
        .unwrap()
        .slice(1, 4);
        let expected = input.clone();
        let bytes = batch_copy_allocation_bytes(&input).unwrap();
        let memory = LiveMemoryPool::new(bytes).unwrap();
        let copied =
            copy_batch(input.clone(), &ReservedHostAllocator::new(memory.clone())).unwrap();
        assert_eq!(copied, expected);
        for (original, retained) in input
            .column(0)
            .to_data()
            .buffers()
            .iter()
            .zip(copied.column(0).to_data().buffers())
        {
            assert_ne!(original.as_ptr(), retained.as_ptr());
        }
        assert_eq!(memory.snapshot().reserved_bytes, bytes);
        let session = vortex::session::VortexSession::default();
        let schema = copied.schema();
        let native = session
            .arrow()
            .from_arrow_record_batch(copied, schema.as_ref())
            .unwrap();
        let structure = native.as_::<Struct>();
        let column = structure.unmasked_field(0);
        assert_eq!(column.dtype(), &DType::Utf8(Nullability::Nullable));
        let mut ctx = session.create_execution_ctx();
        for (row, value) in values[1..5].iter().enumerate() {
            let expected = value.map_or_else(
                || Scalar::null(column.dtype().clone()),
                |value| Scalar::utf8(value, Nullability::Nullable),
            );
            assert_eq!(column.execute_scalar(row, &mut ctx).unwrap(), expected);
        }
        let slice = native.slice(2..3).unwrap();
        drop(native);
        assert!(memory.snapshot().reserved_bytes > 0);
        assert!(memory.snapshot().reserved_bytes <= bytes);
        drop(slice);
        assert_eq!(memory.snapshot().reserved_bytes, 0);

        // Reject after copying some buffers, then prove partial ownership drains.
        let denied = LiveMemoryPool::new(bytes - 1).unwrap();
        assert!(copy_batch(input, &ReservedHostAllocator::new(denied.clone())).is_err());
        assert!(denied.snapshot().peak_reserved_bytes > 0);
        assert_eq!(denied.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn positive_custom_capacity_does_not_retain_a_large_hidden_owner() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct HiddenOwner {
            backing: Vec<u8>,
            dropped: Arc<AtomicBool>,
        }
        impl AsRef<[u8]> for HiddenOwner {
            fn as_ref(&self) -> &[u8] {
                &self.backing[..1]
            }
        }
        impl Drop for HiddenOwner {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let values = BooleanArray::from(vec![true, false, true, false]);
        let data = values.to_data();
        let mut buffers = data.buffers().to_vec();
        buffers[0] = bytes::Bytes::from_owner(HiddenOwner {
            backing: vec![0b0101; 65536],
            dropped: Arc::clone(&dropped),
        })
        .into();
        // Pinned Arrow's custom capacity reports the exposed byte, despite the
        // owner retaining a much larger allocation. No zero-capacity sentinel.
        assert_eq!(buffers[0].capacity(), 1);
        let original_pointer = buffers[0].as_ptr();
        let array = arrow_array::make_array(data.into_builder().buffers(buffers).build().unwrap());
        let schema = Arc::new(Schema::new(vec![Field::new(
            "flag",
            DataType::Boolean,
            false,
        )]));
        let input = RecordBatch::try_new(Arc::clone(&schema), vec![array]).unwrap();
        let memory = LiveMemoryPool::new(1024).unwrap();
        let copied = copy_batch(input, &ReservedHostAllocator::new(memory.clone())).unwrap();
        assert!(dropped.load(Ordering::SeqCst));
        assert_ne!(
            copied.column(0).to_data().buffers()[0].as_ptr(),
            original_pointer
        );
        assert_eq!(
            copied,
            RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap()
        );
        assert_eq!(
            memory.snapshot().reserved_bytes,
            1 + Alignment::DEFAULT_ALIGNMENT.as_usize() as u64
        );
        drop(copied);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn empty_numeric_and_nullable_buffers_keep_alignment_without_opaque_owners() {
        let input = RecordBatch::new_empty(batch().schema());
        let memory = LiveMemoryPool::new(65536).unwrap();
        let retained =
            copy_batch(input.clone(), &ReservedHostAllocator::new(memory.clone())).unwrap();
        assert_eq!(retained, input);
        for buffer in retained.column(0).to_data().buffers() {
            assert_eq!(buffer.as_ptr().align_offset(std::mem::align_of::<i64>()), 0);
        }
        let schema = retained.schema();
        let native = vortex::session::VortexSession::default()
            .arrow()
            .from_arrow_record_batch(retained, schema.as_ref())
            .unwrap();
        assert_eq!(native.len(), 0);
        drop(native);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn controlled_copies_record_only_the_first_failed_transfer_proof() {
        use arrow_buffer::Buffer;
        let shared = Buffer::from_vec(vec![1_u8; 8]);
        let misaligned = Buffer::from_vec(vec![2_u8; 8]);
        let stricter_alignment = 1 << (misaligned.as_ptr().addr().trailing_zeros() + 1);
        let mut oversized = Vec::with_capacity(4096);
        oversized.extend([3_u8; 8]);
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let allocator = ReservedHostAllocator::new(memory.clone());
        let mut observation = CopyObservation::default();
        for (buffer, align) in [
            (Buffer::from_vec(Vec::<u8>::new()), None),
            (shared.slice_with_length(1, 7), None),
            (Buffer::from_vec(vec![4_u8; 8]), None),
            (misaligned, Some(stricter_alignment)),
            (shared.clone(), Some(1)),
            (Buffer::from_vec(oversized), Some(1)),
            (Buffer::from_vec(vec![5_u8; 8]), Some(1)),
        ] {
            drop(admit_buffer(buffer, align, &allocator, &mut observation).unwrap());
        }
        let counts = observation.counts;
        assert_eq!(counts.buffer_regions, 7);
        assert_eq!(counts.transferred_buffer_regions, 1);
        assert_eq!(counts.copied_buffer_bytes, 39);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&counts.copy_reasons.evidence_json())
                .unwrap(),
            serde_json::json!({
                "empty_region": {"regions": 1, "visible_bytes": 0},
                "nonzero_pointer_offset": {"regions": 1, "visible_bytes": 7},
                "unknown_alignment": {"regions": 1, "visible_bytes": 8},
                "misaligned_pointer": {"regions": 1, "visible_bytes": 8},
                "unique_standard_owner_unproved": {"regions": 1, "visible_bytes": 8},
                "capacity_exceeds_copy_charge": {"regions": 1, "visible_bytes": 8}
            })
        );
        drop(observation);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn observed_copies_count_shared_values_and_validity_without_reusing_them() {
        let shared: ArrayRef = Arc::new(Int64Array::from(vec![Some(7), None, Some(-3)]));
        let input = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("left", DataType::Int64, true),
                Field::new("right", DataType::Int64, true),
            ])),
            vec![Arc::clone(&shared), shared],
        )
        .unwrap();
        let expected = input.clone();
        let charge = batch_copy_allocation_bytes(&input).unwrap();
        let memory = LiveMemoryPool::new(charge).unwrap();
        let (copied, counts) =
            copy_batch_profiled(input, &ReservedHostAllocator::new(memory.clone())).unwrap();
        assert_eq!(copied, expected);
        assert_eq!(counts.buffer_regions, 4);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&counts.copy_reasons.evidence_json())
                .unwrap(),
            serde_json::json!({"policy_requires_copy": {"regions": 4, "visible_bytes": counts.copied_buffer_bytes}})
        );
        assert_eq!(counts.repeated_buffer_regions, 2);
        assert_eq!(counts.copied_buffer_bytes, 2 * (3 * 8 + 1));
        assert_eq!(counts.repeated_buffer_bytes, 3 * 8 + 1);
        assert_eq!(counts.copied_allocation_bytes, charge);
        assert_eq!(memory.snapshot().reserved_bytes, charge);
        for index in 0..2 {
            assert_ne!(
                copied.column(index).to_data().buffers()[0].as_ptr(),
                expected.column(index).to_data().buffers()[0].as_ptr()
            );
        }
        assert_ne!(
            copied.column(0).to_data().buffers()[0].as_ptr(),
            copied.column(1).to_data().buffers()[0].as_ptr()
        );
        drop(copied);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn observed_regions_require_the_same_visible_length_and_hold_their_owner() {
        use std::sync::atomic::{AtomicBool, Ordering};
        struct Owner(Arc<AtomicBool>, [u8; 32]);
        impl AsRef<[u8]> for Owner {
            fn as_ref(&self) -> &[u8] {
                &self.1
            }
        }
        impl Drop for Owner {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let buffer: arrow_buffer::Buffer =
            bytes::Bytes::from_owner(Owner(Arc::clone(&dropped), [7; 32])).into();
        let mut observer = CopyObservation::default();
        for region in [&buffer, &buffer.slice_with_length(0, 16), &buffer] {
            observer
                .observe_region(
                    region,
                    RegionDisposition::Copied(ArrowCopyReason::CopyPolicy),
                )
                .unwrap();
        }
        drop(buffer);
        assert!(!dropped.load(Ordering::SeqCst));
        assert_eq!(observer.counts.buffer_regions, 3);
        assert_eq!(observer.counts.copied_buffer_bytes, 80);
        assert_eq!(observer.counts.repeated_buffer_regions, 1);
        assert_eq!(observer.counts.repeated_buffer_bytes, 32);
        drop(observer);
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn failed_observed_copy_releases_partial_credits_and_the_hidden_source_owner() {
        use std::sync::atomic::{AtomicBool, Ordering};
        struct Hidden(Arc<AtomicBool>, Vec<u8>);
        impl AsRef<[u8]> for Hidden {
            fn as_ref(&self) -> &[u8] {
                &self.1[..1]
            }
        }
        impl Drop for Hidden {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let data = BooleanArray::from(vec![true, false]).to_data();
        let buffer: arrow_buffer::Buffer =
            bytes::Bytes::from_owner(Hidden(Arc::clone(&dropped), vec![1; 65536])).into();
        let array =
            arrow_array::make_array(data.into_builder().buffers(vec![buffer]).build().unwrap());
        let input = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Boolean, false),
                Field::new("b", DataType::Boolean, false),
            ])),
            vec![Arc::clone(&array), array],
        )
        .unwrap();
        let memory = LiveMemoryPool::new(buffer_copy_allocation_bytes(1).unwrap()).unwrap();
        assert!(copy_batch_profiled(input, &ReservedHostAllocator::new(memory.clone())).is_err());
        assert!(memory.snapshot().peak_reserved_bytes > 0);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn deep_nested_ownership_copy_and_transfer_on_small_stack() {
        use arrow_array::{ListArray, StructArray};
        use arrow_buffer::OffsetBuffer;

        let handle = std::thread::Builder::new()
            .name("ingest_arrow_ownership::small_stack".into())
            .stack_size(128 * 1024)
            .spawn(|| {
                let mut current: ArrayRef = Arc::new(Int64Array::from(vec![Some(42), None]));
                for level in 0..2_048 {
                    let field = Arc::new(Field::new("item", current.data_type().clone(), true));
                    current = if level % 2 == 0 {
                        Arc::new(ListArray::new(
                            field,
                            OffsetBuffer::new(vec![0_i32, 1, 2].into()),
                            current,
                            Some(vec![true, false].into()),
                        ))
                    } else {
                        Arc::new(StructArray::new(
                            vec![field].into(),
                            vec![current],
                            Some(vec![true, false].into()),
                        ))
                    };
                }
                let input = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new(
                        "deep",
                        current.data_type().clone(),
                        true,
                    )])),
                    vec![current],
                )
                .unwrap();
                let alloc_bytes = batch_copy_allocation_bytes(&input).unwrap();
                let buffer_bytes = batch_copy_buffer_bytes(&input).unwrap();
                assert!(alloc_bytes > buffer_bytes);

                let memory = LiveMemoryPool::new(alloc_bytes * 2).unwrap();
                let copied =
                    copy_batch(input.clone(), &ReservedHostAllocator::new(memory.clone())).unwrap();
                assert_eq!(&copied, &input);
                assert_eq!(memory.snapshot().reserved_bytes, alloc_bytes);
                drop(copied);
                assert_eq!(memory.snapshot().reserved_bytes, 0);

                let (admitted, counts) = admit_batch_profiled(
                    input.clone(),
                    &ReservedHostAllocator::new(memory.clone()),
                    ArrowOwnershipPolicy::ControlledParquet,
                )
                .unwrap();
                assert_eq!(&admitted, &input);
                assert!(counts.buffer_regions > 2_048);
                drop(admitted);
                assert_eq!(memory.snapshot().reserved_bytes, 0);

                let tiny = LiveMemoryPool::new(alloc_bytes / 2).unwrap();
                assert!(copy_batch(input, &ReservedHostAllocator::new(tiny.clone())).is_err());
                assert_eq!(tiny.snapshot().reserved_bytes, 0);
            })
            .unwrap();
        handle.join().unwrap();
    }
}

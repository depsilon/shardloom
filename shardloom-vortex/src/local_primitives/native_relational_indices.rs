//! Native positions keep their source extent and validity across every field.
//! Raw provider indices have no such proof and retain ordinary validation.

use super::{
    ArrayRef, DType, NativeExecutionContext, NativeNumericOwner, PType, Result, failed,
    result_batch, vortex_error,
};
use vortex::array::{
    VortexSessionExecute as _,
    arrays::{Primitive, slice::SliceReduce},
    dtype::Nullability,
    memory::HostMemorySessionExt as _,
};

/// Only the checked generator and a prefix of its immutable output,
/// optionally masking already checked values, can construct this owner.
/// An arbitrary primitive cannot prove extent, order or nullability.
pub(crate) struct TakeIndices {
    source_len: usize,
    owner: NativeNumericOwner,
    identity: bool,
}

/// Only successful lookups of present rows count as reused. An absent
/// prefix means every present coordinate was proved, so no take is due.
pub(in crate::local_primitives) struct MaskedPrefix {
    pub(in crate::local_primitives) indices: Option<TakeIndices>,
    pub(in crate::local_primitives) reused: usize,
}

impl TakeIndices {
    fn bind(
        array: &ArrayRef,
        source_len: usize,
        rows: usize,
        identity: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let primitive = array
            .as_opt::<Primitive>()
            .ok_or_else(|| failed("checked indices require primitive storage"))?;
        if array.len() != rows || primitive.ptype() != index_type(source_len) {
            return Err(failed("checked indices changed type or extent"));
        }
        let owner = NativeNumericOwner::new(
            primitive.into_owned(),
            &mut context.native_session().create_execution_ctx(),
        )?;
        Ok(Self {
            source_len,
            owner,
            identity,
        })
    }

    pub(in crate::local_primitives) fn array(&self) -> &ArrayRef {
        self.owner.primitive().as_ref()
    }

    pub(in crate::local_primitives) fn checked(
        &self,
        len: usize,
    ) -> Result<(&NativeNumericOwner, bool)> {
        if self.source_len != len {
            return Err(failed("native selection source extent changed"));
        }
        Ok((&self.owner, self.identity))
    }

    // The checked owner is already a primitive. Keep a physical view over
    // its buffer and validity instead of a deferred expression at this boundary.
    fn primitive_prefix(&self, rows: usize) -> Result<ArrayRef> {
        if rows == self.owner.len() {
            return Ok(self.array().clone());
        }
        <Primitive as SliceReduce>::slice(self.owner.primitive().as_view(), 0..rows)
            .map_err(vortex_error)?
            .ok_or_else(|| failed("provider declined a checked primitive prefix"))
    }

    /// A validation-only selection may turn already proved entries into
    /// holes. Keep the immutable coordinate buffer, including its original
    /// owner. Only a fresh validity bitmap is charged to the current pool.
    /// The predicate receives source coordinates, never output ordinals
    /// or null placeholders. A missing build row stays missing.
    /// No result gather or key lookup can inherit this temporary mask.
    pub(in crate::local_primitives) fn try_masked_prefix(
        &self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        covered: impl Fn(usize) -> bool,
    ) -> Result<Option<MaskedPrefix>> {
        use crate::owned_buffers::{
            ReservedHostAllocator, allocation_capacity, bool_array_with_retained_buffer,
        };
        use vortex::{
            array::{IntoArray as _, validity::Validity},
            buffer::{Alignment, BitBuffer},
        };
        context.check_cancelled()?;
        if rows > self.owner.len() {
            return Err(failed("retained positions exceed the checked selection"));
        }
        let positions = crate::local_primitives::native_payload::Rows::Native(&self.owner);
        let mut reused = 0;
        // Defer the bitmap until an actual value still needs validation.
        let mut first = 0;
        while first < rows {
            if first.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if let Some(index) = positions.at(first) {
                if !covered(index) {
                    break;
                }
                reused += 1;
            }
            first += 1;
        }
        if first == rows {
            return Ok((reused != 0).then_some(MaskedPrefix {
                indices: None,
                reused,
            }));
        }
        let bytes = rows.div_ceil(8);
        let alignment = Alignment::none();
        let size = allocation_capacity(bytes, alignment).map_err(vortex_error)?;
        if !crate::local_primitives::native_capacity::has_headroom(context.memory(), size) {
            return Ok(None);
        }
        let Some(mut buffer) = ReservedHostAllocator::new(context.memory().clone())
            .try_allocate(bytes, alignment)
            .map_err(vortex_error)?
        else {
            return Ok(None);
        };
        let bits = buffer.as_mut_slice();
        bits.fill(0);
        bits[first / 8] |= 1 << (first % 8);
        for row in first + 1..rows {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(index) = positions.at(row) else {
                continue;
            };
            if covered(index) {
                reused += 1;
            } else {
                bits[row / 8] |= 1 << (row % 8);
            }
        }
        if reused == 0 {
            return Ok(None);
        }
        let mask = bool_array_with_retained_buffer(
            BitBuffer::new(buffer.freeze(), rows),
            Validity::NonNullable,
        )
        .map_err(vortex_error)?
        .into_array();
        let prefix = self.primitive_prefix(rows)?;
        let Some(values) = prefix.as_opt::<Primitive>() else {
            return Ok(None);
        };
        let Some(data) = values.buffer_handle().as_host_opt() else {
            return Ok(None);
        };
        let array = result_batch::primitive(values.ptype(), data.clone(), Validity::Array(mask));
        let indices = Self::bind(&array, self.source_len, rows, false, context)?;
        Ok(Some(MaskedPrefix {
            indices: Some(indices),
            reused,
        }))
    }

    pub(in crate::local_primitives) fn prefix(
        &self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        if rows > self.owner.len() {
            return Err(failed("retained positions exceed the checked selection"));
        }
        let indices = self.primitive_prefix(rows)?;
        Self::bind(
            &indices,
            self.source_len,
            rows,
            self.identity && rows == self.source_len,
            context,
        )
    }
}

#[derive(Clone, Copy)]
pub(crate) enum IndexInput<'a> {
    Raw(Option<&'a ArrayRef>),
    Checked(&'a TakeIndices),
}

impl<'a> IndexInput<'a> {
    pub(in crate::local_primitives) fn optional(indices: Option<&'a TakeIndices>) -> Self {
        indices.map_or(Self::Raw(None), Self::Checked)
    }

    /// Unwrap only for provider calls, shape checks and early admission.
    pub(in crate::local_primitives) fn array(self, len: usize) -> Result<Option<&'a ArrayRef>> {
        match self {
            Self::Raw(indices) => Ok(indices),
            Self::Checked(positions) => {
                positions.checked(len)?;
                Ok(Some(positions.array()))
            }
        }
    }
}

impl<'a> From<&'a TakeIndices> for IndexInput<'a> {
    fn from(value: &'a TakeIndices) -> Self {
        Self::Checked(value)
    }
}

impl<'a> From<Option<&'a ArrayRef>> for IndexInput<'a> {
    fn from(value: Option<&'a ArrayRef>) -> Self {
        Self::Raw(value)
    }
}

impl<'a> From<&'a ArrayRef> for IndexInput<'a> {
    fn from(value: &'a ArrayRef) -> Self {
        Self::Raw(Some(value))
    }
}

/// The whole source extent bounds a position. Output cardinality alone
/// cannot prove that an address fits. Semantic ordinal fields stay U64.
pub(in crate::local_primitives) fn index_type(source_len: usize) -> PType {
    let last = source_len.saturating_sub(1);
    if u16::try_from(last).is_ok() {
        PType::U16
    } else if u32::try_from(last).is_ok() {
        PType::U32
    } else {
        PType::U64
    }
}

pub(crate) fn take_indices(
    source_len: usize,
    rows: usize,
    nullable: bool,
    context: &NativeExecutionContext<'_>,
    mut value: impl FnMut(usize) -> Result<Option<usize>>,
) -> Result<TakeIndices> {
    let mut identity = rows == source_len;
    let indices = take_indices_in(
        source_len,
        rows,
        nullable,
        context.cancellation(),
        &context.native_session().host_allocator(),
        |row| {
            let position = value(row)?;
            identity &= position == Some(row);
            Ok(position)
        },
    )?;
    TakeIndices::bind(&indices, source_len, rows, identity, context)
}

/// Nested copies use the same coordinate validation under their own allocator.
pub(in crate::local_primitives) fn take_indices_in(
    source_len: usize,
    rows: usize,
    nullable: bool,
    cancellation: &shardloom_exec::compute_pool::CancellationToken,
    allocator: &vortex::array::memory::HostAllocatorRef,
    mut value: impl FnMut(usize) -> Result<Option<usize>>,
) -> Result<ArrayRef> {
    index_column(
        index_type(source_len),
        rows,
        nullable,
        cancellation,
        allocator,
        |row| {
            let coordinate = value(row)?;
            if coordinate.is_some_and(|c| c >= source_len) {
                return Err(failed("gather index exceeds native input"));
            }
            Ok(coordinate)
        },
    )
}

/// Ordinal values and list offsets are part of the logical output.
pub(crate) fn index_array(
    rows: usize,
    nullable: bool,
    context: &NativeExecutionContext<'_>,
    value: impl FnMut(usize) -> Result<Option<usize>>,
) -> Result<ArrayRef> {
    index_column(
        PType::U64,
        rows,
        nullable,
        context.cancellation(),
        &context.native_session().host_allocator(),
        value,
    )
}

fn index_column(
    ptype: PType,
    rows: usize,
    nullable: bool,
    cancellation: &shardloom_exec::compute_pool::CancellationToken,
    allocator: &vortex::array::memory::HostAllocatorRef,
    mut value: impl FnMut(usize) -> Result<Option<usize>>,
) -> Result<ArrayRef> {
    #[cfg(all(test, debug_assertions))]
    super::super::native_relational_observation::record(|counts| {
        counts.take_index_bytes = counts
            .take_index_bytes
            .saturating_add((rows as u64).saturating_mul(ptype.byte_width() as u64));
    });
    let dtype = DType::Primitive(
        ptype,
        if nullable {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        },
    );
    // Choose the physical width once. Write directly into the credited
    // primitive and validity buffers in the original visitation order.
    cancellation.check()?;
    macro_rules! build {
        ($t:ty) => {
            result_batch::build_numeric_column::<$t>(&dtype, rows, allocator, |row| {
                if row.is_multiple_of(1024) {
                    cancellation.check()?;
                }
                value(row)?
                    .map(<$t>::try_from)
                    .transpose()
                    .map_err(vortex_error)
            })
        };
    }
    match ptype {
        PType::U16 => build!(u16),
        PType::U32 => build!(u32),
        PType::U64 => build!(u64),
        _ => Err(failed("native positions require an unsigned index width")),
    }
}

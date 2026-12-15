//! Native positions keep their source extent and validity across every field.
//! Raw provider indices have no such proof and retain ordinary validation.

use super::{
    ArrayRef, DType, NativeExecutionContext, NativeNumericOwner, PType, Result, failed,
    result_batch, vortex_error,
};
use vortex::array::{
    VortexSessionExecute as _, arrays::Primitive, dtype::Nullability,
    memory::HostMemorySessionExt as _,
};

/// Only the checked generator and a prefix of its immutable output can
/// construct this owner. Neither an arbitrary primitive nor the number of
/// selected rows proves the source extent, order or nullability.
pub(crate) struct TakeIndices {
    source_len: usize,
    owner: NativeNumericOwner,
    identity: bool,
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

    pub(in crate::local_primitives) fn prefix(
        &self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        if rows > self.owner.len() {
            return Err(failed("retained positions exceed the checked selection"));
        }
        let indices = self.array().slice(0..rows).map_err(vortex_error)?;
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
        context,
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
    context: &NativeExecutionContext<'_>,
    allocator: &vortex::array::memory::HostAllocatorRef,
    mut value: impl FnMut(usize) -> Result<Option<usize>>,
) -> Result<ArrayRef> {
    index_column(
        index_type(source_len),
        rows,
        nullable,
        context,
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
        context,
        &context.native_session().host_allocator(),
        value,
    )
}

fn index_column(
    ptype: PType,
    rows: usize,
    nullable: bool,
    context: &NativeExecutionContext<'_>,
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
    context.check_cancelled()?;
    macro_rules! build {
        ($t:ty) => {
            result_batch::build_numeric_column::<$t>(&dtype, rows, allocator, |row| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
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

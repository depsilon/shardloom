//! Ordered row coordinates shared by payload, numeric and dictionary gathers.

use super::{
    ArrayRef, DType, HostAllocatorRef, NativeExecutionContext, NativeNumericOwner, PType,
    ReservedVec, Result, check, failed, vortex_error,
};
use crate::local_primitives::native_relational_batch::{IndexInput, TakeIndices};
use std::ops::Range;
use vortex::array::{
    IntoArray as _, VortexSessionExecute as _,
    arrays::{
        Bool, Chunked, Primitive, Slice, chunked::ChunkedArrayExt, slice::SliceArraySlotsExt as _,
    },
    validity::Validity,
};

/// Both narrow and wide dictionaries may borrow only complete, resident
/// integer codes. Validity and value-domain checks stay with the owner.
pub(in crate::local_primitives) fn resident_codes(
    codes: &ArrayRef,
    rows: usize,
) -> Option<vortex::array::ArrayView<'_, Primitive>> {
    let plain = codes.as_opt::<Primitive>()?;
    if codes.len() != rows
        || !plain.ptype().is_int()
        || plain.ptype() != codes.dtype().as_ptype()
        || !matches!(
            vortex::array::arrays::primitive::PrimitiveArrayExt::validity(&plain),
            Validity::NonNullable
        )
        || codes.len().checked_mul(plain.ptype().byte_width())?
            != plain.buffer_handle().as_host_opt()?.len()
    {
        return None;
    }
    Some(plain)
}

/// A raw provider coordinate can be signed, null or wider than the host.
/// Reject a malformed or unrepresentable index without truncation. The
/// caller decides how nulls and the particular source extent are handled.
pub(in crate::local_primitives) fn scalar_position(
    value: &vortex::array::scalar::Scalar,
) -> Option<usize> {
    if !value.dtype().is_int() {
        return None;
    }
    value.as_primitive_opt()?.as_opt::<usize>()?
}

/// A mask can be inspected at one checked position without running a provider.
pub(in crate::local_primitives) fn resident_validity(validity: &Validity) -> bool {
    match validity {
        Validity::NonNullable | Validity::AllValid | Validity::AllInvalid => true,
        Validity::Array(array) => array.is_host() && array.is::<Bool>(),
    }
}

/// Match the Vortex slice adaptor before calling a physical reducer directly.
/// Reducers require an in-bounds nonempty range. Keep whole leaves as-is
/// and give empty selections their logical type without pinning a data page.
pub(in crate::local_primitives) fn resident_slice<V: vortex::array::arrays::slice::SliceReduce>(
    leaf: vortex::array::ArrayView<'_, V>,
    range: Range<usize>,
) -> Result<Option<ArrayRef>> {
    let array = leaf.array();
    if range.start > range.end || range.end > array.len() {
        return Err(failed("resident slice exceeds its source extent"));
    }
    if range.is_empty() {
        return vortex::array::Canonical::try_empty(array.dtype())
            .map(|empty| Some(empty.into_array()))
            .map_err(vortex_error);
    }
    if range.start == 0 && range.end == array.len() {
        return Ok(Some(array.clone()));
    }
    V::slice(leaf, range).map_err(vortex_error)
}

/// Resolve one checked interval within one physical child of a sliced or
/// chunked input. This only reads layout metadata and never runs a provider.
pub(in crate::local_primitives) fn resident_leaf(
    array: &ArrayRef,
) -> Option<(ArrayRef, Range<usize>)> {
    let mut leaf = array.clone();
    let mut range = 0..array.len();
    for _ in 0..16 {
        if range.end > leaf.len() {
            return None;
        }
        if let Some(slice) = leaf.as_opt::<Slice>() {
            range = range.start.checked_add(slice.slice_range().start)?
                ..range.end.checked_add(slice.slice_range().start)?;
            leaf = slice.child().clone();
        } else if let Some(chunks) = leaf.as_opt::<Chunked>() {
            if chunks.nchunks() == 0 || chunks.nchunks() > 4096 {
                return None;
            }
            if range.is_empty() {
                leaf = chunks.chunk(0).clone();
                range = 0..0;
            } else {
                let mut offset = 0usize;
                let mut target = None;
                for idx in 0..chunks.nchunks() {
                    let c = chunks.chunk(idx);
                    let next = offset.checked_add(c.len())?;
                    if range.start < next {
                        if range.end <= next {
                            target =
                                Some((c.clone(), (range.start - offset)..(range.end - offset)));
                        }
                        break;
                    }
                    offset = next;
                }
                let (child, sub) = target?;
                leaf = child;
                range = sub;
            }
        } else {
            return Some((leaf, range));
        }
    }
    None
}

// Inspect only physical storage whose value and validity access cannot execute
// another provider. Encoded leaves retain selected-input provider evaluation.
pub(in crate::local_primitives) fn primitive_leaf(mut array: &ArrayRef) -> Option<&ArrayRef> {
    for _ in 0..8 {
        let Some(chunked) = array.as_opt::<Chunked>() else {
            break;
        };
        if chunked.nchunks() != 1 {
            return None;
        }
        array = array
            .slots()
            .get(vortex::array::arrays::chunked::ChunkedSlots::CHUNKS_OFFSET)?
            .as_ref()?;
    }
    let primitive = array.as_opt::<Primitive>()?;
    if !array.is_host() {
        return None;
    }
    resident_validity(&vortex::array::arrays::primitive::PrimitiveArrayExt::validity(&primitive))
        .then_some(array)
}

/// Only a directly readable unsigned coordinate leaf can be dispatched to
/// the typed gather. Keep deferred, encoded and signed inputs on their
/// original evaluation boundary.
fn index_leaf(array: &ArrayRef) -> Option<&ArrayRef> {
    if matches!(
        array.dtype(),
        DType::Primitive(PType::U16 | PType::U32 | PType::U64, _)
    ) {
        primitive_leaf(array)
    } else {
        None
    }
}

impl IndexInput<'_> {
    /// A raw gather must have readable host storage before typed dispatch.
    /// The checked generator has already bound its host primitive and mask.
    pub(in crate::local_primitives) fn host_leaf(self) -> Option<Self> {
        match self {
            Self::Raw(Some(array)) => index_leaf(array).map(|leaf| Self::Raw(Some(leaf))),
            _ => Some(self),
        }
    }
}

fn position(owner: &NativeNumericOwner, row: usize) -> u64 {
    match owner.ptype() {
        PType::U16 => u64::from(owner.primitive().as_slice::<u16>()[row]),
        PType::U32 => u64::from(owner.primitive().as_slice::<u32>()[row]),
        PType::U64 => owner.primitive().as_slice::<u64>()[row],
        _ => unreachable!("admitted unsigned coordinate leaf"),
    }
}

/// Own any selection scratch for the duration of the visit. Check every
/// coordinate before the first source value can be observed.
pub(in crate::local_primitives) enum Positions<'a> {
    All(usize),
    Native(NativeNumericOwner),
    Borrowed(&'a NativeNumericOwner),
    Expanded(ReservedVec<Option<usize>>),
}

impl<'a> Positions<'a> {
    pub(in crate::local_primitives) fn gather(
        indices: IndexInput<'a>,
        source_len: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        match indices {
            IndexInput::Checked(indices) => Self::checked(indices, source_len, true, context),
            IndexInput::Raw(None) => Ok(Self::All(source_len)),
            IndexInput::Raw(Some(array)) => Self::host(
                array,
                source_len,
                true,
                "gather index exceeds native input",
                context,
            ),
        }
    }

    pub(super) fn payload(
        indices: impl Into<IndexInput<'a>>,
        source_len: usize,
        nullable: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        const BOUNDS: &str = "payload index exceeds native input";
        let indices = match indices.into() {
            IndexInput::Checked(indices) => {
                return Self::checked(indices, source_len, nullable, context);
            }
            IndexInput::Raw(None) => return Ok(Self::All(source_len)),
            IndexInput::Raw(Some(indices)) => indices,
        };
        if let Some(array) = index_leaf(indices) {
            return Self::host(array, source_len, nullable, BOUNDS, context);
        }
        // Preserve evaluation order for deferred indices and other widths.
        let mut execution = context.native_session().create_execution_ctx();
        let mut rows = ReservedVec::new(context.memory())?;
        rows.reserve(indices.len())?;
        for row in 0..indices.len() {
            check(row, context)?;
            let scalar = indices
                .execute_scalar(row, &mut execution)
                .map_err(vortex_error)?;
            rows.values.push(if scalar.is_null() {
                check_null(nullable)?;
                None
            } else {
                Some(
                    scalar_position(&scalar)
                        .filter(|index| *index < source_len)
                        .ok_or_else(|| failed(BOUNDS))?,
                )
            });
        }
        Ok(Self::Expanded(rows))
    }

    fn checked(
        indices: &'a TakeIndices,
        source_len: usize,
        nullable: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        let (owner, identity) = indices.checked(source_len)?;
        if !owner.all_valid() {
            check_null(nullable)?;
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.bound_index_rows_reused += owner.len() as u64;
        });
        Ok(if identity {
            Self::All(source_len)
        } else {
            Self::Borrowed(owner)
        })
    }

    fn host(
        array: &ArrayRef,
        source_len: usize,
        nullable: bool,
        bounds: &str,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let owner = NativeNumericOwner::new(
            array
                .as_opt::<Primitive>()
                .expect("admitted host indices")
                .into_owned(),
            &mut context.native_session().create_execution_ctx(),
        )?;
        let mut identity = owner.len() == source_len;
        for row in 0..owner.len() {
            check(row, context)?;
            if owner.validity().value(row) {
                let position = position(&owner, row);
                if usize::try_from(position).map_or(true, |position| position >= source_len) {
                    return Err(failed(bounds));
                }
                identity &= position == row as u64;
            } else {
                check_null(nullable)?;
                identity = false;
            }
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.raw_index_rows_validated += owner.len() as u64;
        });
        Ok(if identity {
            Self::All(source_len)
        } else {
            Self::Native(owner)
        })
    }

    pub(in crate::local_primitives) fn rows(&self) -> Rows<'_> {
        match self {
            Self::All(n) => Rows::All(*n),
            Self::Native(owner) => Rows::Native(owner),
            Self::Borrowed(owner) => Rows::Native(owner),
            Self::Expanded(rows) => Rows::Indexed(&rows.values),
        }
    }
}

fn check_null(nullable: bool) -> Result<()> {
    if !nullable {
        return Err(failed(
            "null gather index requires a nullable output payload",
        ));
    }
    Ok(())
}

/// All rows of a known source, or checked gather coordinates. Missing
/// coordinates include masked parents and do not authorize reading a child.
#[derive(Clone, Copy)]
pub(in crate::local_primitives) enum Rows<'a> {
    All(usize),
    Missing(usize),
    Native(&'a NativeNumericOwner),
    Indexed(&'a [Option<usize>]),
}

impl Rows<'_> {
    pub(in crate::local_primitives) fn len(self) -> usize {
        match self {
            Self::All(n) | Self::Missing(n) => n,
            Self::Native(owner) => owner.len(),
            Self::Indexed(rows) => rows.len(),
        }
    }

    pub(in crate::local_primitives) fn at(self, row: usize) -> Option<usize> {
        match self {
            Self::All(_) => Some(row),
            Self::Missing(_) => None,
            Self::Native(owner) => owner
                .validity()
                .value(row)
                .then(|| usize::try_from(position(owner, row)).expect("checked coordinate")),
            Self::Indexed(rows) => rows[row],
        }
    }

    pub(super) fn iter(self) -> impl ExactSizeIterator<Item = Option<usize>> {
        (0..self.len()).map(move |row| self.at(row))
    }

    pub(in crate::local_primitives) fn any_present(self) -> bool {
        match self {
            Self::All(n) => n != 0,
            Self::Missing(_) => false,
            Self::Native(owner) => owner.validity().true_count() != 0,
            Self::Indexed(rows) => rows.iter().any(Option::is_some),
        }
    }

    pub(in crate::local_primitives) fn all_present(self) -> bool {
        match self {
            Self::All(_) => true,
            Self::Missing(n) => n == 0,
            Self::Native(owner) => owner.all_valid(),
            Self::Indexed(rows) => rows.iter().all(Option::is_some),
        }
    }

    pub(super) fn indexed_identity(self, source_len: usize) -> bool {
        matches!(self, Self::Indexed(rows) if rows.len() == source_len
            && rows.iter().enumerate().all(|(row, index)| *index == Some(row)))
    }

    pub(in crate::local_primitives) fn select(
        self,
        source: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        allocator: &HostAllocatorRef,
    ) -> Result<ArrayRef> {
        context.check_cancelled()?;
        if let Self::All(n) = self {
            if n != source.len() {
                return Err(failed("payload source extent changed during selection"));
            }
            return Ok(source.clone());
        }
        if let Self::Native(owner) = self {
            return source
                .take(owner.primitive().clone().into_array())
                .map_err(vortex_error);
        }
        let indices = crate::local_primitives::native_relational_batch::take_indices_in(
            source.len(),
            self.len(),
            !self.all_present(),
            context.cancellation(),
            allocator,
            |row| Ok(self.at(row)),
        )?;
        source.take(indices).map_err(vortex_error)
    }
}

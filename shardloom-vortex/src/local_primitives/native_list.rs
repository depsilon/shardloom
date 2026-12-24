//! Shared native list coordinates for expansion, compact gathering and delivery.

use super::{NativeNumericOwner, native_payload, native_relational_batch::failed, vortex_error};
use shardloom_core::Result;
use vortex::array::{
    ArrayRef, ExecutionCtx,
    arrays::bool::BoolArrayExt as _,
    arrays::fixed_size_list::{FixedSizeListArrayExt as _, FixedSizeListArraySlotsExt as _},
    arrays::list::{ListArrayExt as _, ListArraySlotsExt as _},
    arrays::listview::{ListViewArrayExt as _, ListViewArraySlotsExt as _},
    arrays::primitive::{PrimitiveArrayExt, PrimitiveArraySlotsExt as _, PrimitiveData},
    arrays::{Bool, FixedSizeListArray, List, ListView, ListViewArray, Primitive, PrimitiveArray},
    dtype::DType,
    match_each_integer_ptype,
    validity::Validity,
};
use vortex::mask::Mask;

#[cfg(test)]
#[path = "native_list_tests.rs"]
mod tests;

const INVALID: &str = "list coordinate is not a nonnegative platform index";

/// A physical list can use a width, adjacent boundaries or explicit sizes.
/// Indexed and streaming visits use exactly the same checked extent.
enum Layout<T> {
    Fixed(usize),
    Offsets(T),
    View { offsets: T, sizes: T },
}

impl<T> Layout<T> {
    fn extent(
        &self,
        row: usize,
        elements: usize,
        mut read: impl FnMut(&T, usize) -> Result<usize>,
    ) -> Result<(usize, usize)> {
        let (start, count) = match self {
            Self::Fixed(size) => (
                row.checked_mul(*size)
                    .ok_or_else(|| failed("list offset overflow"))?,
                *size,
            ),
            Self::Offsets(offsets) => {
                let start = read(offsets, row)?;
                let next = row
                    .checked_add(1)
                    .ok_or_else(|| failed("list offset overflow"))?;
                let end = read(offsets, next)?;
                (
                    start,
                    end.checked_sub(start)
                        .ok_or_else(|| failed("list offsets decrease"))?,
                )
            }
            Self::View { offsets, sizes } => (read(offsets, row)?, read(sizes, row)?),
        };
        if start.checked_add(count).is_none_or(|end| end > elements) {
            return Err(failed("list coordinates exceed native elements"));
        }
        Ok((start, count))
    }
}

/// Native list positions have an integer dtype and no nulls. Only inspect
/// a host buffer after the parent mask has admitted this particular row.
fn integer(values: &PrimitiveData, row: usize) -> Result<usize> {
    fn checked<T: TryInto<usize>>(value: T) -> Option<usize> {
        value.try_into().ok()
    }
    if !values.ptype().is_int() || !values.buffer_handle().is_on_host() {
        return Err(failed(INVALID));
    }
    match_each_integer_ptype!(values.ptype(), |T| {
        values.as_slice::<T>().get(row).copied().and_then(checked)
    })
    .ok_or_else(|| failed(INVALID))
}

fn resident_index(array: &ArrayRef) -> Option<&PrimitiveData> {
    let values = array.as_opt::<Primitive>()?;
    (array.dtype().is_int()
        && !array.dtype().is_nullable()
        && values.validity_child().is_none()
        && PrimitiveArrayExt::buffer_handle(&values).is_on_host())
    .then(|| values.data())
}

fn coordinate(array: &ArrayRef, row: usize, context: &mut ExecutionCtx) -> Result<usize> {
    if let Some(values) = resident_index(array) {
        return integer(values, row);
    }
    // Keep encoded/deferred evaluation in parent order. Reading an entire
    // child here could observe errors from an unselected or null list.
    #[cfg(all(test, debug_assertions))]
    super::native_relational_observation::record(|counts| {
        counts.list_coordinate_scalar_calls += 1;
    });
    let value = array.execute_scalar(row, context).map_err(vortex_error)?;
    native_payload::scalar_position(&value).ok_or_else(|| failed(INVALID))
}

pub(super) struct Column {
    pub(super) elements: ArrayRef,
    validity: Validity,
    resident_mask: bool,
    layout: Layout<ArrayRef>,
    rows: usize,
}

impl Column {
    // A native List already owns both ends of every interval. A deferred
    // coordinate or mask must stay with the original provider.
    fn offsets(array: &ArrayRef) -> Option<Self> {
        let list = array.as_opt::<List>()?;
        let validity = list.list_validity();
        let offsets = list.offsets();
        if array.len().checked_add(1) != Some(offsets.len())
            || resident_index(offsets).is_none()
            || !native_payload::resident_validity(&validity)
        {
            return None;
        }
        Some(Self::from_parts(
            list.elements().clone(),
            validity,
            Layout::Offsets(offsets.clone()),
            array.len(),
        ))
    }

    pub(super) fn new(array: ArrayRef, context: &mut ExecutionCtx) -> Result<Self> {
        if let Some(column) = Self::resident(&array) {
            return Ok(column);
        }
        let rows = array.len();
        let dtype = array.dtype().clone();
        let (elements, validity, layout) = match array.dtype() {
            DType::List(_, _) => {
                let list = array
                    .execute::<ListViewArray>(context)
                    .map_err(vortex_error)?;
                if list.len() != rows || list.dtype() != &dtype {
                    return Err(failed("list execution changed dtype or row count"));
                }
                (
                    list.elements().clone(),
                    list.listview_validity(),
                    Layout::View {
                        offsets: list.offsets().clone(),
                        sizes: list.sizes().clone(),
                    },
                )
            }
            DType::FixedSizeList(_, _, _) => {
                let list = array
                    .execute::<FixedSizeListArray>(context)
                    .map_err(vortex_error)?;
                if list.len() != rows || list.dtype() != &dtype {
                    return Err(failed(
                        "fixed-size list execution changed dtype or row count",
                    ));
                }
                (
                    list.elements().clone(),
                    list.fixed_size_list_validity(),
                    Layout::Fixed(list.list_size() as usize),
                )
            }
            _ => return Err(failed("list source changed its declared dtype")),
        };
        Ok(Self::from_parts(elements, validity, layout, rows))
    }

    fn from_parts(
        elements: ArrayRef,
        validity: Validity,
        layout: Layout<ArrayRef>,
        rows: usize,
    ) -> Self {
        let resident_mask = matches!(&validity, Validity::Array(mask)
            if mask.len() == rows && !mask.dtype().is_nullable() && native_payload::resident_validity(&validity));
        Self {
            elements,
            validity,
            resident_mask,
            layout,
            rows,
        }
    }

    /// Proof-only access must never canonicalize a deferred coordinate.
    pub(super) fn resident(array: &ArrayRef) -> Option<Self> {
        let Some(list) = array.as_opt::<ListView>() else {
            return Self::offsets(array);
        };
        let validity = list.listview_validity();
        let offsets = list.offsets();
        let sizes = list.sizes();
        if offsets.len() != list.len()
            || sizes.len() != list.len()
            || resident_index(offsets).is_none()
            || resident_index(sizes).is_none()
            || !native_payload::resident_validity(&validity)
        {
            return None;
        }
        Some(Self::from_parts(
            list.elements().clone(),
            validity,
            Layout::View {
                offsets: offsets.clone(),
                sizes: sizes.clone(),
            },
            array.len(),
        ))
    }

    pub(super) fn validity(&self) -> &Validity {
        &self.validity
    }

    pub(super) fn coordinates(
        &self,
        row: usize,
        context: &mut ExecutionCtx,
    ) -> Result<Option<(usize, usize)>> {
        if row >= self.rows {
            return Err(failed("list row index exceeds native input"));
        }
        let present = match &self.validity {
            Validity::Array(mask) if self.resident_mask => {
                mask.as_::<Bool>().bit_buffer_view().value(row)
            }
            valid => valid.execute_is_valid(row, context).map_err(vortex_error)?,
        };
        if !present {
            return Ok(None);
        }
        self.layout
            .extent(row, self.elements.len(), |array, at| {
                coordinate(array, at, context)
            })
            .map(Some)
    }

    /// Prepare coordinate access once for repeated arbitrary-row key lookups.
    /// The children remain native. No list scalar or decoded child tree is made.
    pub(super) fn into_indexed(
        self,
        context: &mut ExecutionCtx,
    ) -> Result<(ArrayRef, Coordinates)> {
        let valid = self
            .validity
            .execute_mask(self.rows, context)
            .map_err(vortex_error)?;
        if valid.len() != self.rows {
            return Err(failed("list execution changed dtype or row count"));
        }
        let mut execute = |array: ArrayRef| {
            let array = array
                .execute::<PrimitiveArray>(context)
                .map_err(vortex_error)?;
            NativeNumericOwner::new(array, context)
        };
        let layout = match self.layout {
            Layout::Fixed(size) => Layout::Fixed(size),
            Layout::Offsets(offsets) => Layout::Offsets(execute(offsets)?),
            Layout::View { offsets, sizes } => Layout::View {
                offsets: execute(offsets)?,
                sizes: execute(sizes)?,
            },
        };
        let coordinates = Coordinates {
            valid,
            layout,
            elements: self.elements.len(),
        };
        Ok((self.elements, coordinates))
    }
}

pub(super) struct Coordinates {
    valid: Mask,
    layout: Layout<NativeNumericOwner>,
    elements: usize,
}

impl Coordinates {
    pub(super) fn at(&self, row: usize) -> Result<Option<(usize, usize)>> {
        if row >= self.valid.len() {
            return Err(failed("list row index exceeds native input"));
        }
        if !self.valid.value(row) {
            return Ok(None);
        }
        self.layout
            .extent(row, self.elements, |owner, at| {
                if owner.is_null(at)? {
                    return Err(failed(INVALID));
                }
                integer(owner.primitive().data(), at)
            })
            .map(Some)
    }
}

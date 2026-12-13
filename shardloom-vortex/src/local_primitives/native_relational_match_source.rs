//! Bind join sources without executing a deferred value domain. For already
//! resident keys keep a direct view. Otherwise retain only the native array
//! and let the match frame supply the coordinates at the validation barrier.

use super::{
    KeyColumn, NativeExecutionContext, ReservedVec, Result, failed,
    logical_field_from_native_array, vortex_error,
};
use crate::native_array_storage::VortexEncodedChunkDescriptor;
use shardloom_exec::live_memory::MemoryLease;
use vortex::array::{
    ArrayRef, IntoArray as _,
    arrays::{ChunkedArray, Filter, Patched},
    dtype::DType,
};
use vortex::encodings::decimal_byte_parts::DecimalByteParts;

struct Segment {
    start: usize,
    values: KeyColumn,
}

enum Access {
    Borrowed(ReservedVec<Segment>),
    Selected {
        array: ArrayRef,
        _metadata: Option<MemoryLease>,
    },
}

pub(in crate::local_primitives) struct Column {
    access: Access,
    rows: usize,
}

impl Column {
    pub(super) fn key(&self, row: usize) -> Result<(&KeyColumn, usize)> {
        if row >= self.rows {
            return Err(failed("match source ordinal exceeds its native column"));
        }
        let Access::Borrowed(segments) = &self.access else {
            return Err(failed("match source requires a selected value owner"));
        };
        let segment = segments
            .values
            .partition_point(|segment| segment.start <= row)
            - 1;
        let segment = &segments.values[segment];
        Ok((&segment.values, row - segment.start))
    }

    pub(super) fn selected(&self) -> Option<&ArrayRef> {
        match &self.access {
            Access::Borrowed(_) => None,
            Access::Selected { array, .. } => Some(array),
        }
    }

    pub(super) fn single(&self) -> Option<&KeyColumn> {
        match &self.access {
            Access::Borrowed(segments) if segments.values.len() == 1 => {
                Some(&segments.values[0].values)
            }
            _ => None,
        }
    }
}

pub(in crate::local_primitives) struct Source {
    columns: ReservedVec<Column>,
}

impl Source {
    pub(in crate::local_primitives) fn try_new<'a>(
        fields: &[(String, DType)],
        batches: &(impl ExactSizeIterator<Item = &'a ArrayRef> + Clone),
        context: &NativeExecutionContext<'_>,
        measure: impl Fn(usize) -> bool,
    ) -> Result<Option<Self>> {
        let Some(mut columns) = ReservedVec::try_with_capacity(context.memory(), fields.len())?
        else {
            return Ok(None);
        };
        for (index, (name, dtype)) in fields.iter().enumerate() {
            context.check_cancelled()?;
            // A measure consumes a single numeric owner. For segmented
            // dimensions use the same selected provider as for encoded data.
            let single = batches.len() == 1;
            let mut segments = if batches.len() > 1 && measure(index) {
                None
            } else {
                let Some(segments) =
                    ReservedVec::try_with_capacity(context.memory(), batches.len())?
                else {
                    return Ok(None);
                };
                Some(segments)
            };
            let mut rows = 0usize;
            let mut selected = None;
            for array in (*batches).clone() {
                context.check_cancelled()?;
                let column = logical_field_from_native_array(array, name)?;
                if column.dtype() != dtype || column.len() != array.len() {
                    return Ok(None);
                }
                if let Some(borrowed) = &mut segments {
                    if let Some(values) = KeyColumn::try_borrow(&column, context)? {
                        borrowed.values.push(Segment {
                            start: rows,
                            values,
                        });
                    } else {
                        segments = None;
                    }
                }
                rows = rows
                    .checked_add(array.len())
                    .ok_or_else(|| failed("match source cardinality overflow"))?;
                if single && segments.is_none() {
                    selected = Some(column);
                }
            }
            let access = if let Some(segments) = segments {
                Access::Borrowed(segments)
            } else {
                if !crate::native_payload_schema::supported(dtype, context)? {
                    return Ok(None);
                }
                let (array, lease) = if let Some(column) = selected {
                    (column, None)
                } else {
                    let Some((parts, lease)) = chunks(name, dtype, batches, context)? else {
                        return Ok(None);
                    };
                    (parts, Some(lease))
                };
                if !known_storage(&array, context)? {
                    return Ok(None);
                }
                Access::Selected {
                    array,
                    _metadata: lease,
                }
            };
            columns.values.push(Column { access, rows });
        }
        Ok(Some(Self { columns }))
    }

    pub(in crate::local_primitives) fn column(&self, column: usize) -> Result<&Column> {
        self.columns
            .values
            .get(column)
            .ok_or_else(|| failed("bound match source column is absent"))
    }
}

fn known_storage(array: &ArrayRef, context: &NativeExecutionContext<'_>) -> Result<bool> {
    // A scan can yield transient wrappers and compressed leaves that a
    // resident transfer cannot persist. Admission here permits only selected
    // access. Every child and buffer must still pass the same inspection.
    for (index, node) in array.depth_first_traversal().enumerate() {
        if index.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        // Vortex 0.93 registers OnPair but does not re-export its vtable.
        let supported = VortexEncodedChunkDescriptor::inspect(&node).is_some()
            || node.is::<Filter>()
            || node.is::<Patched>()
            || node.is::<DecimalByteParts>()
            || (node.encoding_id().as_ref() == "vortex.onpair"
                && matches!(node.dtype(), DType::Utf8(_) | DType::Binary(_)));
        if !supported
            || node
                .buffer_handles()
                .iter()
                .any(|handle| !handle.is_on_host())
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn chunks<'a>(
    name: &str,
    dtype: &DType,
    batches: &(impl ExactSizeIterator<Item = &'a ArrayRef> + Clone),
    context: &NativeExecutionContext<'_>,
) -> Result<Option<(ArrayRef, MemoryLease)>> {
    let batches = (*batches).clone();
    let Some(mut parts) = ReservedVec::try_with_capacity(context.memory(), batches.len())? else {
        return Ok(None);
    };
    for array in batches {
        context.check_cancelled()?;
        parts
            .values
            .push(logical_field_from_native_array(array, name)?);
    }
    let (parts, lease) = parts.into_parts();
    let array = ChunkedArray::try_new(parts, dtype.clone())
        .map_err(vortex_error)?
        .into_array();
    Ok(Some((array, lease)))
}

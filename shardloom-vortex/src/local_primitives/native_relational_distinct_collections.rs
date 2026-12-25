// SPDX-License-Identifier: Apache-2.0
//! A set result borrows the exact DISTINCT directory or the ordered run's
//! new-value selection. It never materializes a second membership table.

use super::{NativeExecutionContext, Result, Table, failed};
use crate::local_primitives::{
    native_relational_keys::Cell, native_relational_rows, native_relational_set::RowSet,
    vortex_error,
};

impl Table {
    /// The directory emits only newly admitted non-null (group, value)
    /// pairs. Positions refer to this directory throughout finalization.
    pub(in super::super) fn insert_distinct(
        &mut self,
        index: usize,
        set: &mut RowSet<'_>,
        rows: &impl native_relational_rows::Rows,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        let groups = &mut self.states.values[index]
            .as_mut()
            .ok_or_else(|| failed("distinct collection state is absent"))?
            .groups;
        let mut next = set.rows();
        set.insert_rows(rows, context, batch_rows, &mut |batch| {
            let ordinals = batch.key(0)?;
            for row in 0..batch.array.len() {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let Cell::NonnegativeInteger(group) = ordinals.cell(row)? else {
                    return Err(failed("distinct collection group is invalid"));
                };
                groups
                    .values
                    .get_mut(usize::try_from(group).map_err(vortex_error)?)
                    .ok_or_else(|| failed("distinct collection group is absent"))?
                    .push(next)?;
                next += 1;
            }
            Ok(())
        })?;
        if next != set.rows() {
            return Err(failed(
                "set publication disagrees with the retained directory",
            ));
        }
        Ok(())
    }

    /// The external sorter has already made values unique and ascending,
    /// including across run boundaries. Own only those values until delivery.
    #[cfg(feature = "vortex-write")]
    pub(in super::super) fn append_set(
        &mut self,
        index: usize,
        measure: &super::Measure,
        column: &vortex::array::ArrayRef,
        selected: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        use super::{Batch, Rows, native_payload};
        use crate::local_primitives::native_local_selection::view_rows;
        use vortex::array::{IntoArray as _, arrays::StructArray, dtype::DType};

        let name = measure
            .column
            .as_deref()
            .ok_or_else(|| failed("set value is absent"))?;
        let DType::List(child, _) = &measure.dtype else {
            return Err(failed("collect_set needs a native list result"));
        };
        let state = self.states.values[index]
            .as_mut()
            .ok_or_else(|| failed("ordered set state is absent"))?;
        let view = view_rows(column, Rows::Positions(selected), context)?;
        let values = native_payload::take(&view, None, child.as_ref(), context)?;
        let array = StructArray::from_fields(&[(name, values)])
            .map_err(vortex_error)?
            .into_array();
        let batch = Batch::for_ordering(array, &[], context)?;
        let range = state.batches.push(batch)?;
        let group = state
            .groups
            .values
            .first_mut()
            .ok_or_else(|| failed("ordered set group is absent"))?;
        group.reserve(range.len())?;
        group.values.extend(range);
        Ok(())
    }
}

//! Bind join sources without executing a deferred value domain. For already
//! resident keys keep a direct view. Otherwise retain only the native array
//! and let the match frame supply the coordinates at the validation barrier.

use super::{KeyColumn, NativeExecutionContext, ReservedVec, Result, failed, vortex_error};
use crate::local_primitives::{
    native_local_selection::{FieldProjection, LocalSelection, Take},
    native_payload,
    native_relational_batch::{Batch, IndexInput, SourceRow},
    native_relational_join::Join,
    native_relational_keys::{KeyView, SegmentedKeys},
    native_row_coverage::RowCoverage,
};
use crate::native_array_storage::VortexEncodedChunkDescriptor;
use shardloom_exec::live_memory::MemoryLease;
use std::sync::OnceLock;
use vortex::array::{
    ArrayRef, IntoArray as _,
    arrays::{ChunkedArray, Filter, Patched, decimal::StoredDecimal},
    dtype::DType,
};
use vortex::encodings::decimal_byte_parts::DecimalByteParts;

#[path = "native_relational_match_carry.rs"]
mod carry;
#[path = "native_relational_match_dictionary.rs"]
mod dictionary;
#[path = "native_relational_match_onpair.rs"]
pub(super) mod onpair;

enum Access {
    Borrowed(SegmentedKeys),
    Selected {
        array: ArrayRef,
        _metadata: Option<MemoryLease>,
        packed: bool,
        dictionary: dictionary::Repeated,
    },
}

pub(in crate::local_primitives) struct Column {
    access: Access,
    pub(super) validated_rows: Option<usize>,
    // Tied to this immutable column, in the original source row space.
    text_rows: usize,
    coverage: OnceLock<Option<RowCoverage>>,
    tokens: onpair::Repeated,
}

impl Column {
    fn new(access: Access, dtype: &DType, rows: usize) -> Self {
        // This source and its segment boundaries stay immutable through
        // every flush. Bind the extent proof once, including empty segments.
        let validated_rows = match &access {
            Access::Borrowed(parts) if parts.columns().all(KeyColumn::validated_storage) => {
                Some(rows)
            }
            _ => None,
        };
        Self {
            access,
            validated_rows,
            text_rows: if matches!(dtype, DType::Utf8(_)) {
                rows
            } else {
                0
            },
            coverage: OnceLock::new(),
            tokens: onpair::Repeated::default(),
        }
    }

    fn borrowed(&self) -> Result<&SegmentedKeys> {
        match &self.access {
            Access::Borrowed(segments) => Ok(segments),
            Access::Selected { dictionary, .. } => dictionary
                .bound()
                .ok_or_else(|| failed("matched value did not cross its validation barrier")),
        }
    }

    // An encoded domain can prove hidden values without being a borrowed
    // key. A visible operand must still cross the selection barrier.
    pub(super) fn hidden_integer_rows(&self) -> Option<usize> {
        match &self.access {
            Access::Selected {
                array,
                packed: true,
                ..
            } => Some(array.len()),
            _ => None,
        }
    }

    pub(super) fn reusable_key(
        &self,
        matches: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        match &self.access {
            Access::Selected {
                array,
                dictionary,
                packed,
                ..
            } if !array.dtype().is_int()
                || *packed
                || array.is::<vortex::array::arrays::Dict>() =>
            {
                dictionary.admit(array, matches, context)
            }
            Access::Selected { .. } | Access::Borrowed(_) => Ok(false),
        }
    }

    pub(super) fn packed_integers(&self) -> Result<&ArrayRef> {
        let Some(KeyColumn::Numeric(values)) = self.borrowed()?.single() else {
            return Err(failed("shared integer build must be one numeric domain"));
        };
        Ok(values.primitive().as_array())
    }

    pub(super) fn matched<'a>(&'a self, positions: &'a [usize]) -> Result<KeyView<'a>> {
        Ok(KeyView::Matched {
            segments: self.borrowed()?,
            positions,
        })
    }

    pub(super) fn nullable<'a>(&'a self, positions: &'a [SourceRow]) -> Result<KeyView<'a>> {
        Ok(KeyView::Nullable {
            segments: self.borrowed()?,
            positions,
        })
    }

    /// Only a hidden build field can outlive many frames without being
    /// needed by a key or measure. Coverage belongs to this exact immutable
    /// source. Even a hit must bind and check the complete frame first.
    pub(super) fn validate_hidden(
        &self,
        selection: &Take,
        build: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let Access::Selected { array, .. } = &self.access else {
            return Err(failed("hidden match requires a selected value owner"));
        };
        let (source, input) = selection.parts(array, context)?;
        let dtype = if input
            .array(source.len())?
            .is_some_and(|array| array.dtype().is_nullable())
        {
            source.dtype().as_nullable()
        } else {
            source.dtype().clone()
        };
        let ordinary = || native_payload::validate_selection(&source, input, &dtype, context);
        let IndexInput::Checked(indices) = input else {
            return ordinary();
        };
        if !build
            || !self.can_remember_text()
            || !native_payload::bounded_view_bytes(selection.len())
        {
            return ordinary();
        }
        let (owner, _) = indices.checked(source.len())?;
        let rows = native_payload::Rows::Native(owner);
        if !rows.any_present() {
            return ordinary();
        }
        #[cfg(all(test, debug_assertions))]
        let mut reused = 0;
        let mut pending = rows.len();
        if let Some(known) = self.known_text() {
            // Removing arbitrary hits could renumber a later UTF-8 error.
            // Keep the original order through the final unproved ordinal.
            while pending > 0 {
                // An unmatched outer row has no source coordinate. Its
                // placeholder bits can neither supply nor receive proof.
                if let Some(row) = rows.at(pending - 1) {
                    if !known(row) {
                        break;
                    }
                    #[cfg(all(test, debug_assertions))]
                    {
                        reused += 1;
                    }
                }
                pending -= 1;
                if pending.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
            }
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.join_reused_text_rows += reused;
        });
        if pending == 0 {
            return context.check_cancelled();
        }
        // The Vortex chunked take excludes invalid positions when grouping
        // work by chunk. Leave the logical positions in place so a new error
        // still belongs to its original row. Never substitute masked indices
        // in a key, a result or another field sharing the same selection.
        if pending >= u64::BITS as usize
            && source.is::<vortex::array::arrays::Chunked>()
            && let Some(known) = self.known_text()
            && let Some(masked) = {
                let tokens = self.tokens.directory(&source, context)?;
                indices.try_masked_prefix(pending, context, |row| {
                    known(row) || tokens.is_some_and(|directory| directory.proves(row))
                })?
            }
        {
            // The token directory or a concurrent validation can cover
            // every remaining present row without another Vortex take.
            debug_assert!((1..=pending).contains(&masked.reused));
            if let Some(indices) = &masked.indices {
                native_payload::validate_selection(
                    &source,
                    indices,
                    &dtype.as_nullable(),
                    context,
                )?;
            }
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.join_masked_text_rows += masked.reused as u64;
            });
        } else if pending == rows.len() {
            ordinary()?;
        } else {
            let prefix = indices.prefix(pending, context)?;
            native_payload::validate_selection(&source, &prefix, &dtype, context)?;
        }
        self.remember_text((0..pending).map(|i| rows.at(i)), context)
    }

    pub(super) fn can_remember_text(&self) -> bool {
        self.text_rows != 0 && !matches!(self.coverage.get(), Some(None))
    }

    pub(super) fn known_text(&self) -> Option<impl Fn(usize) -> bool + '_> {
        let marks = self.coverage.get()?.as_ref()?;
        Some(move |row| row < self.text_rows && marks.contains(row))
    }

    // Only publish coordinates after the complete selection has succeeded.
    // A borrowed key locates each ordinal in the same source space as a take.
    pub(super) fn remember_text(
        &self,
        rows: impl Iterator<Item = Option<usize>>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        if self.coverage.get().is_none() {
            let _ = self
                .coverage
                .set(RowCoverage::try_for_domain(self.text_rows, context)?);
        }
        if let Some(Some(receipt)) = self.coverage.get() {
            for (i, row) in rows.enumerate() {
                if i.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if let Some(row) = row {
                    debug_assert!(row < self.text_rows);
                    receipt.mark(row);
                }
            }
        }
        context.check_cancelled()
    }

    pub(super) fn selected(&self) -> Option<&ArrayRef> {
        match &self.access {
            Access::Borrowed(_) => None,
            Access::Selected { array, .. } => Some(array),
        }
    }
}

pub(in crate::local_primitives) struct Source {
    columns: ReservedVec<Column>,
    // A borrowed field can shed a parent lease when Vortex reduces a
    // slice. Share one credited set of records across all such fields.
    _records: Option<ReservedVec<ArrayRef>>,
}

// A speculative proof must leave the original observer in charge of
// errors. An invalid value may never be reached by any match.
fn complete_values(key: &KeyColumn, context: &NativeExecutionContext<'_>) -> Result<bool> {
    for row in 0..key.len() {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        if key.validate_at(row).is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Source {
    pub(in crate::local_primitives) fn try_new<'a>(
        fields: &[(String, DType)],
        batches: &(impl ExactSizeIterator<Item = &'a ArrayRef> + Clone),
        context: &NativeExecutionContext<'_>,
        requires_selection: impl Fn(usize) -> bool,
    ) -> Result<Option<Self>> {
        let records = (*batches).clone().map(|array| (array, None));
        Self::bind(fields, &records, |_| None, context, requires_selection)
    }

    pub(in crate::local_primitives) fn try_build(
        fields: &[(String, DType)],
        join: &Join<'_>,
        context: &NativeExecutionContext<'_>,
        requires_selection: impl Fn(usize) -> bool,
    ) -> Result<Option<Self>> {
        // Get the field and the prepared key from the same retained batch.
        // Equal cardinality or equal output aliases cannot establish identity.
        let batches = join
            .right_table()
            .batches()
            .map(|(_, batch)| (&batch.array, Some(batch)));
        Self::bind(
            fields,
            &batches,
            |name| join.retained_key(name),
            context,
            requires_selection,
        )
    }

    fn bind<'a>(
        fields: &[(String, DType)],
        batches: &(impl ExactSizeIterator<Item = (&'a ArrayRef, Option<&'a Batch>)> + Clone),
        retained_key: impl Fn(&str) -> Option<usize>,
        context: &NativeExecutionContext<'_>,
        requires_selection: impl Fn(usize) -> bool,
    ) -> Result<Option<Self>> {
        let Some(mut columns) = ReservedVec::try_with_capacity(context.memory(), fields.len())?
        else {
            return Ok(None);
        };
        let mut parents = None;
        for (index, (name, dtype)) in fields.iter().enumerate() {
            context.check_cancelled()?;
            // A segmented measure needs a single owner. A missing build
            // position needs a validity bit, even for one resident segment.
            let single = batches.len() == 1;
            let mut segments = if requires_selection(index) {
                None
            } else {
                let Some(segments) =
                    SegmentedKeys::try_with_capacity(context.memory(), batches.len())?
                else {
                    return Ok(None);
                };
                Some(segments)
            };
            let indexed = if segments.is_some() && dtype.is_int() {
                retained_key(name)
            } else {
                None
            };
            let mut rows = 0usize;
            let mut selected = None;
            for (array, batch) in (*batches).clone() {
                context.check_cancelled()?;
                let (column, pin) = project(array, name, context)?;
                if pin && parents.is_none() {
                    let Some(mut roots) =
                        ReservedVec::try_with_capacity(context.memory(), batches.len())?
                    else {
                        return Ok(None);
                    };
                    for (record, _) in (*batches).clone() {
                        context.check_cancelled()?;
                        roots.values.push(record.clone());
                    }
                    parents = Some(roots);
                }
                if column.dtype() != dtype || column.len() != array.len() {
                    return Ok(None);
                }
                if let Some(borrowed) = &mut segments {
                    let key = indexed.and_then(|key| {
                        let KeyColumn::Numeric(owner) = batch?.key_column(key)? else {
                            return None;
                        };
                        (owner.len() == array.len() && owner.primitive().dtype() == dtype)
                            .then_some(owner.primitive().as_array())
                    });
                    if let Some(values) = KeyColumn::try_borrow(key.unwrap_or(&column), context)? {
                        borrowed.push(rows, values)?;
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
                    let records = (*batches).clone().map(|(array, _)| array);
                    let Some((parts, lease)) = chunks(name, dtype, &records, context)? else {
                        return Ok(None);
                    };
                    (parts, Some(lease))
                };
                if !known_storage(&array, context)? {
                    return Ok(None);
                }
                Access::Selected {
                    packed: native_payload::covers_packed_integers(&array, context)?,
                    array,
                    _metadata: lease,
                    dictionary: dictionary::Repeated::default(),
                }
            };
            columns.values.push(Column::new(access, dtype, rows));
        }
        Ok(Some(Self {
            columns,
            _records: parents,
        }))
    }

    /// A later filter can skip the earlier matches that ordinarily validate
    /// this build field. Inspect only resident text, with the same logical
    /// coordinates and null rules as a match. Failed proof leaves the column
    /// untouched, since the bad value might never be selected.
    pub(in crate::local_primitives) fn prove_text(
        &mut self,
        index: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        let Some(column) = self.columns.values.get_mut(index) else {
            return Ok(false);
        };
        if column.validated_rows.is_some() {
            return Ok(true);
        }
        let Access::Borrowed(parts) = &column.access else {
            return Ok(false);
        };
        for values in parts.columns() {
            if !matches!(values, KeyColumn::Variable(values) if values.is_utf8()) {
                return Ok(false);
            }
            if !complete_values(values, context)? {
                return Ok(false);
            }
        }
        // The proof belongs to the logical column. A segment can retain a
        // longer owner or refer to the same source position more than once.
        column.validated_rows = Some(column.text_rows);
        Ok(true)
    }

    /// A filter can leave a native column as several visible runs over
    /// longer children. Bind their local positions once for this consumer.
    /// Do not publish them as a flat owner to another measure.
    pub(in crate::local_primitives) fn selected_integers(
        &self,
        column: usize,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<SegmentedKeys>> {
        use vortex::array::{
            arrays::{Chunked, chunked::ChunkedArrayExt, filter::FilterArraySlotsExt as _},
            dtype::PType,
        };
        let Some(array) = self.column(column)?.selected() else {
            return Ok(None);
        };
        if array.len() != rows || !matches!(array.dtype(), DType::Primitive(PType::I64, _)) {
            return Ok(None);
        }
        let chunks = array.as_opt::<Chunked>();
        let n = chunks.as_ref().map_or(1, ChunkedArrayExt::nchunks);
        if !(1..=4096).contains(&n) {
            return Ok(None);
        }
        let Some(mut segments) = SegmentedKeys::try_with_capacity(context.memory(), n)? else {
            return Ok(None);
        };
        let mut start = 0_usize;
        for i in 0..n {
            context.check_cancelled()?;
            let part = chunks.as_ref().map_or(array, |c| c.chunk(i));
            if part.dtype() != array.dtype() {
                return Ok(None);
            }
            let filter = part.as_opt::<Filter>();
            let child = filter.as_ref().map_or(part, |f| f.child());
            if child.dtype() != part.dtype() {
                return Ok(None);
            }
            let Some(values @ KeyColumn::Numeric(_)) = KeyColumn::try_borrow(child, context)?
            else {
                return Ok(None);
            };
            if values.len() != child.len()
                || !matches!(&values, KeyColumn::Numeric(owner) if owner.i64_values_with_validity().is_some())
            {
                return Ok(None);
            }
            let selection = if let Some(f) = filter {
                if f.filter_mask().len() != child.len()
                    || f.filter_mask().true_count() != part.len()
                {
                    return Ok(None);
                }
                let positions = match LocalSelection::from_mask(f.filter_mask(), context) {
                    Ok(selection) => selection,
                    Err(shardloom_core::ShardLoomError::MemoryReservationDenied(_)) => {
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                };
                if positions.len() != part.len() {
                    return Ok(None);
                }
                Some(positions)
            } else {
                None
            };
            segments.push_selected(start, values, selection)?;
            start = start
                .checked_add(part.len())
                .ok_or_else(|| failed("match source cardinality overflow"))?;
        }
        Ok((start == rows).then_some(segments))
    }

    /// Inspect only the existing, refused owner. Looking up a field again
    /// can build a different physical view and obscure the first refusal.
    #[cfg(feature = "native-plan-observation")]
    pub(in crate::local_primitives) fn observe_group_decline(
        &self,
        index: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let selected = self.columns.values.get(index).and_then(Column::selected);
        let layout = selected
            .map(|array| crate::native_physical_observation::describe(array, context.memory()));
        context.observe_physical(|work| {
            work.counts.fact_group_declined = work.counts.fact_group_declined.saturating_add(1);
            if let Some(layout) = layout {
                work.fact_group.merge(layout);
            }
        })
    }

    /// Return only owners whose entire immutable row domain can be read
    /// without a selected-value check, including discarded join columns.
    pub(in crate::local_primitives) fn validated_domain(
        &self,
        column: usize,
    ) -> Option<(&SegmentedKeys, usize)> {
        let owner = self.columns.values.get(column)?;
        match &owner.access {
            Access::Borrowed(parts) => Some((parts, owner.validated_rows?)),
            // A previously published integer domain can also feed the
            // next match without rebuilding a selected column.
            Access::Selected {
                array, dictionary, ..
            } if array.dtype().is_int() => Some((dictionary.bound()?, array.len())),
            Access::Selected { .. } => None,
        }
    }

    pub(in crate::local_primitives) fn validated(
        &self,
        column: usize,
        rows: usize,
    ) -> Option<&SegmentedKeys> {
        let (parts, extent) = self.validated_domain(column)?;
        (rows == extent).then_some(parts)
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
        let supported = VortexEncodedChunkDescriptor::inspect(&node).is_some()
            || node.is::<Filter>()
            || node.is::<Patched>()
            || node.is::<DecimalByteParts>()
            // The decimal provider reads the signed storage of a widened
            // coefficient at selected coordinates. This only permits binding.
            // Child residency, precision and validity remain separate checks.
            || (matches!(array.dtype(), DType::Decimal(..))
                && node.is::<vortex::array::arrays::Widen>()
                && matches!(node.dtype(), DType::Primitive(ptype, _) if ptype.is_signed_int()))
            // Private decimal storage is readable only by the selected
            // decimal path. It is not a new wire or transfer encoding.
            || node.is::<StoredDecimal>()
            || (node.is::<vortex_onpair::OnPair>()
                && matches!(node.dtype(), DType::Utf8(_) | DType::Binary(_)));
        if !supported
            || node
                .buffer_handles()
                .iter()
                .any(|handle| !handle.is_on_host())
        {
            #[cfg(feature = "native-plan-observation")]
            {
                let layout = crate::native_physical_observation::describe(array, context.memory());
                let rejected =
                    crate::native_physical_observation::describe(&node, context.memory());
                context.observe_physical(|work| work.unbound(layout, rejected, supported))?;
            }
            return Ok(false);
        }
    }
    Ok(true)
}

/// An immutable match source can retain the parent separately. A general
/// projection cannot drop that owner or ignore validity on a nullable record.
fn project(
    record: &ArrayRef,
    name: &str,
    context: &NativeExecutionContext<'_>,
) -> Result<(ArrayRef, bool)> {
    use vortex::array::arrays::{ScalarFn, Struct, struct_::StructArrayExt as _};

    let field = FieldProjection::new(record, context.native_session()).field(name)?;
    if field.is::<ScalarFn>()
        && !record.dtype().is_nullable()
        && let Some((leaf, range)) = native_payload::resident_leaf(record)
        && leaf.dtype() == record.dtype()
        && range.len() == record.len()
        && let Some(fields) = leaf.as_opt::<Struct>()
        && matches!(
            fields.struct_validity(),
            vortex::array::validity::Validity::NonNullable
        )
    {
        let values = fields.unmasked_field_by_name(name).map_err(vortex_error)?;
        if values.len() == leaf.len() && values.dtype() == field.dtype() {
            return Ok((values.slice(range).map_err(vortex_error)?, true));
        }
    }
    let pin = field.has_retained_owner();
    Ok((field, pin))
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
        parts.values.push(project(array, name, context)?.0);
    }
    let (parts, lease) = parts.into_parts();
    let array = ChunkedArray::try_new(parts, dtype.clone())
        .map_err(vortex_error)?
        .into_array();
    Ok(Some((array, lease)))
}

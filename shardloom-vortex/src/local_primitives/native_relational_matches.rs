//! Bounded exact match coordinates borrow the original native value owners.
//! This is an internal consumer input, never a joined array or payload table.

use super::{
    logical_field_from_native_array,
    native_capacity::ReservedVec,
    native_local_selection::Take,
    native_relational_batch::{Batch, failed},
    native_relational_join::NullableBuild,
    native_relational_keys::{KeyColumn, KeyLookupCache, KeyView},
    native_relational_order::Rows as Positions,
    native_relational_rows::Rows,
    result_batch, vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use std::hash::Hasher as _;
use vortex::array::{
    ArrayRef, IntoArray, VortexSessionExecute as _,
    arrays::{StructArray, VarBinViewArray},
    dtype::{DType, FieldNames},
    memory::HostMemorySessionExt as _,
    validity::Validity,
};

#[cfg(all(test, debug_assertions))]
#[path = "native_relational_match_coverage_tests.rs"]
mod coverage_tests;
#[path = "native_relational_match_source.rs"]
mod source;
use source::Column;
pub(super) use source::Source;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Origin {
    pub(super) source: usize,
    pub(super) column: usize,
}

#[path = "native_relational_match_frame.rs"]
mod frame;
pub(super) use frame::Frame;

/// One checked source interval or gather per flush, shared by all deferred
/// columns. Equal cardinality alone cannot establish identity.
struct Selections(ReservedVec<(usize, Take)>);

impl Selections {
    fn bind(
        &mut self,
        source: usize,
        source_len: usize,
        frame: &Frame<'_>,
        nullable: Option<NullableBuild<'_>>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<&Take> {
        if let Some(i) = self.0.values.iter().position(|(index, _)| *index == source) {
            return Ok(&self.0.values[i].1);
        }
        let selection = if let Some(rows) = nullable {
            rows.take(source_len, context)?
        } else {
            Take::bind(
                source_len,
                Positions::Positions(frame.source_rows(source)?),
                context,
            )?
        };
        self.0.push((source, selection))?;
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.join_selection_bindings += 1;
        });
        Ok(&self.0.values.last().expect("published match selection").1)
    }
}

/// The first probe runs on its prepared batch. Later probes run on
/// validated matches. Integer addressing and exact hash/equality lookup
/// share this row contract, including the original source coordinates.
pub(super) trait ProbeRows: Rows {
    fn first_key(&self) -> Result<(&KeyColumn, Option<&[usize]>)>;
}

/// Validated signed values share the same logical coordinates through the
/// reader, direct joins and joins over matches from an earlier stage.
pub(super) struct IntegerKey<'a> {
    values: &'a [i64],
    valid: &'a vortex::mask::Mask,
    selection: Option<&'a [usize]>,
}

impl<'a> IntegerKey<'a> {
    pub(super) fn bind(batch: &'a impl ProbeRows) -> Result<Option<Self>> {
        let (KeyColumn::Numeric(owner), selection) = batch.first_key()? else {
            return Ok(None);
        };
        let Some((values, valid)) = owner.i64_values_with_validity() else {
            return Ok(None);
        };
        if selection.map_or(values.len(), <[usize]>::len) != batch.len()
            || valid.len() != values.len()
        {
            return Err(failed("integer join key owner changed row count"));
        }
        Ok(Some(Self {
            values,
            valid,
            selection,
        }))
    }

    pub(super) fn value(&self, row: usize) -> Option<i64> {
        let row = self.selection.map_or(row, |rows| rows[row]);
        self.valid.value(row).then(|| self.values[row])
    }
}

impl ProbeRows for Batch {
    fn first_key(&self) -> Result<(&KeyColumn, Option<&[usize]>)> {
        Ok((self.key(0)?, None))
    }
}

impl ProbeRows for Input<'_> {
    fn first_key(&self) -> Result<(&KeyColumn, Option<&[usize]>)> {
        let origin = self
            .keys
            .first()
            .ok_or_else(|| failed("probe key is absent"))?;
        self.flat_column(*origin)
    }
}

pub(super) struct Input<'a> {
    fact: &'a Source,
    dimensions: &'a [Source],
    frame: &'a Frame<'a>,
    keys: &'a [Origin],
    // Only required deferred fields survive the validation loop. The owners
    // use match order, so numeric state never applies the source mapping twice.
    selected: ReservedVec<(Origin, KeyColumn)>,
    nullable: Option<(usize, NullableBuild<'a>)>,
}

impl<'a> Input<'a> {
    pub(super) fn new(
        fact: &'a Source,
        dimensions: &'a [Source],
        frame: &'a Frame<'a>,
        keys: &'a [Origin],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Ok(Self {
            fact,
            dimensions,
            frame,
            keys,
            selected: ReservedVec::new(context.memory())?,
            nullable: None,
        })
    }

    fn nullable(&self, source: usize) -> Option<NullableBuild<'a>> {
        self.nullable
            .filter(|(index, _)| *index == source)
            .map(|(_, rows)| rows)
    }

    fn column(&self, origin: Origin) -> Result<&Column> {
        if origin.source == 0 {
            self.fact.column(origin.column)
        } else {
            self.dimensions
                .get(origin.source - 1)
                .ok_or_else(|| failed("match dimension is absent"))?
                .column(origin.column)
        }
    }

    fn resolved(&self, origin: Origin) -> Result<&KeyColumn> {
        self.selected
            .values
            .iter()
            .find_map(|(key, values)| (*key == origin).then_some(values))
            .ok_or_else(|| failed("matched value did not cross its validation barrier"))
    }

    pub(super) fn view(&self, origin: Origin) -> Result<KeyView<'_>> {
        let column = self.column(origin)?;
        if column.selected().is_some() {
            return Ok(KeyView::Direct(self.resolved(origin)?));
        }
        if let Some(rows) = self.nullable(origin.source) {
            return column.nullable(rows.rows());
        }
        column.matched(self.frame.source_rows(origin.source)?)
    }

    fn key(&self, origin: Origin, row: usize) -> Result<(&KeyColumn, usize)> {
        self.view(origin)?.at(row)
    }

    pub(super) fn flat_column(&self, origin: Origin) -> Result<(&KeyColumn, Option<&[usize]>)> {
        self.view(origin)?
            .flat()
            .ok_or_else(|| failed("matched column requires one native owner"))
    }

    pub(super) fn validate(
        &mut self,
        columns: &[Origin],
        measures: &[Option<Origin>],
        nullable: Option<(usize, NullableBuild<'a>)>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let mut selections = Selections(ReservedVec::new(context.memory())?);
        if let Some((source, rows)) = nullable
            && (source == 0
                || source != self.dimensions.len()
                || rows.rows().len() != self.frame.len())
        {
            return Err(failed("invalid terminal match selection"));
        }
        self.nullable = nullable;
        let mut checked = None;
        // Column-major, then selected-row order, including discarded fields.
        for &origin in columns {
            context.check_cancelled()?;
            let column = self.column(origin)?;
            if let Some(rows) = column.validated_rows {
                // The same frame lends the same ordinals to every column
                // from this source. A complete native take also proves them.
                if let Some(positions) = self.nullable(origin.source) {
                    positions.check_extent(rows)?;
                } else if checked != Some((origin.source, rows)) {
                    let positions = self.frame.source_rows(origin.source)?;
                    for chunk in positions.chunks(1024) {
                        context.check_cancelled()?;
                        if chunk.iter().any(|&row| row >= rows) {
                            return Err(failed("match source ordinal exceeds its native column"));
                        }
                    }
                    checked = Some((origin.source, rows));
                    #[cfg(all(test, debug_assertions))]
                    super::native_relational_observation::record(|counts| {
                        counts.join_validated_source_ordinals += positions.len() as u64;
                    });
                }
                #[cfg(all(test, debug_assertions))]
                record_storage_proof(self.frame.len());
                continue;
            }
            if let Some(array) = column.selected() {
                let batch = selections.bind(
                    origin.source,
                    array.len(),
                    self.frame,
                    self.nullable(origin.source),
                    context,
                )?;
                checked = Some((origin.source, array.len()));
                if !self.keys.contains(&origin) && !measures.contains(&Some(origin)) {
                    column.validate_hidden(batch, origin.source != 0, context)?;
                    continue;
                }
                if !self.selected.values.iter().any(|(key, _)| *key == origin) {
                    let (array, indices) = batch.parts(array, context)?;
                    let positions = indices.array(array.len())?;
                    let values = if positions.is_some_and(|array| array.dtype().is_nullable()) {
                        let selected = super::native_payload::take(
                            &array,
                            indices,
                            &array.dtype().as_nullable(),
                            context,
                        )?;
                        selected_values(&selected, None, context)?
                    } else {
                        selected_values(&array, positions, context)?
                    };
                    self.selected.push((origin, values))?;
                }
            }
            self.validate_values(origin, measures, context)?;
        }
        Ok(())
    }

    fn validate_values(
        &self,
        origin: Origin,
        measures: &[Option<Origin>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let view = self.view(origin)?;
        if view.len() != self.frame.len() {
            return Err(failed("native match selection changed type or cardinality"));
        }
        if let KeyView::Direct(values) = view
            && values.validated_storage()
        {
            #[cfg(all(test, debug_assertions))]
            record_storage_proof(self.frame.len());
            return Ok(());
        }
        let reusable = if let KeyView::Matched { positions, .. } = view
            && origin.source != 0
            && !self.keys.contains(&origin)
            && !measures.contains(&Some(origin))
        {
            let column = self.column(origin)?;
            column.can_remember_text().then_some((column, positions))
        } else {
            None
        };
        let covered = reusable
            .and_then(|(column, positions)| column.known_text().map(|known| (known, positions)));
        let mut pending = 0;
        for position in 0..view.len() {
            if position.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            // Borrowed values retain their original position even when a
            // previously checked row in the middle needs no second visit.
            if let Some((known, positions)) = &covered
                && known(positions[position])
            {
                #[cfg(all(test, debug_assertions))]
                super::native_relational_observation::record(|counts| {
                    counts.join_reused_text_rows += 1;
                });
                continue;
            }
            pending = position + 1;
            let (values, row) = view.at(position)?;
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                if origin.source == 0 {
                    counts.join_probe_value_visits += 1;
                } else {
                    counts.join_build_value_visits += 1;
                }
            });
            if let KeyColumn::Numeric(values) = values {
                if let Some(value) = values.numeric_value(row)? {
                    result_batch::validate_numeric_output(value, context.float_policy())?;
                }
            } else {
                values.validate_at(row)?;
            }
        }
        if let Some((column, positions)) = reusable
            && pending != 0
        {
            column.remember_text(positions[..pending].iter().copied(), context)?;
        }
        Ok(())
    }
}

#[cfg(all(test, debug_assertions))]
fn record_storage_proof(rows: usize) {
    super::native_relational_observation::record(|counts| {
        counts.join_validated_storage_cells += rows as u64;
    });
}

fn selected_values(
    source: &ArrayRef,
    indices: Option<&ArrayRef>,
    context: &NativeExecutionContext<'_>,
) -> Result<KeyColumn> {
    let selected = match indices {
        None => source.clone(),
        Some(indices) => source.take(indices.clone()).map_err(vortex_error)?,
    };
    if selected.len() != indices.map_or(source.len(), ArrayRef::len)
        || selected.dtype() != source.dtype()
    {
        return Err(failed("native match selection changed type or cardinality"));
    }
    // Value-only text preparation validates the entire dictionary and has
    // no hash. Borrow the selected codes wherever possible, or expose only
    // the matched text rows to the ordinary on-demand hash owner.
    let mut execution = context.native_session().create_execution_ctx();
    if matches!(selected.dtype(), DType::Utf8(_) | DType::Binary(_)) {
        if let Some(column) = KeyColumn::try_borrow(&selected, context)? {
            return Ok(column);
        }
        let views = selected
            .execute::<VarBinViewArray>(&mut execution)
            .map_err(vortex_error)?
            .into_array();
        return KeyColumn::for_membership_with_float_policy(
            &views,
            &mut execution,
            context.memory(),
            context.cancellation(),
            context.float_policy(),
        );
    }
    KeyColumn::values_with_float_policy(
        &selected,
        &mut execution,
        context.memory(),
        context.cancellation(),
        context.float_policy(),
    )
}

impl Rows for Input<'_> {
    fn len(&self) -> usize {
        self.frame.len()
    }

    fn hash(&self, row: usize, nulls_equal: bool) -> Result<Option<u64>> {
        let mut hash = rustc_hash::FxHasher::default();
        for &origin in self.keys {
            let (key, row) = self.key(origin, row)?;
            if !key.hash_into(row, &mut hash)? && !nulls_equal {
                return Ok(None);
            }
        }
        Ok(Some(hash.finish()))
    }

    fn equal_batch(
        &self,
        row: usize,
        batch: &Batch,
        other: usize,
        nulls_equal: bool,
    ) -> Result<bool> {
        for (index, &origin) in self.keys.iter().enumerate() {
            let (key, row) = self.key(origin, row)?;
            if !batch.key(index)?.equals_at(other, key, row, nulls_equal)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn equal(&self, row: usize, other: usize, nulls_equal: bool) -> Result<bool> {
        for &origin in self.keys {
            let (key, row) = self.key(origin, row)?;
            let (right, other) = self.key(origin, other)?;
            if !key.equals_at(row, right, other, nulls_equal)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn key_cache(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<KeyLookupCache<'_>>> {
        // Only the validated match domain reaches aggregation. Each key may
        // already be selected, or address a different borrowed source.
        let (first, second) = match self.keys {
            [first] => (self.view(*first)?, None),
            [first, second] => (self.view(*first)?, Some(self.view(*second)?)),
            _ => return Ok(None),
        };
        KeyLookupCache::for_validated_matches(
            first,
            second,
            context.memory(),
            context.cancellation(),
        )
    }

    fn gather(
        &self,
        fields: &[(String, DType)],
        rows: Positions<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        if fields.len() != self.keys.len() {
            return Err(failed("matched group field arity changed"));
        }
        let mut columns = ReservedVec::new(context.memory())?;
        columns.reserve(fields.len())?;
        for ((_, dtype), &origin) in fields.iter().zip(self.keys) {
            context.check_cancelled()?;
            columns
                .values
                .push(result_batch::build_column_with_float_policy(
                    dtype,
                    rows.len(),
                    &context.native_session().host_allocator(),
                    context.float_policy(),
                    |position| {
                        let (key, row) = self.key(origin, rows.at(position))?;
                        key.borrowed_value(row)
                    },
                )?);
        }
        let (columns, _ownership) = columns.into_parts();
        StructArray::try_new(
            fields
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<FieldNames>(),
            columns,
            rows.len(),
            Validity::NonNullable,
        )
        .map(IntoArray::into_array)
        .map_err(vortex_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;

    #[test]
    #[cfg(debug_assertions)]
    fn checked_match_storage_reuses_the_extent_and_keeps_late_errors() {
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                use vortex::array::arrays::PrimitiveArray;
                let count = 4097_usize;
                let batch = StructArray::from_fields(&[
                    ("i", PrimitiveArray::from_iter(0..4097_i64).into_array()),
                    (
                        "n",
                        PrimitiveArray::from_option_iter(
                            (0..4097_i32).map(|x| (x % 2 == 0).then_some(x)),
                        )
                        .into_array(),
                    ),
                    (
                        "f",
                        PrimitiveArray::from_iter(
                            (0..count).map(|row| if row == 13 { f64::NAN } else { 2.0 }),
                        )
                        .into_array(),
                    ),
                ])
                .unwrap()
                .into_array();
                let schema = batch.dtype().as_struct_fields_opt().unwrap();
                let fields =
                    ["i", "n", "f"].map(|name| (name.to_owned(), schema.field(name).unwrap()));
                let source =
                    Source::try_new(&fields, &std::iter::once(&batch), context, |_| false)?
                        .unwrap();
                let origins = [0, 1, 2].map(|column| Origin { source: 0, column });
                let execute = |positions: &[usize]| -> Result<()> {
                    let frame = Frame::extend(None, positions, Some(positions), context)?;
                    let mut rows = Input::new(&source, &[], &frame, &origins[..2], context)?;
                    rows.validate(&origins, &[], None, context)
                };
                let mut positions = (0..count)
                    .rev()
                    .filter(|&row| row != 13)
                    .collect::<Vec<_>>();
                let work = crate::local_primitives::native_relational_observation::Session::start();
                execute(&positions)?;
                let work = work.finish();
                assert_eq!(work.join_validated_storage_cells, 8192);
                assert_eq!(work.join_validated_source_ordinals, 4096);
                positions.push(13);
                let error = execute(&positions).unwrap_err();
                assert!(
                    error.to_string().contains("finite declared dtype"),
                    "{error}"
                );
                positions.push(count);
                let error = execute(&positions).unwrap_err();
                assert!(error.to_string().contains("ordinal exceeds"), "{error}");
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }

    #[test]
    #[cfg(debug_assertions)]
    fn deferred_matches_share_checked_positions_without_hiding_payload_errors() {
        use vortex::{
            array::{
                arrays::{DecimalArray, DictArray, ListArray, PrimitiveArray},
                dtype::DecimalDType,
            },
            buffer::Buffer,
        };

        let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let values = PrimitiveArray::from_iter(0_i64..5).into_array();
                let amount = DecimalArray::try_new(
                    Buffer::from(vec![0_i128, 1, 2, 3, 4]),
                    DecimalDType::new(6, 2),
                    Validity::NonNullable,
                )
                .unwrap()
                .into_array();
                let label = DictArray::try_new(
                    PrimitiveArray::from_iter([1_u8, 0, 1, 2, 0]).into_array(),
                    VarBinViewArray::from_iter_nullable_str([Some("west"), None, Some("東京")])
                        .into_array(),
                )
                .unwrap()
                .into_array();
                let detail = StructArray::from_fields(&[("n", values.clone())])
                    .unwrap()
                    .into_array();
                let items = ListArray::try_new(
                    values,
                    PrimitiveArray::from_iter([0_u64, 0, 3, 4, 4, 5]).into_array(),
                    Validity::NonNullable,
                    &mut context.native_session().create_execution_ctx(),
                )
                .unwrap()
                .into_array();
                let metric =
                    PrimitiveArray::from_iter([1.0_f64, f64::NAN, 2.0, 3.0, 4.0]).into_array();
                let batch = StructArray::from_fields(&[
                    ("amount", amount),
                    ("label", label),
                    ("detail", detail),
                    ("items", items),
                    ("metric", metric),
                ])
                .unwrap()
                .into_array();
                let schema = batch.dtype().as_struct_fields_opt().unwrap();
                let fields = ["amount", "label", "detail", "items", "metric"]
                    .map(|name| (name.to_owned(), schema.field(name).unwrap()));
                let origins = [0, 1, 2, 3, 4].map(|column| Origin { source: 0, column });
                // Multiple segments and selected access force all five fields
                // through one source extent, without a borrowed primitive key.
                let inputs = [batch.clone(), batch];
                let source = Source::try_new(&fields, &inputs.iter(), context, |_| true)?.unwrap();
                for origin in origins {
                    assert!(source.column(origin.column)?.selected().is_some());
                }
                let execute = |positions: &[usize]| -> Result<()> {
                    let frame = Frame::extend(None, positions, Some(positions), context)?;
                    let mut rows = Input::new(&source, &[], &frame, &[], context)?;
                    rows.validate(&origins, &[], None, context)
                };
                // Same length as the source, with repeats, omissions and reversals.
                let mut positions = vec![9, 0, 7, 9, 2, 3, 5, 8, 2, 5];
                let before = memory.snapshot().reserved_bytes;
                let work = crate::local_primitives::native_relational_observation::Session::start();
                execute(&positions)?;
                let work = work.finish();
                // Nested elements have separate coordinates. Count only the match source.
                assert_eq!(work.join_selection_bindings, 1);
                assert_eq!(work.raw_index_rows_validated, 0);
                assert_eq!(work.bound_index_rows_reused, 50);
                assert_eq!(memory.snapshot().reserved_bytes, before);
                positions.push(6);
                let err = execute(&positions).unwrap_err();
                assert!(err.to_string().contains("finite"), "{err}");
                positions.push(10);
                let err = execute(&positions).unwrap_err();
                assert!(err.to_string().contains("gather index exceeds"), "{err}");
                assert_eq!(memory.snapshot().reserved_bytes, before);
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn selected_dictionary_keeps_unmatched_text_out_of_validation_and_hashes_matches() {
        use vortex::array::{
            ArrayParts,
            arrays::{DictArray, PrimitiveArray, VarBin, VarBinArray},
            dtype::Nullability,
        };
        let binary = VarBinArray::from(vec![&b"valid"[..], &b"\xff"[..]]);
        let slots = binary.slots().iter().cloned().collect();
        let domain = VarBinArray::try_from_parts(ArrayParts::new(
            VarBin,
            DType::Utf8(Nullability::NonNullable),
            2,
            binary.into_data(),
            slots,
        ))
        .unwrap()
        .into_array();
        let dictionary =
            DictArray::try_new(PrimitiveArray::from_iter([1_u8, 0, 0]).into_array(), domain)
                .unwrap()
                .into_array();
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                // A failed whole-build proof must not publish an extent or
                // expose an unmatched invalid codebook value. The same
                // coordinates stay observable at the ordinary match barrier.
                let fields = [("label".to_owned(), dictionary.dtype().clone())];
                let batch = |array: ArrayRef| {
                    let len = array.len();
                    StructArray::new(["label"].into(), vec![array], len, Validity::NonNullable)
                        .into_array()
                };
                let good = batch(dictionary.slice(1..3).unwrap());
                let bad = batch(dictionary.clone());
                let bind = |second: &ArrayRef| {
                    Source::try_new(&fields, &[&good, second].into_iter(), context, |_| false)
                        .map(Option::unwrap)
                };
                let mut source = bind(&good)?;
                assert!(source.prove_text(0, context)?);
                assert_eq!(source.column(0)?.validated_rows, Some(4));
                let mut source = bind(&bad)?;
                assert!(!source.prove_text(0, context)?);
                assert_eq!(source.column(0)?.validated_rows, None);
                let validate = |positions: &[usize]| -> Result<()> {
                    let frame = Frame::extend(None, positions, Some(positions), context)?;
                    Input::new(&source, &[], &frame, &[], context)?.validate(
                        &[Origin {
                            source: 0,
                            column: 0,
                        }],
                        &[],
                        None,
                        context,
                    )
                };
                validate(&[4, 1, 3, 0])?;
                assert!(validate(&[2]).is_err());
                let indices = PrimitiveArray::from_iter([2_u64, 1]).into_array();
                let selected = selected_values(&dictionary, Some(&indices), context)?;
                for row in 0..2 {
                    selected.validate_at(row)?;
                    assert!(selected.hash_into(row, &mut rustc_hash::FxHasher::default())?);
                }
                let invalid = PrimitiveArray::from_iter([0_u64]).into_array();
                assert!(
                    selected_values(&dictionary, Some(&invalid), context)
                        .and_then(|values| values.validate_at(0))
                        .is_err()
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn decimal_parts_do_not_admit_an_unknown_child_into_the_match_source() {
        use vortex::{
            array::{
                arrays::{InterleaveArray, PrimitiveArray},
                dtype::DecimalDType,
            },
            encodings::decimal_byte_parts::DecimalByteParts,
        };
        let values = PrimitiveArray::from_iter([17_i32]).into_array();
        let deferred = InterleaveArray::try_new(
            vec![values.clone(), values],
            PrimitiveArray::from_iter([0_u8, 1]).into_array(),
            PrimitiveArray::from_iter([0_u8, 0]).into_array(),
        )
        .unwrap()
        .into_array();
        let prices = DecimalByteParts::try_new(deferred, DecimalDType::new(9, 2))
            .unwrap()
            .into_array();
        let fields = [("price".to_owned(), prices.dtype().clone())];
        let batch =
            StructArray::new(["price"].into(), vec![prices], 2, Validity::NonNullable).into_array();
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let batches = std::iter::once(&batch);
                assert!(Source::try_new(&fields, &batches, context, |_| false)?.is_none());
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

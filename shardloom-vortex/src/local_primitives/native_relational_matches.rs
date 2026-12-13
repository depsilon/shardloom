//! Bounded exact match coordinates borrow the original native value owners.
//! This is an internal consumer input, never a joined array or payload table.

use super::{
    logical_field_from_native_array,
    native_capacity::ReservedVec,
    native_payload,
    native_relational_batch::{Batch, failed, index_array},
    native_relational_keys::{KeyColumn, KeyLookupCache},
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

#[path = "native_relational_match_source.rs"]
mod source;
use source::Column;
pub(super) use source::Source;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Origin {
    pub(super) source: usize,
    pub(super) column: usize,
}

/// Maps every admitted origin to its original source ordinal. A frame is no
/// larger than one ordinary join flush, and its vector capacities own credits.
pub(super) struct Frame {
    pub(super) rows: ReservedVec<ReservedVec<usize>>,
}

impl Frame {
    pub(super) fn extend(
        parent: Option<&Self>,
        parents: &[usize],
        right: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        if parents.len() != right.len() {
            return Err(failed("match coordinate lengths differ"));
        }
        let prior = parent.map_or(1, |parent| parent.rows.values.len());
        let mut rows = ReservedVec::new(context.memory())?;
        rows.reserve(prior + 1)?;
        for source in 0..prior {
            let mut selected = ReservedVec::new(context.memory())?;
            selected.reserve(parents.len())?;
            for (position, &row) in parents.iter().enumerate() {
                if position.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                selected.values.push(match parent {
                    None => row,
                    Some(parent) => *parent.rows.values[source]
                        .values
                        .get(row)
                        .ok_or_else(|| failed("parent match coordinate is absent"))?,
                });
            }
            rows.values.push(selected);
        }
        let mut selected = ReservedVec::new(context.memory())?;
        selected.reserve(right.len())?;
        selected.values.extend_from_slice(right);
        rows.values.push(selected);
        Ok(Self { rows })
    }

    pub(super) fn len(&self) -> usize {
        self.rows.values[0].values.len()
    }

    pub(super) fn source_rows(&self, source: usize) -> Result<&[usize]> {
        self.rows
            .values
            .get(source)
            .map(|rows| rows.values.as_slice())
            .ok_or_else(|| failed("match source coordinates are absent"))
    }
}

/// A single native index per source and flush, shared by all deferred
/// columns. A verified identity can pass the complete value domain through.
struct Selections(ReservedVec<(usize, Option<ArrayRef>)>);

impl Selections {
    fn indices(
        &mut self,
        source: usize,
        source_len: usize,
        frame: &Frame,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<&ArrayRef>> {
        let slot = self.0.values.iter().position(|(index, _)| *index == source);
        let index = if let Some(index) = slot {
            index
        } else {
            let rows = frame.source_rows(source)?;
            let mut identity = rows.len() == source_len;
            if identity {
                for (position, &row) in rows.iter().enumerate() {
                    if position.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    if row != position {
                        identity = false;
                        break;
                    }
                }
            }
            let indices = if identity {
                None
            } else {
                Some(index_array(rows.len(), false, context, |row| {
                    if row.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    Ok(Some(rows[row]))
                })?)
            };
            let index = self.0.values.len();
            self.0.push((source, indices))?;
            index
        };
        Ok(self.0.values[index].1.as_ref())
    }
}

/// The first probe runs on its prepared batch. Later probes run on
/// validated matches. Integer addressing and exact hash/equality lookup
/// share this row contract, including the original source coordinates.
pub(super) trait ProbeRows: Rows {
    fn first_key(&self) -> Result<(&KeyColumn, Option<&[usize]>)>;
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
    frame: &'a Frame,
    keys: &'a [Origin],
    // Only required deferred fields survive the validation loop. The owners
    // use match order, so numeric state never applies the source mapping twice.
    selected: ReservedVec<(Origin, KeyColumn)>,
}

impl<'a> Input<'a> {
    pub(super) fn new(
        fact: &'a Source,
        dimensions: &'a [Source],
        frame: &'a Frame,
        keys: &'a [Origin],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Ok(Self {
            fact,
            dimensions,
            frame,
            keys,
            selected: ReservedVec::new(context.memory())?,
        })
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

    fn key(&self, origin: Origin, row: usize) -> Result<(&KeyColumn, usize)> {
        let column = self.column(origin)?;
        if column.selected().is_some() {
            return Ok((self.resolved(origin)?, row));
        }
        let ordinal = *self
            .frame
            .source_rows(origin.source)?
            .get(row)
            .ok_or_else(|| failed("match row exceeds its selection"))?;
        column.key(ordinal)
    }

    pub(super) fn flat_column(&self, origin: Origin) -> Result<(&KeyColumn, Option<&[usize]>)> {
        let column = self.column(origin)?;
        if column.selected().is_some() {
            return Ok((self.resolved(origin)?, None));
        }
        let values = column
            .single()
            .ok_or_else(|| failed("matched column requires one native owner"))?;
        Ok((values, Some(self.frame.source_rows(origin.source)?)))
    }

    pub(super) fn validate(
        &mut self,
        columns: &[Origin],
        measures: &[Option<Origin>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let mut selections = Selections(ReservedVec::new(context.memory())?);
        // Column-major, then selected-row order, including discarded fields.
        for &origin in columns {
            context.check_cancelled()?;
            let selected = if let Some(array) = self.column(origin)?.selected() {
                let indices =
                    selections.indices(origin.source, array.len(), self.frame, context)?;
                if !self.keys.contains(&origin) && !measures.contains(&Some(origin)) {
                    native_payload::validate_selection(array, indices, array.dtype(), context)?;
                    continue;
                }
                if !self.selected.values.iter().any(|(key, _)| *key == origin) {
                    let values = selected_values(array, indices, context)?;
                    self.selected.push((origin, values))?;
                }
                Some(self.resolved(origin)?)
            } else {
                None
            };
            let column = self.column(origin)?;
            for (position, &ordinal) in self.frame.source_rows(origin.source)?.iter().enumerate() {
                if position.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let (values, row) = match selected {
                    Some(values) => (values, position),
                    None => column.key(ordinal)?,
                };
                if let KeyColumn::Numeric(values) = values {
                    if let Some(value) = values.numeric_value(row)? {
                        result_batch::validate_numeric_output(value, context.float_policy())?;
                    }
                } else {
                    values.validate_at(row)?;
                }
            }
        }
        Ok(())
    }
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

    fn key_cache(&self, _: &NativeExecutionContext<'_>) -> Result<Option<KeyLookupCache<'_>>> {
        Ok(None)
    }

    fn gather(
        &self,
        fields: &[(String, DType)],
        rows: &[usize],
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
                        let (key, row) = self.key(origin, rows[position])?;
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

    #[test]
    fn direct_join_aggregate_match_frame_refunds_on_denial_and_cancel() {
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let token = CancellationToken::default();
        let error = session
            .with_native_execution_context(&token, |context| {
                let parent = Frame::extend(None, &[3, 7], &[4, 2], context)?;
                let initial = memory.snapshot().reserved_bytes;
                let pressure = memory.reserve(memory.snapshot().limit_bytes - initial - 1)?;
                assert!(Frame::extend(Some(&parent), &[1, 0], &[9, 8], context).is_err());
                assert_eq!(memory.snapshot().reserved_bytes, initial + pressure.bytes());
                drop(pressure);
                let child = Frame::extend(Some(&parent), &[1, 0], &[9, 8], context)?;
                assert_eq!(child.source_rows(0)?, &[7, 3]);
                assert_eq!(child.source_rows(1)?, &[2, 4]);
                assert_eq!(child.source_rows(2)?, &[9, 8]);
                drop(child);
                assert_eq!(memory.snapshot().reserved_bytes, initial);
                token.cancel();
                assert!(Frame::extend(Some(&parent), &[1, 0], &[9, 8], context).is_err());
                assert_eq!(memory.snapshot().reserved_bytes, initial);
                assert_eq!(parent.source_rows(0)?, &[3, 7]);
                Ok(())
            })
            .unwrap_err();
        assert!(error.to_string().contains("execution cancelled"), "{error}");
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

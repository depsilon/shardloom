//! Duplicate-preserving native joins with a retained build side and bounded output.

use super::{
    logical_field_from_native_array,
    native_capacity::ReservedVec,
    native_relational_batch::{Batch, Table, failed, index_array, take_column},
    native_relational_expression::Expression,
    native_relational_index::RowIndex,
    native_relational_set::RowSet,
    result_batch, vortex_error,
};
use crate::{
    relational_query::{VortexRelationalJoinKind as Kind, VortexRelationalSide as Side},
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use shardloom_exec::live_memory::LiveMemoryPool;
use vortex::array::{
    ArrayRef, IntoArray as _,
    arrays::StructArray,
    dtype::{DType, FieldNames},
    memory::HostMemorySessionExt as _,
    validity::Validity,
};

pub(super) struct Spec {
    pub(super) kind: Kind,
    /// When present, the last key is ordered and preceding keys partition it.
    pub(super) asof: Option<crate::relational_query::VortexRelationalAsOfOptions>,
    pub(super) left_keys: Vec<String>,
    pub(super) right_keys: Vec<String>,
    pub(super) right_key_fields: Vec<(String, DType)>,
    pub(super) fields: Vec<(String, DType)>,
    pub(super) columns: Vec<(Side, String)>,
    /// Prepared inputs preserve checks for every declared selected column.
    /// This mask controls only which checked payloads reach the consumer.
    pub(super) retained: Option<Vec<bool>>,
    pub(super) condition: Option<Condition>,
}

impl Spec {
    pub(super) fn try_clone_for_parallel(&self) -> Option<Self> {
        let condition = match &self.condition {
            Some(condition) => Some(Condition {
                expression: condition.expression.try_clone_for_parallel()?,
                fields: condition.fields.clone(),
                columns: condition.columns.clone(),
            }),
            None => None,
        };
        Some(Self {
            kind: self.kind,
            asof: self.asof,
            left_keys: self.left_keys.clone(),
            right_keys: self.right_keys.clone(),
            right_key_fields: self.right_key_fields.clone(),
            fields: self.fields.clone(),
            columns: self.columns.clone(),
            retained: self.retained.clone(),
            condition,
        })
    }
}

pub(super) struct Condition {
    pub(super) expression: Expression,
    pub(super) fields: Vec<(String, DType)>,
    pub(super) columns: Vec<(Side, String)>,
}

#[path = "native_relational_asof_join.rs"]
pub(super) mod asof;
#[path = "native_relational_join_condition.rs"]
mod condition;
#[path = "native_relational_join_integer.rs"]
mod integer;
#[path = "native_relational_join_matches.rs"]
mod matches;
#[cfg(feature = "vortex-write")]
#[path = "native_relational_join_spill.rs"]
pub(super) mod spill;

pub(super) struct Join<'a> {
    spec: &'a Spec,
    right: Table,
    index: RowIndex,
    matched: ReservedVec<bool>,
    membership: Option<RowSet<'a>>,
    build_finished: bool,
    integer: integer::State,
}

pub(in crate::local_primitives) struct SealedJoin {
    spec: Spec,
    right: Table,
    index: RowIndex,
    matched: ReservedVec<bool>,
    membership: Option<RowSet<'static>>,
    integer: integer::State,
}

impl SealedJoin {
    pub(in crate::local_primitives) fn new_worker_matched(
        &self,
        memory: &LiveMemoryPool,
    ) -> Result<Option<ReservedVec<bool>>> {
        let len = self.matched.values.len();
        if len == 0 {
            return Ok(None);
        }
        let mut matched = ReservedVec::new(memory)?;
        matched.reserve(len)?;
        matched.values.resize(len, false);
        Ok(Some(matched))
    }

    pub(in crate::local_primitives) fn merge_matched(&mut self, worker: &[bool]) -> Result<()> {
        if worker.len() != self.matched.values.len() {
            return Err(failed("parallel join worker matched length mismatch"));
        }
        for (dst, &src) in self.matched.values.iter_mut().zip(worker) {
            *dst |= src;
        }
        Ok(())
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(in crate::local_primitives) fn consume_serial(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<u64> {
        if batch_rows == 0 {
            return Err(failed("output batch rows must be positive"));
        }
        let left = Batch::new(array, &self.spec.left_keys, context)?;
        let matched_out =
            (!self.matched.values.is_empty()).then_some(self.matched.values.as_mut_slice());
        if self.spec.condition.is_some() {
            return condition::consume_condition_with(
                &self.spec,
                &self.right,
                &self.index,
                matched_out,
                &left,
                context,
                batch_rows,
                consume,
            );
        }
        consume_equijoin_with(
            &self.spec,
            &self.right,
            &self.index,
            self.membership.as_ref(),
            &self.integer,
            matched_out,
            &left,
            context,
            batch_rows,
            consume,
        )
    }

    pub(in crate::local_primitives) fn consume_sealed(
        &self,
        array: ArrayRef,
        matched_out: Option<&mut [bool]>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<u64> {
        if batch_rows == 0 {
            return Err(failed("output batch rows must be positive"));
        }
        if let Some(matched) = matched_out.as_deref()
            && matched.len() != self.matched.values.len()
        {
            return Err(failed("parallel join worker matched length mismatch"));
        }
        let left = Batch::new(array, &self.spec.left_keys, context)?;
        if self.spec.condition.is_some() {
            return condition::consume_condition_with(
                &self.spec,
                &self.right,
                &self.index,
                matched_out,
                &left,
                context,
                batch_rows,
                consume,
            );
        }
        consume_equijoin_with(
            &self.spec,
            &self.right,
            &self.index,
            self.membership.as_ref(),
            &self.integer,
            matched_out,
            &left,
            context,
            batch_rows,
            consume,
        )
    }

    pub(in crate::local_primitives) fn finish(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<u64> {
        finish_outer(
            &self.spec,
            &self.right,
            &self.matched.values,
            context,
            batch_rows,
            consume,
        )
    }

    pub(in crate::local_primitives) fn join_work(
        &self,
    ) -> Result<shardloom_core::native_join_work::NativeJoinWork> {
        match &self.membership {
            Some(membership) => membership.join_work(),
            None => self.index.join_work(),
        }
    }
}

impl<'a> Join<'a> {
    pub(super) fn new(spec: &'a Spec, memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            spec,
            right: Table::new(memory)?,
            index: RowIndex::new(memory)?,
            matched: ReservedVec::new(memory)?,
            build_finished: false,
            integer: integer::State::default(),
            membership: (spec.short_circuit()
                && spec.condition.is_none()
                && !spec.right_keys.is_empty())
            .then(|| {
                RowSet::with_nulls_equal(&spec.right_key_fields, &spec.right_keys, false, memory)
            })
            .transpose()?,
        })
    }

    pub(super) fn build(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        context.check_cancelled()?;
        if self.build_finished {
            return Err(failed(
                "native join build is sealed; no further rows may be inserted",
            ));
        }
        if let Some(membership) = &mut self.membership {
            let retained = membership.insert_batch(array, None, context, batch_rows, None)?;
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.join_retained_right_rows += retained;
            });
            let _ = retained;
            return context.check_cancelled();
        }
        let batch = Batch::new(array, &self.spec.right_keys, context)?;
        let keep_matches = matches!(self.spec.kind, Kind::Right | Kind::Full);
        if keep_matches {
            self.matched.reserve(batch.array.len())?;
        }
        let rows = self.right.push(batch)?;
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.join_retained_right_rows += (rows.end - rows.start) as u64;
        });
        if keep_matches {
            self.matched.values.resize(rows.end, false);
        }
        if !self.spec.right_keys.is_empty() && !rows.is_empty() {
            let (batch, _) = self.right.locate_batch(rows.start)?;
            for row in rows.clone() {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let local = row - rows.start;
                if let Some(hash) = batch.hash(local, false)? {
                    self.index
                        .insert(hash, row, context.cancellation(), |old| {
                            if old >= rows.start {
                                batch.equal(local, batch, old - rows.start, false)
                            } else {
                                let (old_batch, old_local) = self.right.locate_batch(old)?;
                                batch.equal(local, old_batch, old_local, false)
                            }
                        })?;
                }
            }
        }
        context.check_cancelled()
    }

    pub(super) fn try_into_sealed_parallel(
        mut self,
        left_fields: &[(String, DType)],
        context: &NativeExecutionContext<'_>,
    ) -> Result<std::result::Result<SealedJoin, Self>> {
        self.finish_build(context)?;
        let Some(spec) = self.spec.try_clone_for_parallel() else {
            return Ok(Err(self));
        };
        if self.spec.condition.is_none() {
            self.integer.prepare_from_fields(
                &spec,
                &self.right,
                &self.index,
                left_fields,
                context,
            )?;
        }
        let membership = self.membership.map(RowSet::into_shared);
        Ok(Ok(SealedJoin {
            spec,
            right: self.right,
            index: self.index,
            matched: self.matched,
            membership,
            integer: self.integer,
        }))
    }

    pub(super) fn finish_build(&mut self, context: &NativeExecutionContext<'_>) -> Result<()> {
        context.check_cancelled()?;
        if self.build_finished {
            return Ok(());
        }
        if let Some(membership) = &mut self.membership {
            membership.seal_join(context)?;
        } else if !self.spec.right_keys.is_empty() {
            self.index.seal_join(true, context.cancellation())?;
        }
        self.build_finished = true;
        Ok(())
    }

    pub(super) fn probe_runtime_filters(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Vec<super::native_relational_probe_filter::ProbeRuntimeFilter>> {
        let (table, index) = match &self.membership {
            Some(membership) => (membership.table(), membership.index()),
            None => (&self.right, &self.index),
        };
        super::native_relational_probe_filter::build_probe_filters(
            self.spec.kind,
            self.spec.asof.is_some(),
            &self.spec.left_keys,
            table,
            index,
            context,
        )
    }

    pub(super) fn join_work(&self) -> Result<shardloom_core::native_join_work::NativeJoinWork> {
        match &self.membership {
            Some(membership) => membership.join_work(),
            None => self.index.join_work(),
        }
    }

    pub(super) fn consume(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<u64> {
        if batch_rows == 0 {
            return Err(failed("output batch rows must be positive"));
        }
        self.finish_build(context)?;
        let left = Batch::new(array, &self.spec.left_keys, context)?;
        if self.spec.condition.is_some() {
            return self.consume_condition(&left, context, batch_rows, consume);
        }
        // Required probe keys and pair buffers precede optional lookup state.
        self.integer
            .prepare_once(self.spec, &self.right, &self.index, &left, context)?;
        consume_equijoin_with(
            self.spec,
            &self.right,
            &self.index,
            self.membership.as_ref(),
            &self.integer,
            (!self.matched.values.is_empty()).then_some(self.matched.values.as_mut_slice()),
            &left,
            context,
            batch_rows,
            consume,
        )
    }

    pub(super) fn finish(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<u64> {
        finish_outer(
            self.spec,
            &self.right,
            &self.matched.values,
            context,
            batch_rows,
            consume,
        )
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn consume_equijoin_with(
    spec: &Spec,
    right_table: &Table,
    index: &RowIndex,
    membership: Option<&RowSet<'_>>,
    integer: &integer::State,
    mut matched_out: Option<&mut [bool]>,
    left: &Batch,
    context: &NativeExecutionContext<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<u64> {
    let integer_probe = integer.probe(left)?;
    // The directory is exact and the build is sealed. Even a validation-only
    // build column needs its ordinal, and duplicate matches need expansion.
    let probe_only =
        integer_probe.is_some() && spec.unique_inner(index) && !spec.needs_build_columns();
    let mut pairs = Pairs::for_output(batch_rows, context.memory(), probe_only)?;
    let mut written = 0u64;
    for row in 0..left.array.len() {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let entry = if let Some(probe) = &integer_probe {
            #[cfg(all(test, debug_assertions))]
            if probe_only {
                super::native_relational_observation::record(|counts| {
                    counts.join_exact_membership_rows += 1;
                });
            }
            probe.entry(row)
        } else if membership.is_none() {
            left.hash(row, false)?
                .map(|hash| {
                    index.find(hash, context.cancellation(), |right| {
                        right_table.equal_batch(right, left, row, false)
                    })
                })
                .transpose()?
                .flatten()
        } else {
            None
        };
        let has_match = if let Some(membership) = membership {
            membership.contains(left, row, context)?
        } else if spec.kind == Kind::Cross {
            right_table.rows() > 0
        } else {
            entry.is_some()
        };
        if probe_only || spec.short_circuit() {
            if has_match != (spec.kind == Kind::LeftAnti) {
                push_pair_with(
                    spec,
                    right_table,
                    Some(&left.array),
                    Some(row),
                    None,
                    &mut pairs,
                    &mut written,
                    context,
                    consume,
                )?;
            }
            continue;
        }
        if spec.kind == Kind::Cross {
            for right in 0..right_table.rows() {
                push_pair_with(
                    spec,
                    right_table,
                    Some(&left.array),
                    Some(row),
                    Some(right),
                    &mut pairs,
                    &mut written,
                    context,
                    consume,
                )?;
            }
        } else if let Some(entry) = entry {
            for right in index.rows(entry)? {
                if let Some(matched_slice) = matched_out.as_deref_mut()
                    && !matched_slice.is_empty()
                {
                    matched_slice[right] = true;
                }
                push_pair_with(
                    spec,
                    right_table,
                    Some(&left.array),
                    Some(row),
                    Some(right),
                    &mut pairs,
                    &mut written,
                    context,
                    consume,
                )?;
            }
        } else if matches!(spec.kind, Kind::Left | Kind::Full) {
            push_pair_with(
                spec,
                right_table,
                Some(&left.array),
                Some(row),
                None,
                &mut pairs,
                &mut written,
                context,
                consume,
            )?;
        }
    }
    spec.flush(
        right_table,
        Some(&left.array),
        &mut pairs,
        &mut written,
        context,
        consume,
    )?;
    context.check_cancelled()?;
    Ok(written)
}

fn finish_outer(
    spec: &Spec,
    right_table: &Table,
    matched_values: &[bool],
    context: &NativeExecutionContext<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<u64> {
    if !matches!(spec.kind, Kind::Right | Kind::Full) {
        return Ok(0);
    }
    let mut pairs = Pairs::new(batch_rows, context.memory())?;
    let mut written = 0;
    for (row, &matched) in matched_values.iter().enumerate() {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        if !matched {
            push_pair_with(
                spec,
                right_table,
                None,
                None,
                Some(row),
                &mut pairs,
                &mut written,
                context,
                consume,
            )?;
        }
    }
    spec.flush(
        right_table,
        None,
        &mut pairs,
        &mut written,
        context,
        consume,
    )?;
    Ok(written)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn push_pair_with(
    spec: &Spec,
    right_table: &Table,
    left: Option<&ArrayRef>,
    left_row: Option<usize>,
    right_row: Option<usize>,
    pairs: &mut Pairs,
    written: &mut u64,
    context: &NativeExecutionContext<'_>,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    pairs.push(left_row, right_row, context)?;
    if pairs.len() == pairs.limit {
        spec.flush(right_table, left, pairs, written, context, consume)?;
    }
    Ok(())
}

impl Spec {
    /// Validation-only slots have no downstream name. Use the same visible
    /// mapping for binding, correlation and runtime filter propagation.
    pub(super) fn visible_columns(&self) -> impl Iterator<Item = (&str, Side, &str)> {
        self.fields
            .iter()
            .zip(&self.columns)
            .enumerate()
            .filter(|(index, _)| self.retains(*index))
            .map(|(_, ((output, _), (side, source)))| (output.as_str(), *side, source.as_str()))
    }

    pub(super) fn retains(&self, index: usize) -> bool {
        self.retained
            .as_ref()
            .is_none_or(|retained| retained[index])
    }

    fn keep_unpaired_left(&self, matched: bool) -> bool {
        match self.kind {
            Kind::LeftSemi => matched,
            Kind::LeftAnti | Kind::Left | Kind::Full => !matched,
            _ => false,
        }
    }

    fn short_circuit(&self) -> bool {
        matches!(self.kind, Kind::LeftSemi | Kind::LeftAnti)
    }

    fn needs_build_columns(&self) -> bool {
        self.columns.iter().any(|(side, _)| *side == Side::Right)
    }

    #[allow(clippy::too_many_arguments)] // Both join strategies share the exact payload builder.
    fn flush(
        &self,
        right_table: &Table,
        left: Option<&ArrayRef>,
        pairs: &mut Pairs,
        written: &mut u64,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if pairs.len() == 0 {
            return Ok(());
        }
        #[cfg(test)]
        let _cost = super::native_relational_join_cost::scope(
            super::native_relational_join_cost::Phase::Payload,
        );
        context.check_cancelled()?;
        let right = self
            .needs_build_columns()
            .then(|| {
                right_table.gather(
                    &pairs.right.values,
                    matches!(self.kind, Kind::Left | Kind::Full),
                    context,
                )
            })
            .transpose()?;
        self.flush_with_right(
            left,
            pairs,
            written,
            context,
            consume,
            |name, dtype, _, retained| {
                let gather = right
                    .as_ref()
                    .ok_or_else(|| failed("right gather is absent"))?;
                if retained {
                    gather.column(name, dtype, context).map(Some)
                } else {
                    gather.validate_column(name, dtype, context)?;
                    Ok(None)
                }
            },
        )
    }

    /// Resident tables and stored native orders share output ownership and null extension.
    fn flush_with_right(
        &self,
        left: Option<&ArrayRef>,
        pairs: &mut Pairs,
        written: &mut u64,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
        mut right_column: impl FnMut(&str, &DType, &[Option<usize>], bool) -> Result<Option<ArrayRef>>,
    ) -> Result<()> {
        let rows = pairs.len();
        if rows == 0 {
            return Ok(());
        }
        context.check_cancelled()?;
        let next = written
            .checked_add(rows as u64)
            .ok_or_else(|| failed("join cardinality overflow"))?;
        let left_indices = if let Some(array) = left {
            pairs.left_indices(
                array.len(),
                matches!(self.kind, Kind::Right | Kind::Full),
                context,
            )?
        } else {
            None
        };
        let mut columns = ReservedVec::new(context.memory())?;
        columns.reserve(self.fields.len())?;
        for (index, ((side, name), (_, dtype))) in self.columns.iter().zip(&self.fields).enumerate()
        {
            let retained = self.retains(index);
            let array = match side {
                Side::Left => match left {
                    Some(left) => {
                        let source = logical_field_from_native_array(left, name)?;
                        let indices = left_indices.as_ref();
                        if retained {
                            Some(probe_column(&source, indices, dtype, context)?)
                        } else {
                            super::native_payload::validate_selection(
                                &source, indices, dtype, context,
                            )?;
                            None
                        }
                    }
                    _ if super::native_payload::is_nested(dtype) => {
                        retained.then_some(super::native_payload::defaults(dtype, rows, context)?)
                    }
                    _ => retained.then_some(result_batch::build_column_with_float_policy(
                        dtype,
                        rows,
                        &context.native_session().host_allocator(),
                        context.float_policy(),
                        |_| Ok(result_batch::Value::Null),
                    )?),
                },
                Side::Right => right_column(name, dtype, &pairs.right.values, retained)?,
            };
            if let Some(array) = array {
                columns.values.push(array);
            }
        }
        let output_width = columns.values.len();
        let (columns, _ownership) = columns.into_parts();
        let array = StructArray::try_new(
            self.fields
                .iter()
                .enumerate()
                .filter_map(|(index, (name, _))| self.retains(index).then_some(name.as_str()))
                .collect::<FieldNames>(),
            columns,
            rows,
            Validity::NonNullable,
        )
        .map_err(vortex_error)?
        .into_array();
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.join_output_rows += rows as u64;
            counts.join_build_ordinal_writes += pairs.right.values.len() as u64;
            counts.join_probe_ordinal_writes += pairs.left.values.len() as u64;
            counts.join_output_cells += (rows * output_width) as u64;
            counts.join_payload_validation_only_cells +=
                (rows * (self.fields.len() - output_width)) as u64;
        });
        let _ = output_width;
        #[cfg(test)]
        super::native_relational_join_cost::output(
            rows,
            output_width,
            self.fields.len() - output_width,
        );
        #[cfg(test)]
        let downstream = super::native_relational_join_cost::scope(
            super::native_relational_join_cost::Phase::Downstream,
        );
        consume(array)?;
        #[cfg(test)]
        drop(downstream);
        context.check_cancelled()?;
        *written = next;
        pairs.left.values.clear();
        pairs.right.values.clear();
        if let Some(prefix) = &mut pairs.probe_prefix {
            *prefix = 0;
        }
        Ok(())
    }
}

/// Only the complete in-order probe mapping reaches this function without an
/// index. Rebuild the primitive around its credited value buffer so the result
/// cannot pin the parent, its statistics, or other columns. A separate validity
/// allocation, cast or fallible leaf still uses the checked copy.
fn probe_column(
    source: &ArrayRef,
    indices: Option<&ArrayRef>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    use vortex::array::arrays::{Primitive, PrimitiveArray, primitive::PrimitiveArrayExt};
    context.check_cancelled()?;
    if indices.is_none()
        && source.dtype() == dtype
        && let DType::Primitive(ptype, _) = dtype
        && ptype.is_int()
        && let Some(leaf) = source.as_opt::<Primitive>()
        && let validity @ (Validity::NonNullable | Validity::AllValid) =
            PrimitiveArrayExt::validity(&leaf)
        && let Some(buffer) = leaf.buffer_handle().as_host_opt()
        && source.len().checked_mul(ptype.byte_width()) == Some(buffer.len())
        && let Some(capacity) = crate::owned_buffers::whole_allocation(buffer, context.memory())
    {
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.join_forwarded_columns += 1;
            counts.join_forwarded_capacity += capacity;
        });
        let _ = capacity;
        return Ok(PrimitiveArray::from_byte_buffer(buffer.clone(), *ptype, validity).into_array());
    }
    take_column(source, indices, dtype, context)
}

pub(super) struct Pairs {
    left: ReservedVec<Option<usize>>,
    right: ReservedVec<Option<usize>>,
    limit: usize,
    // Some(n) is the implicit prefix 0..n of an exact membership selection.
    // A gap materializes it into left. Right ordinals are never needed there.
    probe_prefix: Option<usize>,
}
impl Pairs {
    fn new(limit: usize, memory: &LiveMemoryPool) -> Result<Self> {
        Self::for_output(limit, memory, false)
    }

    fn for_output(limit: usize, memory: &LiveMemoryPool, probe_only: bool) -> Result<Self> {
        if limit == 0 {
            return Err(failed("output batch rows must be positive"));
        }
        let mut left = ReservedVec::new(memory)?;
        let mut right = ReservedVec::new(memory)?;
        if !probe_only {
            left.reserve(limit)?;
            right.reserve(limit)?;
        }
        Ok(Self {
            left,
            right,
            limit,
            probe_prefix: probe_only.then_some(0),
        })
    }

    fn len(&self) -> usize {
        self.probe_prefix.unwrap_or(0) + self.left.values.len()
    }

    /// Prefix identity is proved by ordered membership, never by equal
    /// cardinality alone. A split output must still detach its selected rows.
    fn left_indices(
        &self,
        source_rows: usize,
        nullable: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ArrayRef>> {
        if self.probe_prefix == Some(source_rows) {
            return Ok(None);
        }
        let rows = self.len();
        let prefix = self.probe_prefix == Some(rows);
        index_array(rows, nullable, context, |row| {
            Ok(if prefix {
                Some(row)
            } else {
                self.left.values[row]
            })
        })
        .map(Some)
    }

    fn push(
        &mut self,
        left: Option<usize>,
        right: Option<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let Some(prefix) = &mut self.probe_prefix else {
            self.left.values.push(left);
            self.right.values.push(right);
            return Ok(());
        };
        if left.is_none() || right.is_some() {
            return Err(failed("invalid native probe-only join coordinates"));
        }
        if self.left.values.is_empty() && left == Some(*prefix) {
            *prefix += 1;
            return Ok(());
        }
        self.left.reserve(*prefix + 1)?;
        for row in 0..*prefix {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            self.left.values.push(Some(row));
        }
        *prefix = 0;
        self.left.values.push(left);
        Ok(())
    }
}

#[cfg(test)]
#[path = "native_relational_join_tests.rs"]
mod tests;

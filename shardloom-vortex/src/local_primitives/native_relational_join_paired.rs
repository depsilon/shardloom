//! A consumer's composite key can span both sides of this join. Use the
//! same hash in consumer order while the two row ordinals are still live.
//! A positive always travels to the ordinary downstream equality check.

use super::{
    ArrayRef, Coverage, DType, Join, Kind, NativeExecutionContext, Result, Side, Table, failed,
    logical_field_from_native_array, narrow_build, safe,
};
use crate::local_primitives::{
    native_capacity::{ReservedVec, bytes, has_headroom},
    native_relational_expression::keys,
    native_relational_index::{ProbeBloomFilter, ProbeMembership},
    native_relational_keys::{KeyColumn, KeyView},
    native_relational_probe_filter::ProbeRuntimeFilter,
};
use rustc_hash::FxHasher;
use shardloom_exec::live_memory::MemoryLease;
use std::{hash::Hasher as _, sync::Arc};

pub(in super::super) struct Keys {
    probe: usize,
    build_first: bool,
    build: ReservedVec<KeyColumn>,
    filter: Arc<ProbeMembership>,
    _credit: MemoryLease,
}

impl Join<'_> {
    pub(in crate::local_primitives) fn restrict_pairs(
        &mut self,
        filters: &[ProbeRuntimeFilter],
        checked_build: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if !self.build_finished {
            return Err(failed("join pair restriction requires a sealed build"));
        }
        if self.coverage.is_some()
            || self.spec.kind != Kind::Inner
            || self.spec.right_keys.is_empty()
            || self.spec.asof.is_some()
            || self.spec.condition.is_some()
            || self.right.rows() == 0
        {
            return Ok(());
        }
        let Some((probe, build, build_first, filter)) = filters.iter().find_map(|filter| {
            let [a, b] = &filter.probe_columns[..] else {
                return None;
            };
            let membership = filter.membership.as_ref()?;
            if !matches!(membership.as_ref(), ProbeMembership::Bloom(_)) {
                return None;
            }
            let find = |key: &str| {
                self.spec
                    .fields
                    .iter()
                    .enumerate()
                    .find_map(|(i, (name, dtype))| {
                        (name == key && self.spec.retains(i) && dtype.is_int()).then_some(i)
                    })
            };
            let (i, j) = (find(a)?, find(b)?);
            match (self.spec.columns[i].0, self.spec.columns[j].0) {
                (Side::Left, Side::Right) => Some((i, j, false, membership)),
                (Side::Right, Side::Left) => Some((j, i, true, membership)),
                _ => None,
            }
        }) else {
            return Ok(());
        };
        context.check_cancelled()?;
        // Never mask an error owed on a matched row, even on a field
        // this projection would only validate and would never emit.
        for ((side, name), (_, dtype)) in self.spec.columns.iter().zip(&self.spec.fields) {
            let valid = safe(dtype)
                || *side == Side::Right
                    && matches!(dtype, DType::Decimal(..))
                    && (checked_build || narrow_build(&self.right, name, dtype, context)?);
            if !valid {
                return Ok(());
            }
        }
        let count = self.right.batches().len();
        // The vector owns its reservation. The execution session charges
        // decoded buffers separately and leaves primitive views borrowed.
        let required = bytes::<KeyColumn>(count)?
            .saturating_add(bytes::<u64>(self.right.rows())?)
            .saturating_add(bytes::<Keys>(1)?);
        if !has_headroom(context.memory(), required) {
            return Ok(());
        }
        let Some(mut columns) = ReservedVec::try_with_capacity(context.memory(), count)? else {
            return Ok(());
        };
        for (_, batch) in self.right.batches() {
            let Some(column) = self.pair_key(&batch.array, build, context)? else {
                return Ok(());
            };
            columns.values.push(column);
        }
        // Keep the ordinary join state the same size even when this
        // optional consumer is available. Admit its owner separately.
        let Some(credit) = context.memory().try_reserve(bytes::<Keys>(1)?)? else {
            return Ok(());
        };
        self.coverage = Some(Coverage::Paired(Box::new(Keys {
            probe,
            build_first,
            build: columns,
            filter: filter.clone(),
            _credit: credit,
        })));
        Ok(())
    }

    fn pair_key(
        &self,
        input: &ArrayRef,
        index: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<KeyColumn>> {
        context.check_cancelled()?;
        let source = logical_field_from_native_array(input, &self.spec.columns[index].1)?;
        if source.len() != input.len() || source.dtype() != &self.spec.fields[index].1 {
            return Ok(None);
        }
        // This speculative read includes rows that may never match. If
        // full-column preparation cannot be used, leave validation with
        // the ordinary selected gather in its original order.
        let column = keys(&source, context).ok();
        context.check_cancelled()?;
        Ok(column)
    }

    /// Ordinal in the original projection, including validation-only fields.
    pub(in crate::local_primitives) fn paired_column(&self) -> Option<usize> {
        match &self.coverage {
            Some(Coverage::Paired(keys)) => Some(keys.probe),
            _ => None,
        }
    }

    /// Prepare one probe key per input batch, regardless of how many
    /// output pages its duplicate matches would fill.
    pub(in super::super) fn pair_column(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<KeyColumn>> {
        match self.paired_column() {
            Some(index) => self.pair_key(input, index, context),
            None => Ok(None),
        }
    }

    pub(in super::super) fn paired_probe<'a>(
        &'a self,
        probe: Option<KeyView<'a>>,
    ) -> Result<Option<Selection<'a>>> {
        let (Some(Coverage::Paired(keys)), Some(probe)) = (&self.coverage, probe) else {
            return Ok(None);
        };
        let ProbeMembership::Bloom(bloom) = keys.filter.as_ref() else {
            return Err(failed("paired join filter changed membership kind"));
        };
        Ok(Some(Selection {
            probe,
            bloom,
            table: &self.right,
            build: &keys.build.values,
            build_first: keys.build_first,
            prefix: None,
            remaining: 0,
        }))
    }
}

pub(in super::super) struct Selection<'a> {
    probe: KeyView<'a>,
    bloom: &'a ProbeBloomFilter,
    table: &'a Table,
    build: &'a [KeyColumn],
    build_first: bool,
    prefix: Option<(usize, Option<FxHasher>)>,
    remaining: usize,
}

impl Selection<'_> {
    fn hash_probe(&self, row: usize, hash: &mut FxHasher) -> Result<bool> {
        let (column, at) = self.probe.at(row)?;
        column.hash_into(at, hash)
    }

    /// Keep a continuation of the original composite hash for a run
    /// of equal probe positions. Finalized hashes cannot be combined.
    fn prefix(&mut self, row: usize) -> Result<Option<FxHasher>> {
        if let Some((previous, value)) = &self.prefix
            && *previous == row
        {
            return Ok(value.clone());
        }
        let mut hash = FxHasher::default();
        let value = self.hash_probe(row, &mut hash)?.then_some(hash);
        self.prefix = Some((row, value.clone()));
        Ok(value)
    }

    pub(in super::super) fn possible(
        &mut self,
        left: usize,
        right: Option<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        // A single probe row can have many matches but no survivors.
        // Rejected matches never pass through the output page checks.
        if self.remaining == 0 {
            context.check_cancelled()?;
            self.remaining = 1024;
        }
        self.remaining -= 1;
        let ordinal = right.ok_or_else(|| failed("inner join is missing a build ordinal"))?;
        let mut hash = if self.build_first {
            FxHasher::default()
        } else {
            let Some(prefix) = self.prefix(left)? else {
                return Ok(false);
            };
            prefix
        };
        let (segment, row) = self.table.locate(ordinal)?;
        Ok(self.build[segment].hash_into(row, &mut hash)?
            && (!self.build_first || self.hash_probe(left, &mut hash)?)
            && self.bloom.contains(hash.finish()))
    }
}

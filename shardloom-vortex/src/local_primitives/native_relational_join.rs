//! Duplicate-preserving native joins with a retained build side and bounded output.

use super::{
    logical_field_from_native_array,
    native_capacity::ReservedVec,
    native_relational_batch::{
        Batch, IndexInput, SourceRow, Table, TakeIndices, failed, take_column, take_indices,
    },
    native_relational_expression::Expression,
    native_relational_index::{JoinKeys, RowIndex, Sequence, UniqueMarks},
    native_relational_matches::{IntegerKey, ProbeRows},
    native_relational_probe_filter::BuildKeys,
    native_relational_set::{RowSet, SharedRef},
    native_row_coverage::RowCoverage,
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

#[derive(Clone)]
pub(super) struct Spec {
    pub(super) kind: Kind,
    /// The final paired key orders each partition. An optional trailing
    /// right-only key filters candidates without reordering them.
    pub(super) asof: Option<asof::Policy>,
    pub(super) left_keys: Vec<String>,
    pub(super) right_keys: Vec<String>,
    pub(super) right_key_fields: Vec<(String, DType)>,
    /// Necessary single-column predicates, still checked by the original residual.
    pub(super) domains:
        Option<std::sync::Arc<[super::native_relational_probe_filter::ProbeRuntimeFilter]>>,
    pub(super) fields: Vec<(String, DType)>,
    pub(super) columns: Vec<(Side, String)>,
    /// Prepared inputs preserve checks for every declared selected column.
    /// This mask controls only which checked payloads reach the consumer.
    pub(super) retained: Option<Vec<bool>>,
    pub(super) condition: Option<std::sync::Arc<Condition>>,
}

pub(super) struct Condition {
    pub(super) expression: Expression,
    pub(super) fields: Vec<(String, DType)>,
    pub(super) columns: Vec<(Side, String)>,
}

#[path = "native_relational_asof_join.rs"]
pub(super) mod asof;
#[path = "native_relational_join_build.rs"]
mod build;
pub(super) use build::BuildRange;
#[path = "native_relational_join_condition.rs"]
mod condition;
#[path = "native_relational_join_counts.rs"]
mod counts;
pub(super) use counts::CountTarget;
#[path = "native_relational_join_extrema.rs"]
mod extrema;
#[path = "native_relational_join_witness_ranges.rs"]
mod witness_ranges;
pub(super) use witness_ranges::{WitnessBuild, WitnessPages, WitnessRange};
#[path = "native_relational_join_integer.rs"]
mod integer;
#[path = "native_relational_join_output.rs"]
mod output;
#[path = "native_relational_join_probe.rs"]
mod probe;
use output::Coverage;
pub(super) use probe::visit_rows;
#[path = "native_relational_join_matches.rs"]
mod matches;
#[path = "native_relational_join_witnesses.rs"]
mod witnesses;
pub(super) use matches::{BuildRows, DimensionMap, MatchEvent, NullableBuild};
pub(super) use witnesses::probe_domain;
#[cfg(feature = "vortex-write")]
#[path = "native_relational_join_spill.rs"]
pub(super) mod spill;

// A join that can summarize keys owns exactly one representation. All use
// ordinary native key semantics and the same sealed source filter.
// Keep the largest variant inside the already charged join stage. A
// separate allocation would outlive the stage's size reservation.
#[allow(clippy::large_enum_variant)]
enum Summary<'a> {
    Keys(RowSet<'a>),
    Signed(witnesses::Witnesses<()>),
    Ordered(extrema::Extrema),
    Counts(counts::Counts),
}

impl<'a> Summary<'a> {
    fn bind(
        spec: &'a Spec,
        left: &[(String, DType)],
        memory: &LiveMemoryPool,
    ) -> Result<Option<Self>> {
        if !spec.short_circuit() || spec.right_keys.is_empty() {
            return Ok(None);
        }
        if spec.condition.is_some() {
            return Ok(extrema::Extrema::bind(spec, left, memory)?.map(Self::Ordered));
        }
        if spec.signed_existence(left) {
            return Ok(Some(Self::Signed(witnesses::Witnesses::new(memory)?)));
        }
        Ok(Some(Self::Keys(RowSet::with_nulls_equal(
            &spec.right_key_fields,
            &spec.right_keys,
            false,
            memory,
        )?)))
    }

    fn into_shared(self) -> Summary<'static> {
        match self {
            Self::Keys(keys) => Summary::Keys(keys.into_shared()),
            Self::Signed(keys) => Summary::Signed(keys),
            Self::Ordered(bounds) => Summary::Ordered(bounds),
            Self::Counts(counts) => Summary::Counts(counts),
        }
    }
}

enum Handoff<'a> {
    Values,
    Before(&'a Join<'a>, &'a mut Pairs),
    After(&'a [SourceRow]),
}

pub(super) struct Join<'a> {
    spec: SharedRef<'a, Spec>,
    right: Table,
    index: RowIndex,
    coverage: Option<Coverage>,
    summary: Option<Summary<'a>>,
    build_finished: bool,
    integer: integer::State,
    sequence: Option<Sequence>,
}

impl<'a> Join<'a> {
    #[cfg(test)]
    pub(super) fn new(spec: &'a Spec, memory: &LiveMemoryPool) -> Result<Self> {
        Self::bound(spec, &[], memory)
    }

    /// Binding the probe type lets the same build keep a checked integer
    /// interval instead of allocating a hash entry for every retained row.
    pub(super) fn bound(
        spec: &'a Spec,
        left: &[(String, DType)],
        memory: &LiveMemoryPool,
    ) -> Result<Self> {
        let summary = Summary::bind(spec, left, memory)?;
        Ok(Self {
            spec: SharedRef::Borrowed(spec),
            right: Table::new(memory)?,
            index: if matches!(summary, Some(Summary::Signed(_) | Summary::Ordered(_))) {
                RowIndex::for_set(memory)?
            } else {
                RowIndex::new(memory)?
            },
            coverage: spec
                .tracks_build_matches()
                .then(|| RowCoverage::new(memory).map(Coverage::Matched))
                .transpose()?,
            build_finished: false,
            summary,
            integer: integer::State::default(),
            sequence: integer::admits_sequence(spec, left).then(Sequence::default),
        })
    }

    pub(super) fn exclude_ordered(
        &mut self,
        predicate: std::sync::Arc<Expression>,
        op: shardloom_core::ComparisonOp,
        reversed: bool,
        memory: &LiveMemoryPool,
    ) -> Result<()> {
        let Some(Summary::Ordered(bounds)) = &mut self.summary else {
            return Err(failed("ordered exclusion requires ordered witnesses"));
        };
        bounds.exclude(predicate, op, reversed, memory)
    }

    pub(super) fn output_fields(&self) -> &[(String, DType)] {
        &self.spec.fields
    }

    /// These directories retain only signed keys and owned scalar values.
    /// Any other selected columns still need their normal intake proof.
    pub(super) fn summarizes_signed_keys(&self) -> bool {
        matches!(
            self.summary,
            Some(Summary::Ordered(_) | Summary::Signed(_) | Summary::Counts(_))
        )
    }

    /// Each signed witness owns its key and optional bounds. No array,
    /// child buffer, key view or selection escapes this callback. Extra
    /// fields can still owe validation at the stream boundary.
    pub(super) fn consumes_signed_build(&self, fields: &[(String, DType)]) -> bool {
        matches!(self.summary, Some(Summary::Ordered(_) | Summary::Signed(_)))
            && fields.iter().all(|(_, dtype)| witnesses::signed(dtype))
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
        if let Some(summary) = &mut self.summary {
            if batch_rows == 0 {
                return Err(failed("set output batch rows must be positive"));
            }
            let retained = match summary {
                Summary::Ordered(bounds) => {
                    return bounds.build(&self.spec, &mut self.index, array, context);
                }
                Summary::Signed(keys) => {
                    keys.build(&self.spec.right_keys, &mut self.index, array, context)?
                }
                Summary::Counts(counts) => {
                    counts.build(&self.spec, &mut self.index, array, context)?
                }
                Summary::Keys(keys) => keys.insert_batch(array, None, context, batch_rows, None)?,
            };
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.join_retained_right_rows += retained;
            });
            let _ = retained;
            return context.check_cancelled();
        }
        let rows = self.hold_build(array, context)?;
        self.index_retained(rows.clone(), context, |prefix, right| {
            let (batch, _) = right.locate_batch(rows.start)?;
            prefix.extend(batch, rows.start, rows.end, context)
        })
    }

    /// Retain the original, credited record before choosing whether the
    /// consumer needs every position or only its key's multiplicity.
    pub(in crate::local_primitives) fn hold_build(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<std::ops::Range<usize>> {
        context.check_cancelled()?;
        let array = super::native_local_selection::narrow_slices(array, context)?;
        let batch = Batch::new(array, &self.spec.right_keys, context)?;
        self.build_positions(batch.array.len())?;
        self.right.push(batch)
    }

    fn hash_from(&mut self, mut start: usize, context: &NativeExecutionContext<'_>) -> Result<()> {
        while start < self.right.rows() {
            context.check_cancelled()?;
            let (batch, offset) = self.right.locate_batch(start)?;
            debug_assert_eq!(offset, 0);
            let end = start + batch.array.len();
            if start == 0 && self.spec.right_keys.len() == 1 {
                self.index
                    .admit_build_slots(batch.key(0)?, context.cancellation())?;
            }
            let keys = if self.index.has_build_slots() {
                IntegerKey::bind(batch)?
            } else {
                None
            };
            #[cfg(all(test, debug_assertions))]
            let mut hashed = 0;
            for row in start..end {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let local = row - start;
                let key = keys.as_ref().and_then(|keys| keys.value(local));
                if let Some(key) = key
                    && let Some(position) = self.index.build_entry(key)
                {
                    self.index
                        .append_duplicate(position, row, context.cancellation())?;
                    continue;
                }
                #[cfg(all(test, debug_assertions))]
                {
                    hashed += 1;
                }
                if let Some(hash) = batch.hash(local, false)? {
                    let position = self
                        .index
                        .insert(hash, row, context.cancellation(), |old| {
                            if old >= start {
                                batch.equal(local, batch, old - start, false)
                            } else {
                                let (old_batch, old_local) = self.right.locate_batch(old)?;
                                batch.equal(local, old_batch, old_local, false)
                            }
                        })?;
                    if let Some(key) = key {
                        self.index.remember_build_entry(key, position);
                    }
                }
            }
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.join_build_hash_rows += hashed;
            });
            start = end;
        }
        context.check_cancelled()
    }

    /// Only ownership changes at a range boundary. The completed index,
    /// payload, match state and admitted condition remain the same objects.
    pub(super) fn into_shared(
        mut self,
        left_fields: &[(String, DType)],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Join<'static>> {
        self.finish_build(Some(left_fields), context)?;
        if self.spec.condition.is_none() {
            self.integer.prepare_from_fields(
                &self.spec,
                &self.right,
                &self.index,
                left_fields,
                context,
            )?;
        }
        let spec = match self.spec {
            SharedRef::Borrowed(spec) => std::sync::Arc::new(spec.clone()),
            SharedRef::Shared(spec) => spec,
        };
        Ok(Join {
            spec: SharedRef::Shared(spec),
            right: self.right,
            index: self.index,
            coverage: self.coverage,
            summary: self.summary.map(Summary::into_shared),
            integer: self.integer,
            sequence: None,
            build_finished: true,
        })
    }

    pub(super) fn finish_build(
        &mut self,
        left_fields: Option<&[(String, DType)]>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.seal_build(left_fields, None, context)
    }

    fn seal_build(
        &mut self,
        left_fields: Option<&[(String, DType)]>,
        pages: Option<ReservedVec<UniqueMarks>>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        if self.build_finished {
            return Ok(());
        }
        if let Some(summary) = &mut self.summary {
            match summary {
                Summary::Ordered(bounds) => {
                    let keys = bounds.finish(&mut self.index, pages, context)?;
                    self.index.seal_join(keys, context.cancellation())?;
                }
                Summary::Signed(keys) => {
                    keys.seal(&mut self.index, pages, context)?;
                    self.integer.reuse_membership(&self.index);
                }
                Summary::Counts(counts) => {
                    let keys = counts.keys.finish(&mut self.index, pages, context)?;
                    self.index.seal_join(keys, context.cancellation())?;
                }
                Summary::Keys(membership) => {
                    // Summary joins retain just one representative per distinct key.
                    // Prove the order on that compact index, never on the original input.
                    let order = integer::checked_ordinals(
                        &self.spec,
                        membership.table(),
                        membership.index()?,
                        left_fields,
                        context,
                    )?;
                    membership.seal_join(order, context)?;
                    self.integer.reuse_membership(membership.index()?);
                }
            }
        } else if !self.spec.right_keys.is_empty() {
            let ordered = match (&self.sequence, left_fields) {
                (Some(sequence), Some(fields)) if integer::admits_sequence(&self.spec, fields) => {
                    sequence.completed(&self.right, context)?
                }
                _ => None,
            };
            let keys = if let Some(keys) = ordered {
                keys
            } else {
                if self.sequence.take().is_some() {
                    self.hash_from(0, context)?;
                }
                JoinKeys::Rows(integer::checked_ordinals(
                    &self.spec,
                    &self.right,
                    &self.index,
                    left_fields,
                    context,
                )?)
            };
            self.index.seal_join(keys, context.cancellation())?;
            self.sequence = None;
        }
        self.build_finished = true;
        Ok(())
    }

    /// Only a completed retained build owns every projected value. A
    /// multiplicity-only summary cannot prove another column's domain.
    pub(super) fn projected_filter(
        &self,
        column: &str,
        target: &str,
        target_rows: Option<u64>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<super::native_relational_probe_filter::ProbeRuntimeFilter>> {
        if !self.build_finished || self.summary.is_some() || self.spec.kind != Kind::Inner {
            return Ok(None);
        }
        super::native_relational_probe_filter::projected_membership(
            &self.right,
            column,
            target,
            target_rows,
            context,
        )
    }

    pub(super) fn probe_runtime_filters(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Vec<super::native_relational_probe_filter::ProbeRuntimeFilter>> {
        self.probe_filters_for(self.spec.left_keys.iter(), true, context)
    }

    /// Use the consumer's bound input names in key order. An output alias
    /// or an unused membership representation cannot change the probe.
    pub(super) fn probe_filters_for<'k>(
        &self,
        keys: impl ExactSizeIterator<Item = &'k String>,
        need_membership: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Vec<super::native_relational_probe_filter::ProbeRuntimeFilter>> {
        if !self.build_finished {
            return Err(failed("probe filters require a completed join build"));
        }
        if keys.len() != self.spec.left_keys.len() {
            return Err(failed("probe filter key count differs from the bound join"));
        }
        let (table, index): (&dyn BuildKeys, _) = match &self.summary {
            Some(Summary::Keys(keys)) => (keys.table(), keys.index()?),
            Some(Summary::Ordered(bounds)) => (bounds.keys(), &self.index),
            Some(Summary::Signed(keys)) => (keys, &self.index),
            Some(Summary::Counts(counts)) => (&counts.keys, &self.index),
            None => (&self.right, &self.index),
        };
        super::native_relational_probe_filter::build_probe_filters(
            self.spec.kind,
            self.spec.asof.is_some(),
            keys,
            need_membership,
            table,
            index,
            context,
        )
    }

    pub(super) fn join_work(&self) -> Result<shardloom_core::native_join_work::NativeJoinWork> {
        match &self.summary {
            Some(Summary::Keys(keys)) => keys.join_work(),
            _ => self.index.join_work(),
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
        self.finish_build(None, context)?;
        let left = Batch::new(array, &self.spec.left_keys, context)?;
        // Serial execution can use the actual first probe representation.
        if self.spec.condition.is_none() {
            self.integer
                .prepare_once(&self.spec, &self.right, &self.index, &left, context)?;
        }
        self.probe(&left, context, batch_rows, Handoff::Values, consume)
    }

    pub(super) fn consume_shared(
        &self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<u64> {
        if !self.build_finished || batch_rows == 0 {
            return Err(failed(
                "shared join requires a sealed build and positive batch rows",
            ));
        }
        let left = Batch::new(array, &self.spec.left_keys, context)?;
        self.probe(&left, context, batch_rows, Handoff::Values, consume)
    }

    /// Only lend positions from this exact sealed parent. A page from a
    /// different generation with the same shape must still probe by value.
    fn can_supply_prefix(&self, next: &Join<'_>) -> bool {
        next.index.suffixes().is_some_and(|suffixes| {
            self.lends_unrestricted_positions()
                && self.spec.unique_inner(&self.index)
                && self.index.runs().is_some_and(|runs| suffixes.follows(runs))
        })
    }

    /// The caller checked that no projection or filter separates the
    /// stages. A decline returns the complete input before any work.
    pub(super) fn try_adjacent(
        &self,
        next: &Join<'_>,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<Option<ArrayRef>> {
        if !self.can_supply_prefix(next) || batch_rows == 0 {
            return Ok(Some(array));
        }
        // For a membership-only parent the second row buffer is optional.
        // Reserve both together or let the normal probe elide coordinates.
        let Some(mut pairs) = Pairs::try_adjacent(batch_rows.min(array.len()), context.memory())?
        else {
            return Ok(Some(array));
        };
        let left = Batch::new(array, &self.spec.left_keys, context)?;
        self.probe(
            &left,
            context,
            batch_rows,
            Handoff::Before(next, &mut pairs),
            consume,
        )?;
        Ok(None)
    }

    fn lookup(
        &self,
        left: &impl ProbeRows,
        row: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<usize>> {
        let Some(hash) = left.hash(row, false)? else {
            return Ok(None);
        };
        let equal = |right| {
            let (batch, local) = self.right.locate_batch(right)?;
            left.equal_batch(row, batch, local, false)
        };
        // If a batch changes physical type the signed slice cannot bind.
        // Use the ordinary key owner's exact conversion and equality proof.
        let interval = self.index.consecutive();
        let runs = self.index.runs();
        if interval.is_some() || runs.is_some() {
            context.check_cancelled()?;
            let (key, local) = left.first_key()?.at(row)?;
            let Some(value) = key.exact_i64(local)? else {
                return Ok(None);
            };
            let found = if let Some(runs) = runs {
                runs.entry(value).map(|entry| (entry, runs.first(entry)))
            } else {
                interval
                    .and_then(|order| order.entry(value))
                    .map(|entry| (entry, entry))
            };
            let Some((entry, first)) = found else {
                return Ok(None);
            };
            return Ok(equal(first)?.then_some(entry));
        }
        self.index
            .find_in_batch(hash, context.cancellation(), equal)
    }

    // Mark only accepted pairs, including residual ON. Both consumers
    // share this bitmap and the same final unmatched-build traversal.
    fn mark_accepted(&self, right: Option<usize>) {
        if let (Some(Coverage::Matched(matched)), Some(right)) = (&self.coverage, right) {
            matched.mark(right);
        }
    }

    fn probe(
        &self,
        left: &Batch,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        handoff: Handoff<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<u64> {
        if self.counts().is_some() {
            return Err(failed("summarized join cannot emit individual matches"));
        }
        let integer = self.integer.probe(left)?;
        let probe_only = integer.is_some()
            && self.spec.unique_inner(&self.index)
            && !self.spec.needs_build_columns();
        let mut owned;
        let (pairs, next, coordinates) = match handoff {
            Handoff::Before(next, pairs) => (pairs, Some(next), probe::Coordinates::Rows),
            Handoff::After(rows) => {
                owned = Pairs::new(batch_rows, context.memory())?;
                (&mut owned, None, probe::Coordinates::Parent(rows))
            }
            Handoff::Values => {
                owned = Pairs::for_output(batch_rows, context.memory(), probe_only)?;
                (
                    &mut owned,
                    None,
                    probe::Coordinates::from_probe_only(probe_only),
                )
            }
        };
        let mut deliver = |array, positions: &[SourceRow]| {
            if let Some(next) = next {
                let page = Batch::new(array, &next.spec.left_keys, context)?;
                next.probe(
                    &page,
                    context,
                    batch_rows,
                    Handoff::After(positions),
                    consume,
                )
                .map(|_| ())
            } else {
                consume(array)
            }
        };
        let mut written = 0;
        let mut selection = self.paired_probe(&left.array, context)?;
        let mut emit = |row, right| {
            if let Some(filter) = &mut selection {
                if !filter.possible(row, right, context)? {
                    #[cfg(all(test, debug_assertions))]
                    super::native_relational_observation::record(|counts| {
                        counts.join_output_rejections += 1;
                    });
                    return Ok(());
                }
            } else {
                self.mark_accepted(right);
            }
            pairs.push(Some(row), right, context)?;
            if pairs.len() == pairs.limit {
                self.select_output(&left.array, pairs, context)?;
                self.spec.flush_page(
                    &self.right,
                    Some(&left.array),
                    pairs,
                    &mut written,
                    context,
                    &mut deliver,
                )?;
            }
            Ok(())
        };
        if let Some(Summary::Ordered(extrema)) = &self.summary {
            extrema.probe(&self.spec, &self.index, left, context, &mut emit)?;
        } else if self.spec.condition.is_some() {
            self.consume_condition(left, context, batch_rows, &mut emit)?;
        } else {
            self.consume_equijoin(
                left,
                0..left.array.len(),
                context,
                integer.as_ref(),
                coordinates,
                &mut |event| event.pairs(&mut emit),
            )?;
        }
        self.select_output(&left.array, pairs, context)?;
        self.spec.flush_page(
            &self.right,
            Some(&left.array),
            pairs,
            &mut written,
            context,
            &mut deliver,
        )?;
        context.check_cancelled()?;
        Ok(written)
    }

    pub(super) fn finish(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<u64> {
        let Some(Coverage::Matched(matched)) = &self.coverage else {
            return Ok(0);
        };
        let mut pairs = Pairs::new(batch_rows, context.memory())?;
        let mut written = 0;
        matched.for_each_unmatched(self.right.rows(), context, |row| {
            pairs.push(None, Some(row), context)?;
            if pairs.len() == pairs.limit {
                self.spec.flush(
                    &self.right,
                    None,
                    &mut pairs,
                    &mut written,
                    context,
                    consume,
                )?;
            }
            Ok(())
        })?;
        self.spec.flush(
            &self.right,
            None,
            &mut pairs,
            &mut written,
            context,
            consume,
        )?;
        Ok(written)
    }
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

    pub(super) fn null_extends_build(&self) -> bool {
        matches!(self.kind, Kind::Left | Kind::Full)
    }

    fn tracks_build_matches(&self) -> bool {
        matches!(self.kind, Kind::Right | Kind::Full)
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

    pub(super) fn needs_build_columns(&self) -> bool {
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
        self.flush_page(
            right_table,
            left,
            pairs,
            written,
            context,
            &mut |array, _| consume(array),
        )
    }

    fn flush_page(
        &self,
        right_table: &Table,
        left: Option<&ArrayRef>,
        pairs: &mut Pairs,
        written: &mut u64,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef, &[SourceRow]) -> Result<()>,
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
            .then(|| right_table.gather(&pairs.right.values, self.null_extends_build(), context))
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
                    gather
                        .build_column(name, dtype, &self.right_keys, context)
                        .map(Some)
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
        consume: &mut dyn FnMut(ArrayRef, &[SourceRow]) -> Result<()>,
        mut right_column: impl FnMut(&str, &DType, &[SourceRow], bool) -> Result<Option<ArrayRef>>,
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
                        let indices = IndexInput::optional(left_indices.as_ref());
                        if retained {
                            Some(probe_column(&source, indices, dtype, context)?)
                        } else {
                            super::native_payload::validate_selection(
                                &source, indices, dtype, context,
                            )?;
                            None
                        }
                    }
                    // A synthetic null on the missing side has no source
                    // value to validate and no owner if it is discarded.
                    None if !retained => None,
                    None if super::native_payload::is_nested(dtype) => {
                        Some(super::native_payload::defaults(dtype, rows, context)?)
                    }
                    None => Some(result_batch::build_column_with_float_policy(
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
        consume(array, &pairs.right.values)?;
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

/// Only the complete in-order probe mapping arrives without indices.
fn probe_column(
    source: &ArrayRef,
    indices: IndexInput<'_>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    context.check_cancelled()?;
    if indices.array(source.len())?.is_none()
        && let Some((column, capacity)) =
            super::native_payload::whole_integer(source, dtype, context, None)
    {
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.join_forwarded_columns += 1;
            counts.join_forwarded_capacity += capacity;
        });
        let _ = capacity;
        return Ok(column);
    }
    take_column(source, indices, dtype, context)
}

pub(super) struct Pairs {
    left: ReservedVec<SourceRow>,
    right: ReservedVec<SourceRow>,
    limit: usize,
    // Some(n) is the implicit prefix 0..n of an exact membership selection.
    // A gap materializes it into left. Right ordinals are never needed there.
    probe_prefix: Option<usize>,
}
impl Pairs {
    fn new(limit: usize, memory: &LiveMemoryPool) -> Result<Self> {
        Self::for_output(limit, memory, false)
    }

    fn try_adjacent(limit: usize, memory: &LiveMemoryPool) -> Result<Option<Self>> {
        if limit == 0 {
            return Ok(None);
        }
        let bytes = super::native_capacity::bytes::<[SourceRow; 2]>(limit)?;
        if !super::native_capacity::has_headroom(memory, bytes) {
            return Ok(None);
        }
        let Some(mut grant) = memory.try_reserve(bytes)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            limit,
            left: ReservedVec::from_admitted(grant.split(bytes / 2)?, limit)?,
            right: ReservedVec::from_admitted(grant, limit)?,
            probe_prefix: None,
        }))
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
    ) -> Result<Option<TakeIndices>> {
        if self.probe_prefix == Some(source_rows) {
            return Ok(None);
        }
        let rows = self.len();
        let prefix = self.probe_prefix == Some(rows);
        take_indices(source_rows, rows, nullable, context, |row| {
            Ok(if prefix {
                Some(row)
            } else {
                self.left.values[row].get()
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
            let left = SourceRow::new(left)?;
            let right = SourceRow::new(right)?;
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
            self.left.values.push(SourceRow::new(Some(row))?);
        }
        *prefix = 0;
        self.left.values.push(SourceRow::new(left)?);
        Ok(())
    }
}

#[cfg(test)]
#[path = "native_relational_join_tests.rs"]
mod tests;

//! Completed key bounds, exact signed intervals, and Bloom filters for probe scans.

use super::{
    native_capacity::ReservedVec,
    native_relational_batch::{Batch, Table},
    native_relational_index::{Ordinals, ProbeBloomFilter, ProbeMembership, RowIndex, Suffixes},
    native_relational_keys::{Cell, KeyView},
    native_relational_matches::IntegerKey,
    vortex_error,
};
use crate::relational_query::VortexRelationalJoinKind as Kind;
use crate::resident_session::NativeExecutionContext;
use shardloom_core::{ColumnRef, ComparisonOp, PredicateExpr, Result, StatValue};
use std::sync::Arc;
use vortex::{
    array::{
        ArrayRef,
        dtype::{DType, PType},
    },
    buffer::{BitBuffer, BitBufferMutView, BitBufferView},
    mask::{AllOr, Mask},
};

pub(crate) fn is_infallible_key_dtype(dtype: &DType) -> bool {
    // Equality and hashing can use the text bytes directly.
    matches!(dtype, DType::Utf8(_)) || is_infallible_payload_dtype(dtype)
}

/// A later filter or footer shortcut must preserve validation performed
/// by an earlier operator. A text declaration cannot prove UTF-8 validity.
pub(crate) fn is_infallible_payload_dtype(dtype: &DType) -> bool {
    matches!(
        dtype,
        DType::Bool(_)
            | DType::Binary(_)
            | DType::Primitive(
                PType::I8
                    | PType::I16
                    | PType::I32
                    | PType::I64
                    | PType::U8
                    | PType::U16
                    | PType::U32
                    | PType::U64,
                _
            )
    )
}

const IN_LIST_LIMIT: usize = 64;
const MAX_UTF8_IN_LIST_BYTES: usize = 128;

#[derive(Clone)]
pub(crate) struct ProbeRuntimeFilter {
    pub(crate) probe_columns: Vec<String>,
    pub(crate) empty_build: bool,
    pub(crate) key_predicate: Option<PredicateExpr>,
    pub(crate) membership: Option<Arc<ProbeMembership>>,
}

impl ProbeRuntimeFilter {
    /// Limit a second build to narrow predicates or sealed ordered keys
    /// occupying at most a quarter of their span. Density is a cost hint.
    /// The shared index decides membership and the join still checks matches.
    pub(crate) fn selective_for_build(&self) -> bool {
        if self.empty_build {
            return true;
        }
        if let Some(ProbeMembership::Runs(runs)) = self.membership.as_deref() {
            let (lo, hi) = runs.bounds();
            if (runs.len() as u128) * 4 <= u128::from(lo.abs_diff(hi)) + 1 {
                return true;
            }
        }
        match &self.key_predicate {
            Some(
                PredicateExpr::Compare {
                    op: ComparisonOp::Eq,
                    ..
                }
                | PredicateExpr::InList { negated: false, .. },
            ) => true,
            Some(PredicateExpr::And(terms)) => match terms.as_slice() {
                [_, _, PredicateExpr::InList { negated: false, .. }] => true,
                [
                    PredicateExpr::Compare {
                        op: ComparisonOp::GtEq,
                        value: StatValue::Int64(lo),
                        ..
                    },
                    PredicateExpr::Compare {
                        op: ComparisonOp::LtEq,
                        value: StatValue::Int64(hi),
                        ..
                    },
                ] => lo.abs_diff(*hi) < IN_LIST_LIMIT as u64,
                _ => false,
            },
            _ => false,
        }
    }

    pub(crate) fn admitted_membership(&self, dtype: &DType) -> Option<&ProbeMembership> {
        let membership = self.membership.as_deref()?;
        let fields = dtype.as_struct_fields_opt()?;
        let field = |name: &String| fields.try_field(name).ok().flatten();
        let admitted = match membership {
            ProbeMembership::Suffixes(_) => {
                self.probe_columns.len() == 2
                    && self
                        .probe_columns
                        .iter()
                        .all(|name| matches!(field(name), Some(DType::Primitive(PType::I64, _))))
            }
            ProbeMembership::Bloom(_) => {
                !self.probe_columns.is_empty()
                    && self.probe_columns.iter().all(|name| {
                        field(name).is_some_and(|column| is_infallible_key_dtype(&column))
                    })
            }
            ProbeMembership::Ordinals(_)
            | ProbeMembership::Runs(_)
            | ProbeMembership::Covered { .. } => {
                matches!(self.probe_columns.as_slice(), [name] if matches!(field(name), Some(DType::Primitive(PType::I64, _))))
            }
        };
        admitted.then_some(membership)
    }

    pub(crate) fn remap(&self, mut map: impl FnMut(&str) -> Option<String>) -> Option<Self> {
        let columns = self
            .probe_columns
            .iter()
            .map(|column| map(column))
            .collect::<Option<_>>()?;
        Some(self.with_columns(columns))
    }

    /// The predicate and the membership filter refer to the same ordered keys.
    /// Reuse the resolved names, including repeated bounds on a single key.
    pub(crate) fn with_columns(&self, probe_columns: Vec<String>) -> Self {
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| counts.source_probe_remaps += 1);
        debug_assert_eq!(self.probe_columns.len(), probe_columns.len());
        let key_predicate = self.key_predicate.as_ref().and_then(|predicate| {
            remap_predicate(predicate, &mut |name| {
                self.probe_columns
                    .iter()
                    .position(|key| key == name)
                    .map(|index| probe_columns[index].clone())
            })
        });
        Self {
            probe_columns,
            empty_build: self.empty_build,
            key_predicate,
            membership: self.membership.clone(),
        }
    }
}

/// Only a sealed, gapless build can turn a range into an exact membership
/// test. Require the predicate actually submitted for this physical key.
/// A prior selection, a file overlap estimate or a Bloom filter is not proof.
pub(crate) fn exact_probe_interval<'a>(
    probes: &'a [ProbeRuntimeFilter],
    applied: Option<&PredicateExpr>,
    dtype: &DType,
) -> Option<(&'a str, i64, i64)> {
    let [probe] = probes else { return None };
    if probe.empty_build || dtype.is_nullable() || probe.key_predicate.as_ref() != applied {
        return None;
    }
    let ProbeMembership::Ordinals(order) = probe.admitted_membership(dtype)? else {
        return None;
    };
    let key = probe.probe_columns.first()?.as_str();
    let (lo, hi) = order.bounds();
    let PredicateExpr::And(bounds) = applied? else {
        return None;
    };
    let matches_bound = |term: &PredicateExpr, expected, endpoint| {
        matches!(term, PredicateExpr::Compare { column, op, value: StatValue::Int64(value) }
            if column.as_str() == key && *op == expected && *value == endpoint)
    };
    matches!(bounds.as_slice(), [lower, upper]
        if matches_bound(lower, ComparisonOp::GtEq, lo)
            && matches_bound(upper, ComparisonOp::LtEq, hi))
    .then_some((key, lo, hi))
}

/// Provide one validated representative per entry in the sealed index.
/// Nested keys cannot supply scalar source bounds.
pub(super) trait BuildKeys {
    fn representative(&self, row: usize) -> Result<Option<(Cell, bool)>>;
}

impl BuildKeys for Table {
    fn representative(&self, row: usize) -> Result<Option<(Cell, bool)>> {
        let (column, local) = self.key(row, 0)?;
        if column.is_nested() {
            return Ok(None);
        }
        Ok(Some((
            column.raw_cell(local)?,
            column.prefers_unsigned_predicate(),
        )))
    }
}

/// Borrow a second signed field from the sealed table. The endpoints are
/// only an allocation proposal. Validate every non-null key against that
/// proposal before publishing any bit, even across batch boundaries.
pub(super) fn projected_membership(
    table: &Table,
    column: &str,
    target: &str,
    target_rows: Option<u64>,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ProbeRuntimeFilter>> {
    use super::native_relational_index::integer::MIN_KEYS;
    let rows = table.rows();
    if rows < MIN_KEYS || target_rows.is_some_and(|n| rows as u64 > n / 4) {
        return Ok(None);
    }
    context.check_cancelled()?;
    // A temporary signed view can need a decoded page and validity.
    // Check the largest page before even binding the two endpoints.
    let page = table
        .batches()
        .map(|(_, batch)| batch.array.len())
        .max()
        .unwrap_or(0);
    let scratch = (page as u64)
        .saturating_mul(16)
        .saturating_add(size_of::<super::native_relational_keys::KeyColumn>() as u64);
    if !crate::owned_buffers::has_headroom(context.memory(), scratch) {
        return Ok(None);
    }
    let names = [column.to_owned()];
    let bind = |batch: &Batch| Batch::for_ordering(batch.array.clone(), &names, context);
    let endpoint = |row| -> Result<Option<i64>> {
        let (batch, offset) = table.locate_batch(row)?;
        let view = bind(batch)?;
        Ok(IntegerKey::bind(&view)?.and_then(|key| key.value(offset)))
    };
    let (Some(first), Some(last)) = (endpoint(0)?, endpoint(rows - 1)?) else {
        return Ok(None);
    };
    let Some(span) = usize::try_from(first.abs_diff(last))
        .ok()
        .and_then(|n| n.checked_add(1))
    else {
        return Ok(None);
    };
    // Reject dense populations. Never spend more than four signed key
    // widths per row or break into the normal working-set reservation.
    let bytes = span.div_ceil(8);
    if rows > span / 4
        || bytes > rows.saturating_mul(4 * size_of::<i64>())
        || !crate::owned_buffers::has_headroom(
            context.memory(),
            scratch.saturating_add(bytes as u64),
        )
    {
        return Ok(None);
    }
    let Some(range) = Ordinals::spanning(first, last, span) else {
        return Ok(None);
    };
    let Some(mut storage) = ReservedVec::try_with_capacity(context.memory(), bytes)? else {
        return Ok(None);
    };
    storage.values.resize(bytes, 0u8);
    let mut bits = BitBufferMutView::new(&mut storage.values, span);
    for (_, batch) in table.batches() {
        context.check_cancelled()?;
        let view = bind(batch)?;
        let Some(keys) = IntegerKey::bind(&view)? else {
            return Ok(None);
        };
        for row in 0..batch.array.len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if let Some(value) = keys.value(row) {
                let Some(bit) = range.entry(value) else {
                    return Ok(None);
                };
                bits.set(bit);
            }
        }
    }
    let (bytes, lease) = storage.into_parts();
    let owner = crate::owned_buffers::retain_credit(bytes.into(), lease);
    Ok(Some(ProbeRuntimeFilter {
        probe_columns: vec![target.to_owned()],
        empty_build: false,
        key_predicate: None,
        membership: Some(Arc::new(ProbeMembership::Covered {
            range,
            bits: BitBuffer::new(owner, span),
        })),
    }))
}

pub(super) fn build_probe_filters<'a>(
    kind: Kind,
    has_asof: bool,
    keys: impl ExactSizeIterator<Item = &'a String>,
    need_membership: bool,
    table: &dyn BuildKeys,
    index: &RowIndex,
    context: &NativeExecutionContext<'_>,
) -> Result<Vec<ProbeRuntimeFilter>> {
    let width = keys.len();
    if !matches!(kind, Kind::Inner | Kind::LeftSemi | Kind::Right) || has_asof || width == 0 {
        return Ok(Vec::new());
    }
    context.check_cancelled()?;
    // Ordinary joins and membership joins both index with nulls_equal=false.
    // A retained table may contain NULL rows that never entered this index.
    if index.unique_rows() == 0 {
        return Ok(vec![ProbeRuntimeFilter {
            probe_columns: keys.cloned().collect(),
            empty_build: true,
            key_predicate: None,
            membership: None,
        }]);
    }
    if width > 1 && !need_membership {
        return Ok(Vec::new());
    }
    let probe_columns: Vec<_> = keys.cloned().collect();
    let key_predicate = if width == 1 {
        SingleKeySummary::for_index(index, table, context)?.into_predicate(&probe_columns[0])?
    } else {
        None
    };
    let membership = if need_membership {
        index.source_membership(context.cancellation())?
    } else {
        None
    };
    if key_predicate.is_none() && membership.is_none() {
        return Ok(Vec::new());
    }
    Ok(vec![ProbeRuntimeFilter {
        probe_columns,
        empty_build: false,
        key_predicate,
        membership,
    }])
}

/// A batch carries the work its producer performed. The reader and the
/// delivery boundary share this evidence across every input format.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SourceFilterSatisfaction {
    pub(crate) mandatory_predicate_satisfied: bool,
    pub(crate) probe_filters_satisfied: bool,
}

/// Resolve a key domain once for this batch. A reader that lost the signed
/// representation leaves the filter pending for exact join evaluation.
enum ProbeTest<'a> {
    Hash(&'a Batch, &'a ProbeBloomFilter),
    Signed(IntegerKey<'a>, &'a ProbeMembership),
    Pair(IntegerKey<'a>, IntegerKey<'a>, &'a Suffixes),
}

impl<'a> ProbeTest<'a> {
    fn bind(batch: &'a Batch, membership: &'a ProbeMembership) -> Result<Option<Self>> {
        Ok(match membership {
            ProbeMembership::Bloom(bloom) => Some(Self::Hash(batch, bloom)),
            ProbeMembership::Suffixes(index) => {
                let signed =
                    |i| IntegerKey::from_view(KeyView::Direct(batch.key(i)?), batch.array.len());
                signed(0)?
                    .zip(signed(1)?)
                    .map(|(a, b)| Self::Pair(a, b, index))
            }
            ProbeMembership::Ordinals(_)
            | ProbeMembership::Runs(_)
            | ProbeMembership::Covered { .. } => {
                IntegerKey::bind(batch)?.map(|key| Self::Signed(key, membership))
            }
        })
    }

    fn possible(&self, row: usize) -> Result<bool> {
        match self {
            Self::Hash(batch, bloom) => Ok(batch
                .hash(row, false)?
                .is_some_and(|hash| bloom.contains(hash))),
            Self::Pair(first, second, index) => Ok(first
                .value(row)
                .zip(second.value(row))
                .is_some_and(|(a, b)| index.contains_pair(a, b))),
            Self::Signed(key, membership) => {
                Ok(key.value(row).is_some_and(|value| match membership {
                    ProbeMembership::Ordinals(order) => order.entry(value).is_some(),
                    ProbeMembership::Runs(runs) => runs.contains(value),
                    ProbeMembership::Covered { range, bits } => {
                        range.entry(value).is_some_and(|i| bits.value(i))
                    }
                    ProbeMembership::Bloom(_) | ProbeMembership::Suffixes(_) => {
                        unreachable!("single-column signed membership requires ordered keys")
                    }
                }))
            }
        }
    }
}

pub(crate) enum ProbeSelection {
    Complete(Mask),
    Pending(Mask),
}

impl ProbeSelection {
    pub(crate) fn into_mask(self) -> Mask {
        match self {
            Self::Complete(mask) | Self::Pending(mask) => mask,
        }
    }
}

/// Keep the previous predicate intact on a decline. Charge a packed bitmap
/// only on the first rejected row and transfer that lease to the native mask.
fn copy_selection(
    prior: &Mask,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ReservedVec<u8>>> {
    let bytes = prior.len().div_ceil(8);
    let Some(mut selected) = ReservedVec::try_with_capacity(context.memory(), bytes)? else {
        return Ok(None);
    };
    selected
        .values
        .resize(bytes, if prior.all_true() { u8::MAX } else { 0 });
    if let AllOr::Some(bits) = prior.bit_buffer() {
        let mut selection = BitBufferMutView::new(&mut selected.values, prior.len());
        for row in bits.set_indices() {
            selection.set(row);
        }
    }
    Ok(Some(selected))
}

pub(crate) fn apply_membership_mask(
    array: &ArrayRef,
    filters: &[ProbeRuntimeFilter],
    prior: Option<Mask>,
    context: &NativeExecutionContext<'_>,
) -> Result<ProbeSelection> {
    let len = array.len();
    let prior = prior.unwrap_or_else(|| Mask::new_true(len));
    if prior.len() != len {
        return Err(super::native_relational_batch::failed(
            "probe selection changed its input extent",
        ));
    }
    if filters.is_empty() || len == 0 || prior.all_false() {
        return Ok(ProbeSelection::Complete(prior));
    }
    let capacity = context.memory().snapshot();
    let available = capacity.limit_bytes.saturating_sub(capacity.reserved_bytes);
    if (len as u64).saturating_mul(64) > available / 4 {
        return Ok(ProbeSelection::Pending(prior));
    }
    let mut selected: Option<ReservedVec<u8>> = None;
    let mut complete = true;
    let mut live = prior.true_count();
    for filter in filters {
        let Some(membership) = filter.admitted_membership(array.dtype()) else {
            complete = false;
            continue;
        };
        // Validate the full domain as before, but a preceding selection
        // makes hashes of rejected text and binary keys unnecessary.
        let batch = if live == len && matches!(membership, ProbeMembership::Bloom(_)) {
            Batch::new(array.clone(), &filter.probe_columns, context)?
        } else {
            Batch::for_membership(array.clone(), &filter.probe_columns, context)?
        };
        let Some(test) = ProbeTest::bind(&batch, membership)? else {
            complete = false;
            continue;
        };
        #[cfg(all(test, debug_assertions))]
        if matches!(test, ProbeTest::Signed(..) | ProbeTest::Pair(..)) {
            super::native_relational_observation::record(|counts| {
                counts.source_ordinal_membership_rows += len as u64;
            });
        }
        for row in 0..len {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let active = selected.as_ref().map_or_else(
                || prior.value(row),
                |bits| BitBufferView::new(&bits.values, len).value(row),
            );
            if !active || test.possible(row)? {
                continue;
            }
            live -= 1;
            if live == 0 {
                return Ok(ProbeSelection::Complete(Mask::new_false(len)));
            }
            if selected.is_none() {
                selected = copy_selection(&prior, context)?;
            }
            let Some(bits) = selected.as_mut() else {
                return Ok(ProbeSelection::Pending(prior));
            };
            BitBufferMutView::new(&mut bits.values, len).unset(row);
        }
    }
    let mask = if let Some(bits) = selected {
        let (bytes, lease) = bits.into_parts();
        let owner = crate::owned_buffers::retain_credit(bytes.into(), lease);
        Mask::from(BitBuffer::new(owner, len))
    } else {
        prior
    };
    Ok(if complete {
        ProbeSelection::Complete(mask)
    } else {
        ProbeSelection::Pending(mask)
    })
}

fn remap_predicate(
    predicate: &PredicateExpr,
    map: &mut impl FnMut(&str) -> Option<String>,
) -> Option<PredicateExpr> {
    match predicate {
        PredicateExpr::AlwaysTrue => Some(PredicateExpr::AlwaysTrue),
        PredicateExpr::AlwaysFalse => Some(PredicateExpr::AlwaysFalse),
        PredicateExpr::And(predicates) => {
            let mut remapped = Vec::with_capacity(predicates.len());
            for child in predicates {
                remapped.push(remap_predicate(child, map)?);
            }
            Some(PredicateExpr::And(remapped))
        }
        PredicateExpr::IsNull { column } => {
            let mapped = map(column.as_str())?;
            ColumnRef::new(mapped)
                .ok()
                .map(|column| PredicateExpr::IsNull { column })
        }
        PredicateExpr::IsNotNull { column } => {
            let mapped = map(column.as_str())?;
            ColumnRef::new(mapped)
                .ok()
                .map(|column| PredicateExpr::IsNotNull { column })
        }
        PredicateExpr::Compare { column, op, value } => {
            let mapped = map(column.as_str())?;
            ColumnRef::new(mapped)
                .ok()
                .map(|column| PredicateExpr::Compare {
                    column,
                    op: *op,
                    value: value.clone(),
                })
        }
        PredicateExpr::StringContains {
            column,
            needle,
            negated,
        } => {
            let mapped = map(column.as_str())?;
            ColumnRef::new(mapped)
                .ok()
                .map(|column| PredicateExpr::StringContains {
                    column,
                    needle: needle.clone(),
                    negated: *negated,
                })
        }
        PredicateExpr::InList {
            column,
            values,
            negated,
        } => {
            let mapped = map(column.as_str())?;
            ColumnRef::new(mapped)
                .ok()
                .map(|column| PredicateExpr::InList {
                    column,
                    values: values.clone(),
                    negated: *negated,
                })
        }
    }
}

enum SingleKeySummary {
    Empty,
    Signed {
        min: i64,
        max: i64,
        small: Option<Vec<i64>>,
    },
    Unsigned {
        min: u64,
        max: u64,
        small: Option<Vec<u64>>,
    },
    Boolean {
        values: Vec<bool>,
    },
    Utf8 {
        min: String,
        max: String,
        values: Vec<String>,
    },
    Incompatible,
}

impl SingleKeySummary {
    fn for_index(
        index: &RowIndex,
        table: &dyn BuildKeys,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        if let Some((min, max)) = index
            .ordinals()
            .map(Ordinals::bounds)
            .or_else(|| index.runs().map(|runs| runs.bounds()))
        {
            return Ok(Self::Signed {
                min,
                max,
                small: None,
            });
        }
        let mut summary = Self::Empty;
        for (entry, first_row) in index.representative_rows() {
            if entry.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some((value, unsigned)) = table.representative(first_row)? else {
                return Ok(Self::Incompatible);
            };
            summary.observe(value, unsigned)?;
            if matches!(summary, Self::Incompatible) {
                break;
            }
        }
        Ok(summary)
    }

    fn observe(&mut self, cell: Cell, prefers_unsigned: bool) -> Result<()> {
        match cell {
            Cell::Null => Ok(()),
            Cell::NegativeInteger(value) => {
                self.observe_negative(value);
                Ok(())
            }
            Cell::NonnegativeInteger(value) => {
                self.observe_nonnegative(value, prefers_unsigned);
                Ok(())
            }
            Cell::Boolean(value) => {
                self.observe_boolean(value);
                Ok(())
            }
            Cell::Utf8(value) => {
                let text = std::str::from_utf8(value.as_slice()).map_err(vortex_error)?;
                self.observe_utf8(text);
                Ok(())
            }
            _ => {
                *self = Self::Incompatible;
                Ok(())
            }
        }
    }

    fn observe_negative(&mut self, value: i64) {
        match self {
            Self::Empty => {
                *self = Self::Signed {
                    min: value,
                    max: value,
                    small: Some(vec![value]),
                };
            }
            Self::Signed { min, max, small } => {
                *min = (*min).min(value);
                *max = (*max).max(value);
                push_small(small, value);
            }
            Self::Unsigned { min, max, small } => {
                let Ok(signed_max) = i64::try_from(*max) else {
                    *self = Self::Incompatible;
                    return;
                };
                let signed_min = i64::try_from(*min).expect("bounded by signed max");
                let mut converted = small.take().map(|values| {
                    values
                        .into_iter()
                        .map(|item| i64::try_from(item).expect("bounded by signed max"))
                        .collect::<Vec<_>>()
                });
                push_small(&mut converted, value);
                *self = Self::Signed {
                    min: value.min(signed_min),
                    max: signed_max,
                    small: converted,
                };
            }
            _ => *self = Self::Incompatible,
        }
    }

    fn observe_nonnegative(&mut self, value: u64, prefers_unsigned: bool) {
        match self {
            Self::Empty => {
                if prefers_unsigned {
                    *self = Self::Unsigned {
                        min: value,
                        max: value,
                        small: Some(vec![value]),
                    };
                } else if let Ok(signed) = i64::try_from(value) {
                    *self = Self::Signed {
                        min: signed,
                        max: signed,
                        small: Some(vec![signed]),
                    };
                } else {
                    *self = Self::Unsigned {
                        min: value,
                        max: value,
                        small: Some(vec![value]),
                    };
                }
            }
            Self::Signed { min, max, small } => {
                if let Ok(signed) = i64::try_from(value) {
                    *min = (*min).min(signed);
                    *max = (*max).max(signed);
                    push_small(small, signed);
                } else if *min >= 0 {
                    let unsigned_min = (*min).cast_unsigned();
                    let unsigned_max = (*max).cast_unsigned();
                    let mut converted = small.take().map(|values| {
                        values
                            .into_iter()
                            .map(i64::cast_unsigned)
                            .collect::<Vec<_>>()
                    });
                    push_small(&mut converted, value);
                    *self = Self::Unsigned {
                        min: unsigned_min,
                        max: value.max(unsigned_max),
                        small: converted,
                    };
                } else {
                    *self = Self::Incompatible;
                }
            }
            Self::Unsigned { min, max, small } => {
                *min = (*min).min(value);
                *max = (*max).max(value);
                push_small(small, value);
            }
            _ => *self = Self::Incompatible,
        }
    }

    fn observe_boolean(&mut self, value: bool) {
        match self {
            Self::Empty => {
                *self = Self::Boolean {
                    values: vec![value],
                }
            }
            Self::Boolean { values } => {
                if values.len() < IN_LIST_LIMIT {
                    values.push(value);
                } else {
                    *self = Self::Incompatible;
                }
            }
            _ => *self = Self::Incompatible,
        }
    }

    fn observe_utf8(&mut self, text: &str) {
        if text.len() > MAX_UTF8_IN_LIST_BYTES {
            *self = Self::Incompatible;
            return;
        }
        match self {
            Self::Empty => {
                *self = Self::Utf8 {
                    min: text.to_owned(),
                    max: text.to_owned(),
                    values: vec![text.to_owned()],
                };
            }
            Self::Utf8 { min, max, values } => {
                if values.len() < IN_LIST_LIMIT {
                    if text < min.as_str() {
                        text.clone_into(min);
                    }
                    if text > max.as_str() {
                        text.clone_into(max);
                    }
                    values.push(text.to_owned());
                } else {
                    *self = Self::Incompatible;
                }
            }
            _ => *self = Self::Incompatible,
        }
    }

    fn into_predicate(self, column_name: &str) -> Result<Option<PredicateExpr>> {
        let column = ColumnRef::new(column_name)?;
        Ok(match self {
            Self::Empty | Self::Incompatible => None,
            Self::Signed {
                min,
                max,
                small: Some(values),
            } => Some(bounded_or_in_list(
                column,
                StatValue::Int64(min),
                StatValue::Int64(max),
                values.into_iter().map(StatValue::Int64).collect(),
            )),
            Self::Signed {
                min,
                max,
                small: None,
            } => Some(range_predicate(
                column,
                StatValue::Int64(min),
                StatValue::Int64(max),
            )),
            Self::Unsigned {
                min,
                max,
                small: Some(values),
            } => Some(bounded_or_in_list(
                column,
                StatValue::UInt64(min),
                StatValue::UInt64(max),
                values.into_iter().map(StatValue::UInt64).collect(),
            )),
            Self::Unsigned {
                min,
                max,
                small: None,
            } => Some(range_predicate(
                column,
                StatValue::UInt64(min),
                StatValue::UInt64(max),
            )),
            Self::Boolean { values } if values.len() == 1 => Some(PredicateExpr::Compare {
                column,
                op: ComparisonOp::Eq,
                value: StatValue::Boolean(values[0]),
            }),
            Self::Boolean { values } => Some(PredicateExpr::InList {
                column,
                values: values.into_iter().map(StatValue::Boolean).collect(),
                negated: false,
            }),
            Self::Utf8 { min, max, values } => Some(bounded_or_in_list(
                column,
                StatValue::Utf8(min),
                StatValue::Utf8(max),
                values.into_iter().map(StatValue::Utf8).collect(),
            )),
        })
    }
}

fn range_predicate(column: ColumnRef, min: StatValue, max: StatValue) -> PredicateExpr {
    PredicateExpr::And(vec![
        PredicateExpr::Compare {
            column: column.clone(),
            op: ComparisonOp::GtEq,
            value: min,
        },
        PredicateExpr::Compare {
            column,
            op: ComparisonOp::LtEq,
            value: max,
        },
    ])
}

fn bounded_or_in_list(
    column: ColumnRef,
    min: StatValue,
    max: StatValue,
    mut values: Vec<StatValue>,
) -> PredicateExpr {
    if values.len() == 1 {
        return PredicateExpr::Compare {
            column,
            op: ComparisonOp::Eq,
            value: values.pop().expect("single predicate literal"),
        };
    }
    PredicateExpr::And(vec![
        PredicateExpr::Compare {
            column: column.clone(),
            op: ComparisonOp::GtEq,
            value: min,
        },
        PredicateExpr::Compare {
            column: column.clone(),
            op: ComparisonOp::LtEq,
            value: max,
        },
        PredicateExpr::InList {
            column,
            values,
            negated: false,
        },
    ])
}

fn push_small<T>(small: &mut Option<Vec<T>>, value: T) {
    if let Some(values) = small {
        if values.len() < IN_LIST_LIMIT {
            values.push(value);
        } else {
            *small = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;
    use vortex::array::{
        IntoArray as _,
        arrays::{BoolArray, PrimitiveArray, StructArray, VarBinArray},
        dtype::FieldNames,
        validity::Validity,
    };

    fn insert_batch(
        array: ArrayRef,
        key_names: &[String],
        table: &mut Table,
        index: &mut RowIndex,
        context: &NativeExecutionContext<'_>,
    ) {
        let batch = Batch::new(array, key_names, context).unwrap();
        let rows = batch.array.len();
        let range = table.push(batch).unwrap();
        for (local, global) in (0..rows).zip(range) {
            let Some(hash) = table.hash(global, false).unwrap() else {
                continue;
            };
            index
                .insert(hash, global, context.cancellation(), |existing| {
                    table.equal(existing, global, false)
                })
                .unwrap();
            let _ = local;
        }
    }

    fn i64_struct(name: &str, values: &[Option<i64>]) -> ArrayRef {
        StructArray::try_new(
            FieldNames::from([name]),
            vec![PrimitiveArray::from_option_iter(values.iter().copied()).into_array()],
            values.len(),
            Validity::NonNullable,
        )
        .unwrap()
        .into_array()
    }

    fn u64_struct(name: &str, values: &[u64]) -> ArrayRef {
        StructArray::try_new(
            FieldNames::from([name]),
            vec![PrimitiveArray::from_iter(values.iter().copied()).into_array()],
            values.len(),
            Validity::NonNullable,
        )
        .unwrap()
        .into_array()
    }

    fn with_context<F: FnOnce(&NativeExecutionContext<'_>)>(f: F) {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                f(context);
                Ok(())
            })
            .unwrap();
    }

    fn text_keys(values: Vec<Option<&str>>) -> ArrayRef {
        let len = values.len();
        StructArray::new(
            FieldNames::from(["k"]),
            vec![VarBinArray::from(values).into_array()],
            len,
            Validity::NonNullable,
        )
        .into_array()
    }

    fn text_filters(context: &NativeExecutionContext<'_>) -> Vec<ProbeRuntimeFilter> {
        let mut table = Table::new(context.memory()).unwrap();
        let mut index = RowIndex::new(context.memory()).unwrap();
        let names = vec!["k".to_owned()];
        insert_batch(
            text_keys(vec![Some("kept")]),
            &names,
            &mut table,
            &mut index,
            context,
        );
        build_probe_filters(
            Kind::Inner,
            false,
            names.iter(),
            true,
            &table,
            &index,
            context,
        )
        .unwrap()
    }

    #[test]
    fn exact_probe_interval_requires_the_sealed_key_and_the_applied_predicate() {
        let range = |column: &str, lo, hi| {
            range_predicate(
                ColumnRef::new(column).unwrap(),
                StatValue::Int64(lo),
                StatValue::Int64(hi),
            )
        };
        let probe = ProbeRuntimeFilter {
            probe_columns: vec!["id".into()],
            empty_build: false,
            key_predicate: Some(range("id", -64, 63)),
            membership: Some(Arc::new(ProbeMembership::Ordinals(
                Ordinals::spanning(63, -64, 128).unwrap(),
            ))),
        };
        let signed = i64_struct("id", &[None, Some(63)]);
        let unsigned = u64_struct("id", &[0]);
        let one = std::slice::from_ref(&probe);
        let applied = probe.key_predicate.as_ref();
        assert_eq!(
            exact_probe_interval(one, applied, signed.dtype()),
            Some(("id", -64, 63))
        );
        assert!(exact_probe_interval(one, applied, unsigned.dtype()).is_none());
        assert!(exact_probe_interval(one, applied, &signed.dtype().as_nullable()).is_none());
        assert!(exact_probe_interval(one, None, signed.dtype()).is_none());
        assert!(
            exact_probe_interval(one, Some(&PredicateExpr::AlwaysTrue), signed.dtype()).is_none()
        );
        assert!(
            exact_probe_interval(&[probe.clone(), probe.clone()], applied, signed.dtype())
                .is_none()
        );
        let mut changed = probe.clone();
        changed.empty_build = true;
        assert!(
            exact_probe_interval(std::slice::from_ref(&changed), applied, signed.dtype()).is_none()
        );
        changed.empty_build = false;
        for pred in [
            range("id", -65, 63),
            range("id", -64, 62),
            range("alias", -64, 63),
        ] {
            changed.key_predicate = Some(pred);
            assert!(
                exact_probe_interval(
                    std::slice::from_ref(&changed),
                    changed.key_predicate.as_ref(),
                    signed.dtype()
                )
                .is_none()
            );
        }
        let alias = probe.remap(|_| Some("alias".into())).unwrap();
        let mapped = i64_struct("alias", &[Some(0)]);
        assert_eq!(
            exact_probe_interval(
                std::slice::from_ref(&alias),
                alias.key_predicate.as_ref(),
                mapped.dtype()
            ),
            Some(("alias", -64, 63))
        );
        assert!(
            exact_probe_interval(std::slice::from_ref(&alias), applied, mapped.dtype()).is_none()
        );
        with_context(|context| {
            let mut filters = text_filters(context);
            // Matching endpoints alone cannot fill holes in a Bloom filter.
            filters[0].probe_columns.clone_from(&probe.probe_columns);
            filters[0].key_predicate.clone_from(&probe.key_predicate);
            assert!(matches!(
                filters[0].admitted_membership(signed.dtype()),
                Some(ProbeMembership::Bloom(_))
            ));
            assert!(exact_probe_interval(&filters, applied, signed.dtype()).is_none());
        });
    }

    #[test]
    fn probe_selection_charges_only_the_packed_mask_and_retains_credit_through_clones() {
        with_context(|context| {
            let filters = text_filters(context);
            for rows in [2, 7, 8, 9, 63, 64, 65, 1025] {
                let mut values = vec![Some("kept"); rows];
                values[rows - 1] = None;
                let array = text_keys(values);
                let before = context.memory().snapshot().reserved_bytes;
                let mask = apply_membership_mask(&array, &filters, None, context)
                    .unwrap()
                    .into_mask();
                assert_eq!(mask.true_count(), rows - 1);
                assert!(!mask.value(rows - 1));
                let retained = mask.clone();
                drop(mask);
                assert_eq!(
                    context.memory().snapshot().reserved_bytes,
                    before + rows.div_ceil(8) as u64
                );
                drop(retained);
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
            }
        });
    }

    #[test]
    fn probe_selection_hashes_only_surviving_text_and_preserves_shifted_masks() {
        with_context(|context| {
            let filters = text_filters(context);
            let mut values = vec![Some("masked text is validated but not hashed"); 65];
            values[0] = Some("kept");
            values[2] = None;
            values[64] = Some("kept");
            let array = text_keys(values);
            let prior = Mask::from_indices(70, [3, 5, 67]).slice(3..68);
            #[cfg(debug_assertions)]
            let observation = super::super::native_relational_observation::Session::start();
            let mask = apply_membership_mask(&array, &filters, Some(prior), context)
                .unwrap()
                .into_mask();
            assert_eq!(mask.len(), 65);
            assert_eq!(mask.true_count(), 2);
            assert!(mask.value(0) && mask.value(64));
            #[cfg(debug_assertions)]
            {
                let work = observation.finish();
                assert_eq!(work.variable_hash_values, 2);
                assert_eq!(work.variable_hash_slot_bytes, 0);
            }
        });
    }

    #[test]
    fn probe_selection_distinguishes_no_change_partial_credit_denial_and_no_survivors() {
        with_context(|context| {
            let mut filters = text_filters(context);
            let array = text_keys(vec![Some("kept"), None, Some("kept")]);
            let prior = Mask::from_indices(3, [0, 2]);
            let memory = context.memory();
            let before = memory.snapshot();

            let same =
                apply_membership_mask(&array, &filters, Some(prior.clone()), context).unwrap();
            assert!(matches!(&same, ProbeSelection::Complete(mask) if mask == &prior));
            drop(same);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);

            let held = memory
                .reserve(before.limit_bytes - before.reserved_bytes - 32)
                .unwrap();
            let denied =
                apply_membership_mask(&array, &filters, Some(prior.clone()), context).unwrap();
            assert!(matches!(&denied, ProbeSelection::Pending(mask) if mask == &prior));
            let none =
                apply_membership_mask(&array, &filters, Some(Mask::new_false(3)), context).unwrap();
            assert!(matches!(none, ProbeSelection::Complete(mask) if mask.all_false()));
            drop(held);

            let mut missing = filters[0].clone();
            missing.probe_columns[0] = "missing".into();
            filters.push(missing);
            let partial = apply_membership_mask(&array, &filters, None, context).unwrap();
            assert!(matches!(&partial, ProbeSelection::Pending(mask) if mask == &prior));
            drop(partial);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            assert!(
                apply_membership_mask(&array, &filters, Some(Mask::new_true(2)), context).is_err()
            );
        });
    }

    fn projected_table(values: &[Option<i64>], context: &NativeExecutionContext<'_>) -> Table {
        let mut table = Table::new(context.memory()).unwrap();
        for page in values.chunks(65) {
            let batch = Batch::new(i64_struct("p", page), &[], context).unwrap();
            table.push(batch).unwrap();
        }
        table
    }

    #[test]
    fn projected_membership_validates_the_entire_interval_before_publishing() {
        with_context(|context| {
            let mut keys: Vec<_> = (0..129).map(|i| Some(8 * i - 512)).collect();
            keys[4] = None;
            keys[64] = keys[63];
            keys.swap(2, 101);
            for _ in 0..2 {
                let table = projected_table(&keys, context);
                let before = context.memory().snapshot().reserved_bytes;
                let filter = projected_membership(&table, "p", "fk", Some(16384), context)
                    .unwrap()
                    .unwrap();
                assert_eq!(filter.probe_columns, ["fk"]);
                assert!(filter.key_predicate.is_none());
                assert_eq!(context.memory().snapshot().reserved_bytes, before + 129);
                let probe: Vec<_> = (-513..=514).map(Some).chain([None]).collect();
                let array = i64_struct("fk", &probe);
                let mask =
                    apply_membership_mask(&array, std::slice::from_ref(&filter), None, context)
                        .unwrap()
                        .into_mask();
                for (row, v) in probe.iter().enumerate() {
                    assert_eq!(mask.value(row), v.is_some() && keys.contains(v));
                }
                drop(mask);
                drop(filter);
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
                keys.reverse();
            }
            for (row, replacement) in [(127, Some(i64::MAX)), (0, None), (128, Some(i64::MIN))] {
                let mut bad = keys.clone();
                bad[row] = replacement;
                let table = projected_table(&bad, context);
                let before = context.memory().snapshot().reserved_bytes;
                assert!(
                    projected_membership(&table, "p", "fk", None, context)
                        .unwrap()
                        .is_none()
                );
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
            }
        });
    }

    #[test]
    fn projected_membership_declines_low_credit_and_dense_or_small_builds() {
        with_context(|context| {
            let memory = context.memory();
            for stride in [1, 8] {
                let keys: Vec<_> = (0..=128).map(|i| Some(i * stride)).collect();
                let table = projected_table(&keys, context);
                let before = memory.snapshot();
                let decline = |extent| {
                    assert!(
                        projected_membership(&table, "p", "fk", extent, context)
                            .unwrap()
                            .is_none()
                    );
                };
                if stride == 1 {
                    decline(None);
                } else {
                    decline(Some(500));
                    let held = memory
                        .reserve(before.limit_bytes - before.reserved_bytes - 32)
                        .unwrap();
                    decline(None);
                    drop(held);
                }
                let after = memory.snapshot();
                assert_eq!(after.reserved_bytes, before.reserved_bytes);
                assert_eq!(after.denied_reservations, before.denied_reservations);
            }
        });
    }

    #[test]
    fn empty_build_handles_zero_rows_and_all_null_keys() {
        with_context(|context| {
            let key_names = vec!["k".to_string()];
            let table = Table::new(context.memory()).unwrap();
            let index = RowIndex::new(context.memory()).unwrap();
            let filters = build_probe_filters(
                Kind::Inner,
                false,
                key_names.iter(),
                true,
                &table,
                &index,
                context,
            )
            .unwrap();
            assert_eq!(filters.len(), 1);
            assert!(filters[0].empty_build);
            assert!(filters[0].key_predicate.is_none());
            assert!(filters[0].membership.is_none());

            let mut null_table = Table::new(context.memory()).unwrap();
            let mut null_index = RowIndex::new(context.memory()).unwrap();
            insert_batch(
                i64_struct("k", &[None, None]),
                &key_names,
                &mut null_table,
                &mut null_index,
                context,
            );
            let null_filters = build_probe_filters(
                Kind::LeftSemi,
                false,
                key_names.iter(),
                true,
                &null_table,
                &null_index,
                context,
            )
            .unwrap();
            assert_eq!(null_filters.len(), 1);
            assert!(null_filters[0].empty_build);
        });
    }

    #[test]
    fn small_build_emits_bounded_predicates_by_type() {
        with_context(|context| {
            let key_names = vec!["k".to_string()];
            let mut t1 = Table::new(context.memory()).unwrap();
            let mut i1 = RowIndex::new(context.memory()).unwrap();
            insert_batch(
                i64_struct("k", &[Some(42)]),
                &key_names,
                &mut t1,
                &mut i1,
                context,
            );
            let f1 = build_probe_filters(
                Kind::Inner,
                false,
                key_names.iter(),
                true,
                &t1,
                &i1,
                context,
            )
            .unwrap();
            assert!(!f1[0].empty_build);
            assert_eq!(
                f1[0].key_predicate,
                Some(PredicateExpr::Compare {
                    column: ColumnRef::new("k").unwrap(),
                    op: ComparisonOp::Eq,
                    value: StatValue::Int64(42),
                })
            );

            let mut ts = Table::new(context.memory()).unwrap();
            let mut is = RowIndex::new(context.memory()).unwrap();
            let strings = StructArray::try_new(
                FieldNames::from(["k"]),
                vec![VarBinArray::from(vec!["b", "a", "c"]).into_array()],
                3,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            insert_batch(strings, &key_names, &mut ts, &mut is, context);
            let fs = build_probe_filters(
                Kind::Right,
                false,
                key_names.iter(),
                true,
                &ts,
                &is,
                context,
            )
            .unwrap();
            assert!(matches!(
                fs[0].key_predicate,
                Some(PredicateExpr::And(ref terms)) if terms.len() == 3
            ));

            let mut tb = Table::new(context.memory()).unwrap();
            let mut ib = RowIndex::new(context.memory()).unwrap();
            let bools = StructArray::try_new(
                FieldNames::from(["k"]),
                vec![BoolArray::from_iter([true, true]).into_array()],
                2,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            insert_batch(bools, &key_names, &mut tb, &mut ib, context);
            let fb = build_probe_filters(
                Kind::Inner,
                false,
                key_names.iter(),
                true,
                &tb,
                &ib,
                context,
            )
            .unwrap();
            assert_eq!(
                fb[0].key_predicate,
                Some(PredicateExpr::Compare {
                    column: ColumnRef::new("k").unwrap(),
                    op: ComparisonOp::Eq,
                    value: StatValue::Boolean(true),
                })
            );
        });
    }

    #[test]
    fn large_build_emits_range_predicate_and_zero_false_negative_bloom() {
        with_context(|context| {
            let key_names = vec!["k".to_string()];
            let mut table = Table::new(context.memory()).unwrap();
            let mut index = RowIndex::new(context.memory()).unwrap();
            let keys: Vec<_> = (0..100).map(|i| Some(i * 2)).collect();
            insert_batch(
                i64_struct("k", &keys),
                &key_names,
                &mut table,
                &mut index,
                context,
            );
            let filters = build_probe_filters(
                Kind::Inner,
                false,
                key_names.iter(),
                true,
                &table,
                &index,
                context,
            )
            .unwrap();
            assert_eq!(
                filters[0].key_predicate,
                Some(PredicateExpr::And(vec![
                    PredicateExpr::Compare {
                        column: ColumnRef::new("k").unwrap(),
                        op: ComparisonOp::GtEq,
                        value: StatValue::Int64(0),
                    },
                    PredicateExpr::Compare {
                        column: ColumnRef::new("k").unwrap(),
                        op: ComparisonOp::LtEq,
                        value: StatValue::Int64(198),
                    },
                ]))
            );
            assert!(filters[0].membership.is_some());
            let probe_matches = i64_struct("k", &keys);
            assert!(
                apply_membership_mask(&probe_matches, &filters, None, context)
                    .unwrap()
                    .into_mask()
                    .all_true()
            );
            let probe_misses = i64_struct("k", &(1000..1128).map(Some).collect::<Vec<_>>());
            let mask = apply_membership_mask(&probe_misses, &filters, None, context)
                .unwrap()
                .into_mask();
            assert!(mask.true_count() < 16);
        });
    }

    #[test]
    fn mixed_signed_unsigned_overflow_and_float_skip_predicate_keep_bloom() {
        with_context(|context| {
            let key_names = vec!["k".to_string()];
            let mut table = Table::new(context.memory()).unwrap();
            let mut index = RowIndex::new(context.memory()).unwrap();
            insert_batch(
                i64_struct("k", &[Some(-1)]),
                &key_names,
                &mut table,
                &mut index,
                context,
            );
            insert_batch(
                u64_struct("k", &[u64::MAX]),
                &key_names,
                &mut table,
                &mut index,
                context,
            );
            let filters = build_probe_filters(
                Kind::Inner,
                false,
                key_names.iter(),
                true,
                &table,
                &index,
                context,
            )
            .unwrap();
            assert!(filters[0].key_predicate.is_none());
            assert!(filters[0].membership.is_some());

            let remapped = filters[0]
                .remap(|col| (col == "k").then(|| "src_k".to_string()))
                .unwrap();
            assert_eq!(remapped.probe_columns, vec!["src_k".to_string()]);
            assert!(filters[0].remap(|_| None).is_none());
        });
    }
}

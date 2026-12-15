//! Consume native decoded sort columns and own only possible Top-K survivors.
//! Provider decoding still allocates; this is not a zero-decode or RSS bound.

use super::{native_numeric_owner::BoundNumericColumn, native_order};
use shardloom_exec::compute_pool::CancellationToken;
use std::cmp::Ordering;

use shardloom_core::{Result, ShardLoomError};
use vortex::array::{
    ArrayRef, ExecutionCtx,
    arrays::{PrimitiveArray, VarBinViewArray, varbinview::VarBinViewArrayExt as _},
    dtype::DType,
};
use vortex::mask::Mask;

use super::{
    NativeNumericOwner, SortRowCandidate, StatValue, VortexSortTiePolicy,
    compare_sort_row_candidates, compare_sort_stat_values, logical_field_from_native_array,
    native_utf8::borrowed_bytes, retain_sort_top_window, vortex_error,
};

enum Column {
    Integer(NativeNumericOwner),
    Utf8(VarBinViewArray, Mask),
}

/// The ordered key contract is shared by selection and retained comparisons.
/// Indices in the order refer to the (possibly permuted) output value list.
#[derive(Clone, Copy)]
pub(super) struct Spec<'a> {
    pub(super) value_indices: &'a [usize],
    pub(super) order_indices: &'a [usize],
    pub(super) order_by: &'a [crate::VortexAggregateOrderExpr],
    pub(super) tie_policy: VortexSortTiePolicy,
    pub(super) retained_cap: usize,
    pub(super) source_id_index: Option<usize>,
}

impl Spec<'_> {
    fn short(&self, rows: usize) -> bool {
        self.retained_cap != 0
            && self.tie_policy != VortexSortTiePolicy::All
            && native_order::bounded_prefix(self.retained_cap, rows)
    }

    pub(super) fn initial_scratch(&self, rows: usize, columns: usize) -> u64 {
        let columns = columns.max(self.value_indices.len());
        if !self.short(rows) {
            return super::sort_memory::scalar_scratch_bytes(rows, columns);
        }
        let cap = self.retained_cap;
        let positions = cap.saturating_mul(size_of::<usize>());
        let keys = self.order_by.len().saturating_mul(size_of::<Key<'_>>());
        super::sort_memory::scalar_scratch_bytes(cap, columns)
            .saturating_add(positions as u64)
            .saturating_add(keys as u64)
    }
}

/// One provider decode shared by admission accounting and Top-K consumption.
pub(super) struct Prepared<'a> {
    columns: Vec<Column>,
    rows: usize,
    order: Spec<'a>,
    selected: Option<Vec<usize>>,
    cancellation: &'a CancellationToken,
}

/// Bind the logical fields once for the entire chunk. A short prefix and a
/// full sort differ in ownership, never in how they resolve the input.
pub(super) struct Input<'a> {
    names: &'a [String],
    arrays: Vec<ArrayRef>,
    rows: usize,
}

impl<'a> Input<'a> {
    pub(super) fn bind(chunk: &ArrayRef, names: &'a [String]) -> Result<Self> {
        let arrays = if chunk.dtype().is_struct() {
            names
                .iter()
                .map(|name| logical_field_from_native_array(chunk, name))
                .collect::<Result<Vec<_>>>()?
        } else if names.len() == 1 {
            vec![chunk.clone()]
        } else {
            return Err(failed("a scalar sort input requires a single column"));
        };
        if arrays.iter().any(|array| array.len() != chunk.len()) {
            return Err(failed("mismatched sort column lengths"));
        }
        Ok(Self {
            names,
            arrays,
            rows: chunk.len(),
        })
    }
}

impl Input<'_> {
    pub(super) fn scalar_scratch(&mut self, ctx: &mut ExecutionCtx) -> Result<u64> {
        super::sort_memory::scratch_bytes(self.rows, &mut self.arrays, ctx)
    }

    pub(super) fn into_values(self, ctx: &mut ExecutionCtx) -> Result<Vec<Vec<StatValue>>> {
        self.names
            .iter()
            .zip(self.arrays)
            .map(|(name, field)| super::row_export_values_from_vortex_array(name, &field, ctx))
            .collect()
    }

    pub(super) fn prepare<'a>(
        &self,
        order: Spec<'a>,
        cancellation: &'a CancellationToken,
        ctx: &mut ExecutionCtx,
    ) -> Result<Option<Prepared<'a>>> {
        cancellation.check()?;
        if order.tie_policy == VortexSortTiePolicy::All
            || order.retained_cap == 0
            || order.retained_cap > native_order::MAX_PREFIX
        {
            return Ok(None);
        }
        let Some(columns) = decode_columns(&self.arrays, cancellation, ctx)? else {
            return Ok(None);
        };
        if order
            .value_indices
            .iter()
            .any(|&index| index >= columns.len())
            || order
                .source_id_index
                .is_some_and(|index| index >= columns.len())
        {
            return Err(failed("mismatched sort column lengths or indices"));
        }
        let mut prepared = Prepared {
            columns,
            rows: self.rows,
            order,
            selected: None,
            cancellation,
        };
        if order.short(self.rows) {
            prepared.selected = Some(prepared.select()?);
        }
        Ok(Some(prepared))
    }
}

enum Key<'a> {
    Integer(BoundNumericColumn<'a>),
    Text(&'a VarBinViewArray, &'a Mask),
    Null,
}

impl Key<'_> {
    fn compare(
        &self,
        left: usize,
        right: usize,
        order: &crate::VortexAggregateOrderExpr,
    ) -> Result<Ordering> {
        Ok(match self {
            Self::Integer(column) => {
                let a = column.is_null_at(left);
                let b = column.is_null_at(right);
                let compared = if a || b {
                    Ordering::Equal
                } else {
                    column
                        .compare_same_width(left, *column, right)
                        .ok_or_else(|| failed("bound ordering key type changed"))?
                };
                order.compare(a, b, || compared)
            }
            Self::Text(values, valid) => {
                order.compare(!valid.value(left), !valid.value(right), || {
                    borrowed_bytes(values, left).cmp(borrowed_bytes(values, right))
                })
            }
            Self::Null => Ordering::Equal,
        })
    }
}

impl Prepared<'_> {
    fn select(&self) -> Result<Vec<usize>> {
        // Earlier ownership validated every hidden id, even for losing rows.
        // A non-null u64 column on a 64-bit host proves the entire domain.
        if let Some(index) = self.order.source_id_index {
            let column = &self.columns[index];
            if !(usize::BITS >= u64::BITS
                && matches!(column, Column::Integer(owner) if owner.u64_values().is_some()))
            {
                for row in 0..self.rows {
                    if row.is_multiple_of(4096) {
                        self.cancellation.check()?;
                    }
                    column.source_ordinal(row)?;
                }
            }
        }
        let keys = self
            .order
            .order_indices
            .iter()
            .take(self.order.order_by.len())
            .map(|&index| {
                match self
                    .order
                    .value_indices
                    .get(index)
                    .map(|&column| &self.columns[column])
                {
                    Some(Column::Integer(owner)) => Key::Integer(owner.bind_column()),
                    Some(Column::Utf8(values, valid)) => Key::Text(values, valid),
                    None => Key::Null,
                }
            })
            .collect::<Vec<_>>();
        let cap = self.order.retained_cap;
        let mut positions = (0..cap).collect::<Vec<_>>();
        native_order::select(
            &mut positions,
            cap..self.rows,
            self.cancellation,
            native_order::Finish::Retain,
            |left, right| {
                for (key, order) in keys.iter().zip(self.order.order_by) {
                    let compared = key.compare(left, right, order)?;
                    if !compared.is_eq() {
                        return Ok(compared);
                    }
                }
                // The source address has one checked base for the whole block.
                Ok(match self.order.tie_policy {
                    VortexSortTiePolicy::Last => right.cmp(&left),
                    VortexSortTiePolicy::First | VortexSortTiePolicy::All => left.cmp(&right),
                })
            },
        )?;
        Ok(positions)
    }

    fn positions(&self) -> impl Iterator<Item = usize> + '_ {
        let positions = self.selected.as_deref();
        (0..positions.map_or(self.rows, <[usize]>::len))
            .map(move |i| positions.map_or(i, |rows| rows[i]))
    }

    pub(super) fn scratch_bytes(&self) -> Result<u64> {
        let mut bytes = self.order.initial_scratch(self.rows, self.columns.len());
        for &index in self.order.value_indices {
            if let Column::Utf8(values, valid) = &self.columns[index] {
                bytes = super::sort_memory::add_utf8_scratch_bytes(
                    bytes,
                    values,
                    valid,
                    self.positions(),
                )?;
            }
        }
        Ok(bytes)
    }
}

/// Admission covers every source schema before any cutoff is applied. Reopening
/// a changed schema must fail: earlier partitions may already have lost rows.
pub(super) fn validate_partition_dtype(
    admitted: bool,
    expected: Option<&DType>,
    current: &DType,
) -> Result<()> {
    if admitted && expected != Some(current) {
        return Err(failed(
            "partition schema changed after native cutoff admission",
        ));
    }
    Ok(())
}

impl Column {
    fn source_ordinal(&self, row: usize) -> Result<usize> {
        let Self::Integer(owner) = self else {
            return Err(failed("hidden row-id projection produced a non-u64 value"));
        };
        let StatValue::UInt64(value) = owner.stat_value(row)? else {
            return Err(failed("hidden row-id projection produced a non-u64 value"));
        };
        usize::try_from(value).map_err(|_| failed("hidden row-id exceeded usize"))
    }

    fn decode(
        array: &ArrayRef,
        cancellation: &CancellationToken,
        ctx: &mut ExecutionCtx,
    ) -> Result<Self> {
        cancellation.check()?;
        if matches!(array.dtype(), DType::Primitive(_, _)) {
            let primitive = array
                .clone()
                .execute::<PrimitiveArray>(ctx)
                .map_err(vortex_error)?;
            if primitive.len() != array.len() || primitive.dtype() != array.dtype() {
                return Err(failed("integer provider changed type or length"));
            }
            return Ok(Self::Integer(NativeNumericOwner::new(primitive, ctx)?));
        }
        let utf8 = array
            .clone()
            .execute::<VarBinViewArray>(ctx)
            .map_err(vortex_error)?;
        if utf8.len() != array.len() || utf8.dtype() != array.dtype() {
            return Err(failed("UTF8 provider changed type or length"));
        }
        let valid = utf8
            .varbinview_validity()
            .execute_mask(utf8.len(), ctx)
            .map_err(vortex_error)?;
        if valid.len() != utf8.len() {
            return Err(failed("UTF8 validity changed length"));
        }
        // The previous materializer validates every valid value, including rows
        // later rejected by Top-K. A cutoff must not hide malformed UTF8.
        for row in 0..utf8.len() {
            if row.is_multiple_of(4096) {
                cancellation.check()?;
            }
            if valid.value(row) {
                utf8.utf8_slice_at(row)
                    .map_err(|_| failed("invalid UTF8 in a valid sort value"))?;
            }
        }
        Ok(Self::Utf8(utf8, valid))
    }

    fn compare_to(
        &self,
        row: usize,
        right: &StatValue,
        order: &crate::VortexAggregateOrderExpr,
    ) -> Result<Ordering> {
        match self {
            Self::Integer(owner) => {
                let left = owner.stat_value(row)?;
                Ok(order.compare(
                    matches!(left, StatValue::Null),
                    matches!(right, StatValue::Null),
                    || compare_sort_stat_values(&left, right),
                ))
            }
            Self::Utf8(values, valid) => Ok(order.compare(
                !valid.value(row),
                matches!(right, StatValue::Null),
                || match right {
                    StatValue::Utf8(right) => borrowed_bytes(values, row).cmp(right.as_bytes()),
                    // Existing ordering ranks UTF8 after bool and numeric.
                    _ => Ordering::Greater,
                },
            )),
        }
    }

    fn owned_value(&self, row: usize) -> Result<StatValue> {
        match self {
            Self::Integer(owner) => owner.stat_value(row),
            Self::Utf8(_, valid) if !valid.value(row) => Ok(StatValue::Null),
            Self::Utf8(values, _) => Ok(StatValue::Utf8(
                values
                    .utf8_slice_at(row)
                    .map_err(|_| failed("invalid UTF8 in a valid sort value"))?
                    .to_owned(),
            )),
        }
    }
}

#[derive(Default)]
pub(super) struct Work {
    pub(super) chunks: u64,
    pub(super) rows: u64,
    pub(super) candidate_rows: u64,
    pub(super) copied_utf8_bytes: u64,
}

impl Work {
    fn record_candidate(&mut self, values: &[StatValue]) -> Result<()> {
        for value in values {
            if let StatValue::Utf8(text) = value {
                self.copied_utf8_bytes = self
                    .copied_utf8_bytes
                    .checked_add(text.len() as u64)
                    .ok_or_else(|| failed("copied byte count overflow"))?;
            }
        }
        self.candidate_rows += 1;
        Ok(())
    }

    pub(super) fn add(&mut self, other: &Self) -> Result<()> {
        for (total, increment) in [
            (&mut self.chunks, other.chunks),
            (&mut self.rows, other.rows),
            (&mut self.candidate_rows, other.candidate_rows),
            (&mut self.copied_utf8_bytes, other.copied_utf8_bytes),
        ] {
            *total = total
                .checked_add(increment)
                .ok_or_else(|| failed("work counter overflow"))?;
        }
        Ok(())
    }

    pub(super) fn summary(&self) -> serde_json::Value {
        serde_json::json!({
            "chunks": self.chunks, "rows": self.rows,
            "candidate_rows": self.candidate_rows,
            "copied_utf8_bytes": self.copied_utf8_bytes,
            "scope": "native_decoded_integer_utf8_blocks;owned_possible_topk_survivors;copied_bytes_exclude_final_output_and_provider_allocations;not_zero_decode_or_RSS_bound"
        })
    }
}

/// `None` means the existing sort path retains ownership of this chunk. Once
/// admitted, errors propagate; no failed provider is retried through another path.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn append(
    chunk: &ArrayRef,
    declared_columns: &[String],
    value_indices: &[usize],
    order_indices: &[usize],
    order_by: &[crate::VortexAggregateOrderExpr],
    tie_policy: VortexSortTiePolicy,
    retained_cap: usize,
    next_ordinal: usize,
    source_partition: usize,
    source_base: usize,
    source_id_index: Option<usize>,
    candidates: &mut Vec<SortRowCandidate>,
    ctx: &mut ExecutionCtx,
) -> Result<Option<Work>> {
    let cancellation = CancellationToken::default();
    let order = Spec {
        value_indices,
        order_indices,
        order_by,
        tie_policy,
        retained_cap,
        source_id_index,
    };
    let input = Input::bind(chunk, declared_columns)?;
    let Some(prepared) = input.prepare(order, &cancellation, ctx)? else {
        return Ok(None);
    };
    prepared
        .append(next_ordinal, source_partition, source_base, candidates)
        .map(Some)
}

impl Prepared<'_> {
    pub(super) fn append(
        &self,
        next_ordinal: usize,
        source_partition: usize,
        source_base: usize,
        candidates: &mut Vec<SortRowCandidate>,
    ) -> Result<Work> {
        self.cancellation.check()?;
        let columns = &self.columns;
        let rows = self.rows;
        let Spec {
            value_indices,
            order_indices,
            order_by,
            tie_policy,
            retained_cap,
            source_id_index,
        } = self.order;
        next_ordinal
            .checked_add(rows)
            .ok_or_else(|| failed("selected ordinal overflow"))?;
        source_base
            .checked_add(rows)
            .ok_or_else(|| failed("source ordinal overflow"))?;
        if candidates.len() > retained_cap {
            retain_sort_top_window(
                candidates,
                order_by,
                order_indices,
                retained_cap,
                tie_policy,
            );
        }
        let cutoff = (candidates.len() >= retained_cap)
            .then(|| {
                candidates
                    .iter()
                    .enumerate()
                    .max_by(|(_, left), (_, right)| {
                        compare_sort_row_candidates(
                            left,
                            right,
                            order_by,
                            order_indices,
                            tie_policy,
                        )
                    })
                    .map(|(index, _)| index)
            })
            .flatten();
        let mut work = Work {
            chunks: 1,
            rows: rows as u64,
            ..Work::default()
        };
        for (position, row) in self.positions().enumerate() {
            if position.is_multiple_of(4096) {
                self.cancellation.check()?;
            }
            let ordinal = next_ordinal + row;
            let source_ordinal = if let Some(index) = source_id_index {
                columns[index].source_ordinal(row)?
            } else {
                source_base + row
            };
            if let Some(index) = cutoff {
                let worst = &candidates[index];
                let mut ordering = Ordering::Equal;
                for (order, &index) in order_by.iter().zip(order_indices) {
                    let right = worst.values.get(index).unwrap_or(&StatValue::Null);
                    ordering = if let Some(&column) = value_indices.get(index) {
                        columns[column].compare_to(row, right, order)?
                    } else {
                        order.compare(true, matches!(right, StatValue::Null), || Ordering::Equal)
                    };
                    if ordering != Ordering::Equal {
                        break;
                    }
                }
                if ordering == Ordering::Equal {
                    ordering = match tie_policy {
                        VortexSortTiePolicy::Last => worst.ordinal.cmp(&ordinal),
                        VortexSortTiePolicy::First | VortexSortTiePolicy::All => {
                            ordinal.cmp(&worst.ordinal)
                        }
                    };
                }
                if ordering != Ordering::Less {
                    continue;
                }
            }
            let values = value_indices
                .iter()
                .map(|&column| columns[column].owned_value(row))
                .collect::<Result<Vec<_>>>()?;
            work.record_candidate(&values)?;
            candidates.push(SortRowCandidate {
                ordinal,
                source_partition_index: source_partition,
                source_ordinal,
                values,
            });
        }
        Ok(work)
    }
}

fn decode_columns(
    arrays: &[ArrayRef],
    cancellation: &CancellationToken,
    ctx: &mut ExecutionCtx,
) -> Result<Option<Vec<Column>>> {
    // Float partial comparison is not transitive around NaNs. Preserve its
    // existing algorithm, along with unsupported types and numeric Dict routing.
    if arrays.iter().any(|array| match array.dtype() {
        DType::Primitive(ptype, _) => {
            !ptype.is_int() || array.encoding_id().as_ref() == "vortex.dict"
        }
        DType::Utf8(_) => false,
        _ => true,
    }) {
        return Ok(None);
    }
    arrays
        .iter()
        .map(|array| Column::decode(array, cancellation, ctx))
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

fn failed(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "local Vortex native sort block {message}; no fallback execution was attempted"
    ))
}

#[cfg(test)]
#[path = "native_sort_block_tests.rs"]
mod tests;

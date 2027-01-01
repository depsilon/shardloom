//! Evaluate exact match coordinates once per expression. Keep a subtotal
//! for scalar reductions and a column when later rows need individual values.

use super::{
    BoundKeys, IntegerKey, KeyColumn, KeyView, NativeExecutionContext, Origin, ReservedVec, Result,
    Rows, failed, result_batch,
};
use crate::local_primitives::{
    native_relational_aggregate::IntegerTotal,
    native_relational_expression::{keys, signed_binary},
    native_relational_keys::SegmentedKeys,
};
use shardloom_core::BinaryOp;
use vortex::array::{dtype::DType, memory::HostMemorySessionExt as _};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::local_primitives) enum MeasureInput {
    All,
    Column(Origin),
    Calculated(usize),
}

pub(in crate::local_primitives) struct Calculation {
    pub(in crate::local_primitives) left: Origin,
    pub(in crate::local_primitives) op: BinaryOp,
    pub(in crate::local_primitives) right: Origin,
    pub(in crate::local_primitives) dtype: DType,
}

impl Calculation {
    #[inline]
    pub(in crate::local_primitives) fn value(
        &self,
        left: Option<i64>,
        right: Option<i64>,
    ) -> Result<Option<i64>> {
        match (left, right) {
            (Some(a), Some(b)) => signed_binary(a, self.op, b).map(Some),
            _ if self.dtype.is_nullable() => Ok(None),
            _ => Err(failed("null in a nonnullable output column")),
        }
    }
}

pub(in crate::local_primitives) struct Measures {
    pub(in crate::local_primitives) slots: ReservedVec<MeasureInput>,
    pub(in crate::local_primitives) required: ReservedVec<Origin>,
    pub(in crate::local_primitives) calculations: ReservedVec<Calculation>,
}

impl Measures {
    pub(in crate::local_primitives) fn new(context: &NativeExecutionContext<'_>) -> Result<Self> {
        Ok(Self {
            slots: ReservedVec::new(context.memory())?,
            required: ReservedVec::new(context.memory())?,
            calculations: ReservedVec::new(context.memory())?,
        })
    }

    // Finish even unused expressions in projection order before changing
    // state. The aggregate proves whether each consumer only needs totals.
    pub(in crate::local_primitives) fn evaluate(
        &self,
        input: &BoundKeys<'_>,
        totals_only: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Calculated> {
        let n = self.calculations.values.len();
        if n == 0 {
            return Ok(Calculated::Empty);
        }
        let mut output = if totals_only {
            Calculated::Totals(ReservedVec::with_capacity(context.memory(), n)?)
        } else {
            Calculated::Columns(ReservedVec::with_capacity(context.memory(), n)?)
        };
        let rows = input.len();
        for calc in &self.calculations.values {
            context.check_cancelled()?;
            let left = Operand::new(input.measure(calc.left)?, rows)?;
            let right = Operand::new(input.measure(calc.right)?, rows)?;
            let value = |row: usize| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                calc.value(left.value(row)?, right.value(row)?)
            };
            match &mut output {
                Calculated::Totals(totals) => {
                    let mut total = IntegerTotal::default();
                    result_batch::visit_numeric_column(&calc.dtype, rows, value, |v| {
                        total.push(v);
                    })?;
                    totals.values.push(total);
                    #[cfg(all(test, debug_assertions))]
                    crate::local_primitives::native_relational_observation::record(|counts| {
                        counts.aggregate_calculated_total_rows += rows as u64;
                    });
                }
                Calculated::Columns(columns) => {
                    let result = result_batch::build_numeric_column(
                        &calc.dtype,
                        rows,
                        &context.native_session().host_allocator(),
                        value,
                    )?;
                    columns.values.push(keys(&result, context)?);
                    #[cfg(all(test, debug_assertions))]
                    crate::local_primitives::native_relational_observation::record(|counts| {
                        counts.aggregate_calculated_column_rows += rows as u64;
                    });
                }
                Calculated::Empty => unreachable!("a calculation needs an output"),
            }
        }
        Ok(output)
    }
}

pub(in crate::local_primitives) enum Calculated {
    Empty,
    Columns(ReservedVec<KeyColumn>),
    Totals(ReservedVec<IntegerTotal>),
}

pub(in crate::local_primitives) enum Operand<'a> {
    Flat(IntegerKey<'a>),
    Segmented(KeyView<'a>),
    Source(&'a SegmentedKeys),
    Selected(SegmentedKeys),
}

impl<'a> Operand<'a> {
    pub(in crate::local_primitives) fn new(view: KeyView<'a>, rows: usize) -> Result<Self> {
        if view.len() != rows {
            return Err(failed("matched expression row count changed"));
        }
        Ok(match IntegerKey::from_view(view, rows)? {
            Some(values) => Self::Flat(values),
            None => Self::Segmented(view),
        })
    }

    /// Reuse the same selected and null-extended coordinates for a later
    /// join key. A different physical type still needs exact key equality.
    pub(in crate::local_primitives) fn probe(
        batch: &'a impl super::ProbeRows,
    ) -> Result<Option<Self>> {
        let view = batch.first_key()?;
        match view {
            KeyView::Direct(_) => Ok(IntegerKey::from_view(view, batch.len())?.map(Self::Flat)),
            KeyView::Matched { segments, .. } | KeyView::Nullable { segments, .. }
                if segments.signed_i64() =>
            {
                Self::new(view, batch.len()).map(Some)
            }
            _ => Ok(None),
        }
    }

    /// Bind validated signed owners to their original coordinates.
    /// Each matched pair can use these views without a new gather.
    pub(in crate::local_primitives) fn source(
        parts: &'a SegmentedKeys,
        rows: usize,
    ) -> Result<Option<Self>> {
        if let Some(key) = parts.single() {
            return Ok(IntegerKey::from_view(KeyView::Direct(key), rows)?.map(Self::Flat));
        }
        Ok(parts.signed_i64().then_some(Self::Source(parts)))
    }

    #[inline]
    pub(in crate::local_primitives) fn value(&self, row: usize) -> Result<Option<i64>> {
        let (key, index) = match self {
            Self::Flat(key) => return Ok(key.value(row)),
            Self::Segmented(view) => view.at(row)?,
            Self::Source(parts) => parts.locate(row)?,
            Self::Selected(parts) => parts.locate(row)?,
        };
        let KeyColumn::Numeric(owner) = key else {
            return match key {
                KeyColumn::Null(_) => Ok(None),
                _ => Err(failed("matched expression operand is not numeric")),
            };
        };
        let (values, valid) = owner
            .i64_values_with_validity()
            .ok_or_else(|| failed("matched expression operand is not a signed 64-bit integer"))?;
        Ok(valid.value(index).then(|| values[index]))
    }
}

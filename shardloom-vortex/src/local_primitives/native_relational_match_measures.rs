//! Per-page projection over exact match coordinates. Only calculated
//! measures need new value buffers. The inputs retain their original
//! owner, selection and validity until the existing aggregate consumes them.

use super::{
    BoundKeys, IntegerKey, KeyColumn, KeyView, NativeExecutionContext, Origin, ReservedVec, Result,
    Rows, failed, result_batch,
};
use crate::local_primitives::native_relational_expression::{keys, signed_binary};
use shardloom_core::BinaryOp;
use vortex::array::{dtype::DType, memory::HostMemorySessionExt as _};

#[derive(Clone, Copy)]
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

    // Complete each projected expression in declaration order before
    // interning any groups or updating state. An unused computed field
    // remains observable if it would fail in ordinary projection.
    pub(in crate::local_primitives) fn evaluate(
        &self,
        input: &BoundKeys<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ReservedVec<KeyColumn>>> {
        if self.calculations.values.is_empty() {
            return Ok(None);
        }
        let mut columns =
            ReservedVec::with_capacity(context.memory(), self.calculations.values.len())?;
        for calc in &self.calculations.values {
            context.check_cancelled()?;
            let rows = input.len();
            let left = Operand::new(input.measure(calc.left)?, rows)?;
            let right = Operand::new(input.measure(calc.right)?, rows)?;
            let result = result_batch::build_numeric_column(
                &calc.dtype,
                rows,
                &context.native_session().host_allocator(),
                |row| {
                    if row.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    match (left.value(row)?, right.value(row)?) {
                        (Some(a), Some(b)) => signed_binary(a, calc.op, b).map(Some),
                        _ => Ok(None),
                    }
                },
            )?;
            columns.values.push(keys(&result, context)?);
        }
        Ok(Some(columns))
    }
}

enum Operand<'a> {
    Flat(IntegerKey<'a>),
    Segmented(KeyView<'a>),
}

impl<'a> Operand<'a> {
    fn new(view: KeyView<'a>, rows: usize) -> Result<Self> {
        if view.len() != rows {
            return Err(failed("matched expression row count changed"));
        }
        Ok(match IntegerKey::from_view(view, rows)? {
            Some(values) => Self::Flat(values),
            None => Self::Segmented(view),
        })
    }

    #[inline]
    fn value(&self, row: usize) -> Result<Option<i64>> {
        match self {
            Self::Flat(key) => Ok(key.value(row)),
            Self::Segmented(view) => {
                let (key, index) = view.at(row)?;
                let KeyColumn::Numeric(owner) = key else {
                    return match key {
                        KeyColumn::Null(_) => Ok(None),
                        _ => Err(failed("matched expression operand is not numeric")),
                    };
                };
                let (values, valid) = owner.i64_values_with_validity().ok_or_else(|| {
                    failed("matched expression operand is not a signed 64-bit integer")
                })?;
                Ok(valid.value(index).then(|| values[index]))
            }
        }
    }
}

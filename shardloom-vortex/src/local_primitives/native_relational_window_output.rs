//! Restore analytical results in input order and deliver bounded native columns.

use super::{
    Aggregate, Function, PeerRow, Window, failed, frame, native_relational_order, ranking_value,
    result_batch, vortex_error,
};
use crate::{
    local_primitives::{
        native_capacity::ReservedVec, native_collection_ordinals,
        native_relational_batch::SourceRow,
    },
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use shardloom_exec::live_memory::LiveMemoryPool;
use vortex::array::{
    ArrayRef,
    arrays::StructArray,
    dtype::{DType, FieldNames},
    memory::HostMemorySessionExt as _,
    validity::Validity,
};

#[path = "native_relational_window_prefix.rs"]
mod prefix;
#[path = "native_relational_window_retained.rs"]
mod retained;
pub(super) use retained::Writer;

impl Window<'_> {
    fn collection_output(
        &self,
        index: usize,
        source: &native_collection_ordinals::Resident,
        range: std::ops::Range<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let frame = self.spec.frames[index]
            .as_ref()
            .ok_or_else(|| failed("collection window frame is absent"))?;
        let column = frame
            .column
            .as_deref()
            .ok_or_else(|| failed("collection window column is absent"))?;
        let ordinals = source.output(range, context)?;
        native_collection_ordinals::gather(
            &ordinals,
            &self.spec.fields[self.spec.columns.len() + index].1,
            frame.separator.as_deref(),
            |rows, dtype| {
                self.table
                    .gather(rows, false, context)?
                    .column(column, dtype, context)
            },
            context,
        )
    }

    pub(super) fn output(
        &self,
        rows: native_relational_order::Rows<'_>,
        slots: native_relational_order::Rows<'_>,
        values: &[Values],
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let full_range = || match rows {
            native_relational_order::Rows::Range { first, len } => Ok(first..first + len),
            _ => Err(failed("window source output requires a contiguous range")),
        };
        let mut columns = ReservedVec::new(context.memory())?;
        columns.reserve(self.spec.fields.len())?;
        if !self.spec.columns.is_empty() {
            // Window calculations use partition order, but the carried input
            // fields are always delivered in their original row order.
            let input = self.table.gather_ordered(rows, context)?;
            for (name, (_, dtype)) in self.spec.columns.iter().zip(&self.spec.fields) {
                columns.values.push(input.column(name, dtype, context)?);
            }
        }
        for (index, (function, values)) in self.spec.functions.iter().zip(values).enumerate() {
            context.check_cancelled()?;
            let dtype = &self.spec.fields[self.spec.columns.len() + index].1;
            columns.values.push(match (function, values) {
                (_, Values::Sources(source)) => {
                    self.collection_output(index, source, full_range()?, context)?
                }
                (_, Values::Source(source)) => {
                    let column = match function {
                        Function::Lag { column, .. }
                        | Function::Lead { column, .. }
                        | Function::Fill { column, .. } => column.as_str(),
                        Function::Framed(_) => self.spec.frames[index]
                            .as_ref()
                            .and_then(|frame| frame.column.as_deref())
                            .ok_or_else(|| failed("framed value selection has no source column"))?,
                        _ => return Err(failed("window selection storage has no source function")),
                    };
                    self.table
                        .gather(&source.values[full_range()?], true, context)?
                        .column(column, dtype, context)?
                }
                (_, Values::Integer { values, .. }) => result_batch::build_numeric_column::<i64>(
                    dtype,
                    rows.len(),
                    &context.native_session().host_allocator(),
                    |row| {
                        i64::try_from(values.values[slots.at(row)])
                            .map(Some)
                            .map_err(vortex_error)
                    },
                )?,
                (_, Values::Count(values)) => result_batch::build_numeric_column::<u64>(
                    dtype,
                    rows.len(),
                    &context.native_session().host_allocator(),
                    |row| Ok(Some(values.values[slots.at(row)])),
                )?,
                (_, Values::Fraction { values, .. }) => {
                    float_column(dtype, rows.len(), context, |row| {
                        Some(values.values[slots.at(row)])
                    })?
                }
                (_, Values::NullableFraction { values, .. }) => {
                    float_column(dtype, rows.len(), context, |row| values.get(slots.at(row)))?
                }
                (_, Values::Decimal(values)) => {
                    let DType::Decimal(decimal, _) = dtype else {
                        return Err(failed("window decimal output lost its metadata"));
                    };
                    result_batch::build_column_with_float_policy(
                        dtype,
                        rows.len(),
                        &context.native_session().host_allocator(),
                        context.float_policy(),
                        |row| {
                            Ok(values
                                .get(slots.at(row))
                                .map_or(result_batch::Value::Null, |value| {
                                    result_batch::Value::Decimal(value, *decimal)
                                }))
                        },
                    )?
                }
            });
        }
        let (columns, _ownership) = columns.into_parts();
        StructArray::try_new(
            self.spec
                .fields
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<FieldNames>(),
            columns,
            rows.len(),
            Validity::NonNullable,
        )
        .map_err(vortex_error)
        .map(vortex::array::IntoArray::into_array)
    }
}

pub(super) enum Values {
    Integer {
        values: ReservedVec<u64>,
        outside_i64: usize,
    },
    Fraction {
        values: ReservedVec<f64>,
        nonfinite: usize,
    },
    Source(ReservedVec<SourceRow>),
    Sources(native_collection_ordinals::Resident),
    Count(ReservedVec<u64>),
    NullableFraction {
        values: Nullable<f64>,
        nonfinite: usize,
    },
    Decimal(Nullable<i128>),
}

// Every numeric buffer starts at zero. Keep the exact number of values
// that prevent bounded publication. The normal case reads no old cell.
// Remember exceptions without moving conversion errors to evaluation order.
fn replace_exception(count: &mut usize, invalid: bool, was_invalid: impl FnOnce() -> bool) {
    if *count != 0 && was_invalid() {
        *count -= 1;
    }
    if invalid {
        *count += 1;
    }
}

impl Values {
    pub(super) fn new(
        function: &Function,
        frame: Option<&frame::Spec>,
        rows: usize,
        memory: &LiveMemoryPool,
    ) -> Result<Self> {
        Ok(match function {
            Function::Framed(_) => {
                let frame = frame.ok_or_else(|| failed("framed function has no bound frame"))?;
                match frame.function {
                    frame::Function::Aggregate(function) if function.is_collection() => {
                        Self::Sources(native_collection_ordinals::Resident::new(rows, memory)?)
                    }
                    frame::Function::Aggregate(function) if function.is_moment() => {
                        Self::NullableFraction {
                            values: Nullable::new(rows, memory)?,
                            nonfinite: 0,
                        }
                    }
                    frame::Function::Aggregate(Aggregate::Count | Aggregate::CountDistinct) => {
                        Self::Count(filled(rows, 0, memory)?)
                    }
                    frame::Function::Aggregate(
                        Aggregate::Sum
                        | Aggregate::Avg
                        | Aggregate::SumDistinct
                        | Aggregate::AvgDistinct
                        | Aggregate::Median
                        | Aggregate::QuantileCont,
                    ) if frame.decimal.is_some() => Self::Decimal(Nullable::new(rows, memory)?),
                    frame::Function::Aggregate(
                        Aggregate::Sum
                        | Aggregate::Avg
                        | Aggregate::SumDistinct
                        | Aggregate::AvgDistinct
                        | Aggregate::Median
                        | Aggregate::QuantileCont,
                    ) => Self::NullableFraction {
                        values: Nullable::new(rows, memory)?,
                        nonfinite: 0,
                    },
                    _ => Self::Source(filled(rows, SourceRow::default(), memory)?),
                }
            }
            Function::Fill {
                method: crate::relational_query::VortexRelationalFillMethod::Linear,
                ..
            } => Self::NullableFraction {
                values: Nullable::new(rows, memory)?,
                nonfinite: 0,
            },
            Function::Lag { .. } | Function::Lead { .. } | Function::Fill { .. } => {
                Self::Source(filled(rows, SourceRow::default(), memory)?)
            }
            Function::PercentRank | Function::CumeDist => Self::Fraction {
                values: filled(rows, 0.0, memory)?,
                nonfinite: 0,
            },
            _ => Self::Integer {
                values: filled(rows, 0, memory)?,
                outside_i64: 0,
            },
        })
    }

    pub(super) fn set_frame(&mut self, row: usize, value: frame::Value) -> Result<()> {
        match (self, value) {
            (
                Self::Integer {
                    values,
                    outside_i64,
                },
                frame::Value::Integer(value),
            ) => {
                replace_exception(outside_i64, i64::try_from(value).is_err(), || {
                    i64::try_from(values.values[row]).is_err()
                });
                values.values[row] = value;
            }
            (Self::Count(values), frame::Value::Count(value)) => values.values[row] = value,
            (Self::Fraction { values, nonfinite }, frame::Value::Float(Some(value))) => {
                replace_exception(nonfinite, !value.is_finite(), || {
                    !values.values[row].is_finite()
                });
                values.values[row] = value;
            }
            (Self::NullableFraction { values, nonfinite }, frame::Value::Float(value)) => {
                replace_exception(nonfinite, value.is_some_and(|v| !v.is_finite()), || {
                    values.get(row).is_some_and(|v| !v.is_finite())
                });
                values.set(row, value);
            }
            (Self::Decimal(values), frame::Value::Decimal(value)) => values.set(row, value),
            (Self::Source(values), frame::Value::Source(value)) => {
                values.values[row] = SourceRow::new(value)?;
            }
            (Self::Sources(values), frame::Value::Sources(value)) => {
                values.set(row, &value.values)?;
            }
            _ => {
                return Err(failed(
                    "framed value disagrees with its bound output storage",
                ));
            }
        }
        Ok(())
    }
}
impl Writer<'_> {
    pub(super) fn set(
        &mut self,
        index: usize,
        function: &Function,
        at: PeerRow,
        rows: native_relational_order::Rows<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let value = ranking_value(function, at)?.map_source(
            |position| {
                rows.get(position)
                    .ok_or_else(|| failed("selected window position exceeds its partition"))
            },
            context,
        )?;
        self.set_frame(index, rows.at(at.position), value)
    }
}

fn filled<T: Clone>(rows: usize, value: T, memory: &LiveMemoryPool) -> Result<ReservedVec<T>> {
    let mut values = ReservedVec::new(memory)?;
    values.reserve(rows)?;
    values.values.resize(rows, value);
    Ok(values)
}

fn float_column(
    dtype: &DType,
    len: usize,
    context: &NativeExecutionContext<'_>,
    get: impl Fn(usize) -> Option<f64>,
) -> Result<ArrayRef> {
    result_batch::build_numeric_column::<f64>(
        dtype,
        len,
        &context.native_session().host_allocator(),
        |row| {
            let value = get(row);
            if let Some(number) = value {
                result_batch::validate_numeric_output(number, context.float_policy())?;
            }
            Ok(value)
        },
    )
}

/// Partition traversal can write every result out of order. Keep one bit
/// per optional value while restoring the input ordinals. The final builder
/// owns each delivered batch, so a small result cannot pin all this storage.
pub(super) struct Nullable<T> {
    values: ReservedVec<T>,
    validity: ReservedVec<u8>,
}

impl<T: Copy + Default> Nullable<T> {
    fn new(rows: usize, memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            values: filled(rows, T::default(), memory)?,
            validity: filled(rows.div_ceil(8), 0, memory)?,
        })
    }

    fn set(&mut self, row: usize, value: Option<T>) {
        let byte = &mut self.validity.values[row / 8];
        let mask = 1_u8 << (row % 8);
        // A companion can be evaluated again to restore diagnostic order.
        // Replacement must also clear a previously written value and bit.
        if let Some(value) = value {
            *byte |= mask;
            self.values.values[row] = value;
        } else {
            *byte &= !mask;
            self.values.values[row] = T::default();
        }
    }

    fn get(&self, row: usize) -> Option<T> {
        vortex::buffer::get_bit(&self.validity.values, row).then(|| self.values.values[row])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_nullable_storage_charges_value_and_validity_and_replaces_both() {
        const ROWS: usize = 8197;
        let bytes = u64::try_from(ROWS * size_of::<f64>() + ROWS.div_ceil(8)).unwrap();
        let memory = LiveMemoryPool::new(bytes).unwrap();
        let extra = memory.reserve(1).unwrap();
        assert!(Nullable::<f64>::new(ROWS, &memory).is_err());
        assert_eq!(memory.snapshot().reserved_bytes, 1);
        drop(extra);
        let mut values = Nullable::<f64>::new(ROWS, &memory).unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, bytes);
        for row in (0..ROWS).rev() {
            assert!(values.get(row).is_none());
            values.set(
                row,
                Some(f64::from_bits(
                    0x7ff8_0000_0000_0000 | u64::try_from(row).unwrap(),
                )),
            );
        }
        for row in (0..ROWS).step_by(3) {
            values.set(row, None);
        }
        for row in 0..ROWS {
            let bits = 0x7ff8_0000_0000_0000 | u64::try_from(row).unwrap();
            assert_eq!(
                values.get(row).map(f64::to_bits),
                (!row.is_multiple_of(3)).then_some(bits)
            );
        }
        values.set(8, Some(-0.0));
        assert_eq!(values.get(8).unwrap().to_bits(), (-0.0_f64).to_bits());
        drop(values);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        let mut decimal = Nullable::<i128>::new(19, &memory).unwrap();
        for (row, value) in [(7, i128::MIN), (8, i128::MAX), (18, 0)] {
            decimal.set(row, Some(value));
            assert_eq!(decimal.get(row), Some(value));
        }
        decimal.set(7, None);
        assert_eq!(decimal.get(7), None);
        assert_eq!(decimal.get(8), Some(i128::MAX));
        drop(decimal);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

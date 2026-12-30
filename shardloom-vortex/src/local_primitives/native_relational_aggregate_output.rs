//! Complete one bounded batch from group ordinals and their admitted state.
//! Grouped and scalar output share the same result buffers and consumer.

use super::{
    Aggregate, ArrayRef, DType, DecimalDType, FieldNames, Function, Measure,
    NativeExecutionContext, Nullability, PType, ReservedVec, Result, RowSet, StructArray, Validity,
    Value, failed, final_value, native_payload, result_batch, vortex_error,
};
use crate::local_primitives::native_relational_order::Rows;
use std::ops::Range;
use vortex::array::{IntoArray as _, memory::HostMemorySessionExt as _};

#[derive(Clone, Copy)]
pub(super) enum Total {
    Number(Option<f64>),
    Decimal(Option<i128>),
}

impl Total {
    pub(super) fn checked(dtype: &DType, value: Value<'_>, required: bool) -> Option<Self> {
        match (dtype, value) {
            (DType::Primitive(PType::F64, _), Value::Float(v)) if v.is_finite() => {
                Some(Self::Number(Some(v)))
            }
            (DType::Decimal(dtype, _), Value::Decimal(v, actual))
                if Value::decimal_fits(v, actual, *dtype) =>
            {
                Some(Self::Decimal(Some(v)))
            }
            (DType::Decimal(..), Value::Null) if !required => Some(Self::Decimal(None)),
            (DType::Primitive(PType::F64, _), Value::Null) if !required => Some(Self::Number(None)),
            _ => None,
        }
    }
}

/// A count slot has the same owner during ordering and publication.
/// Keep the contiguous page copy when the consumer requests a range.
pub(super) enum CompletedCounts<'a> {
    Pages(super::compact::CountColumn<'a>),
    Records {
        states: &'a [super::State],
        width: usize,
        slot: usize,
    },
}

impl CompletedCounts<'_> {
    pub(super) fn at(&self, group: usize) -> u64 {
        match self {
            Self::Pages(column) => column.at(group),
            Self::Records {
                states,
                width,
                slot,
            } => states[group * width + slot].count,
        }
    }

    fn copy_into(&self, groups: Rows<'_>, output: &mut [u64]) {
        if let (Self::Pages(column), Rows::Range { first, .. }) = (self, groups) {
            column.copy_into(first, output);
        } else {
            for (value, group) in output.iter_mut().zip(groups.iter()) {
                *value = self.at(group);
            }
        }
    }
}

impl Aggregate<'_> {
    pub(super) fn completed_counts(&self, slot: usize) -> Result<CompletedCounts<'_>> {
        match &self.compact {
            Some(table) => table.count_column(slot).map(CompletedCounts::Pages),
            None => Ok(CompletedCounts::Records {
                states: &self.states.values,
                width: self.spec.measures.len(),
                slot,
            }),
        }
    }

    pub(in crate::local_primitives) fn finish(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        self.finish_with_prefix(None, context, batch_rows, consume)
    }

    pub(in crate::local_primitives) fn finish_with_prefix(
        &self,
        prefix: Option<&super::CompletedPrefix>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        #[cfg(test)]
        let _cost = crate::local_primitives::native_relational_grouped_cost::scope(
            crate::local_primitives::native_relational_grouped_cost::Phase::Finalization,
        );
        let positions = prefix
            .map(|order| self.select_groups(order, context))
            .transpose()?
            .flatten();
        let rows = positions.as_ref().map_or_else(
            || Rows::all(self.groups.as_ref().map_or(1, RowSet::rows)),
            |order| order.rows(),
        );
        self.finish_rows(rows, context, batch_rows, consume)
    }

    /// Subranges are only lent for exact scalar measures. Ordered and
    /// collection measures always finish through their complete directory.
    pub(super) fn finish_rows(
        &self,
        rows: Rows<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let count = rows.len();
        let collection_comparisons_prevalidated = if let Some(collections) = &self.collections {
            collections.order_domains_prevalidated(&self.spec, &self.distinct.values, context)?
        } else {
            false
        };
        for start in (0..count).step_by(batch_rows) {
            context.check_cancelled()?;
            let end = count.min(start.saturating_add(batch_rows));
            let batch = rows.slice(start..end);
            let mut columns = ReservedVec::new(context.memory())?;
            columns.reserve(self.spec.fields.len())?;
            if let Some(groups) = &self.groups {
                let gather = match batch {
                    Rows::Range { first, len } => groups.source_range(first..first + len)?,
                    _ => groups.table().gather_ordered(batch, context)?,
                };
                for (name, dtype) in self.spec.groups.iter() {
                    columns.values.push(gather.column(name, dtype, context)?);
                }
            }
            let mut decimal_index = 0;
            for (index, measure) in self.spec.measures.iter().enumerate() {
                if measure.function.is_ordered_value() {
                    columns.values.push(self.finish_ordered(
                        index,
                        measure,
                        start..end,
                        collection_comparisons_prevalidated,
                        context,
                    )?);
                    continue;
                }
                if native_payload::is_nested(&measure.dtype) {
                    let extrema = self
                        .nested_extrema
                        .as_ref()
                        .ok_or_else(|| failed("nested aggregate state absent"))?;
                    columns.values.push(native_payload::retained_column(
                        &measure.dtype,
                        end - start,
                        context,
                        |row| {
                            let state = extrema
                                .values
                                .get((start + row) * self.spec.measures.len() + index)
                                .ok_or_else(|| failed("nested aggregate state index absent"))?;
                            Ok(state.as_ref().map(|extreme| extreme.array.clone()))
                        },
                    )?);
                    continue;
                }
                let decimal = measure.decimal_source.map(|source| {
                    let index = decimal_index;
                    decimal_index += 1;
                    (index, source)
                });
                columns
                    .values
                    .push(self.finish_scalar_column(index, measure, batch, decimal, context)?);
            }
            let (columns, _ownership) = columns.into_parts();
            let output = StructArray::try_new(
                self.spec
                    .fields
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<FieldNames>(),
                columns,
                end - start,
                Validity::NonNullable,
            )
            .map_err(vortex_error)?
            .into_array();
            #[cfg(test)]
            let downstream_cost = crate::local_primitives::native_relational_grouped_cost::scope(
                crate::local_primitives::native_relational_grouped_cost::Phase::DownstreamExcluded,
            );
            consume(output)?;
            #[cfg(test)]
            drop(downstream_cost);
            context.check_cancelled()?;
        }
        Ok(())
    }

    fn finish_scalar_column(
        &self,
        index: usize,
        measure: &Measure,
        groups: Rows<'_>,
        decimal: Option<(usize, DecimalDType)>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let slot = self.canonical_slot(index);
        if decimal.is_none()
            && matches!(measure.function, Function::Count | Function::CountDistinct)
            && measure.dtype == DType::Primitive(PType::U64, Nullability::NonNullable)
        {
            return self.finish_counts(slot, measure, groups, context);
        }
        result_batch::build_column_with_float_policy(
            &measure.dtype,
            groups.len(),
            &context.native_session().host_allocator(),
            context.float_policy(),
            |row| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                self.finish_scalar_value(slot, groups.at(row), measure, decimal, context)
            },
        )
    }

    /// Selection and publication must see the same final precision,
    /// rounding, integer-to-float conversion and empty-group semantics.
    pub(super) fn finish_scalar_value(
        &self,
        slot: usize,
        group: usize,
        measure: &Measure,
        decimal: Option<(usize, DecimalDType)>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Value<'_>> {
        if let Some((index, source)) = decimal {
            let totals = self
                .decimal_totals
                .as_ref()
                .ok_or_else(|| failed("decimal aggregate state absent"))?;
            let DType::Decimal(output, _) = measure.dtype else {
                return Err(failed("decimal aggregate output type changed"));
            };
            return totals.values[group * self.decimal_width + index]
                .finish_with(
                    source,
                    measure.function.is_average(),
                    measure.decimal_output,
                )
                .map(|value| value.map_or(Value::Null, |value| Value::Decimal(value, output)));
        }
        self.finish_numeric(slot, group, measure, context)
    }

    fn finish_counts(
        &self,
        slot: usize,
        measure: &Measure,
        groups: Rows<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let column = self.completed_counts(slot)?;
        let allocator = context.native_session().host_allocator();
        result_batch::build_primitive_buffers::<u64>(
            &measure.dtype,
            groups.len(),
            &allocator,
            |output, _| {
                let mut first = 0;
                for block in output.chunks_mut(1024) {
                    context.check_cancelled()?;
                    column.copy_into(groups.slice(first..first + block.len()), block);
                    first += block.len();
                }
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|counts| {
                    counts.aggregate_typed_count_outputs += output.len() as u64;
                });
                Ok(())
            },
        )
    }

    fn finish_ordered(
        &self,
        index: usize,
        measure: &Measure,
        groups: Range<usize>,
        collection_comparisons_prevalidated: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        if measure.function.is_collection() {
            let retained = match &self.distinct.values[index] {
                Some(super::Distinct::Rows(rows)) => Some(rows.table()),
                Some(
                    super::Distinct::Integer(_)
                    | super::Distinct::GroupedInteger(_)
                    | super::Distinct::SetCount(_),
                ) => {
                    return Err(failed("collection requires retained values"));
                }
                None => None,
            };
            self.collections
                .as_ref()
                .ok_or_else(|| failed("collection aggregate state is absent"))?
                .finish(
                    index,
                    measure,
                    groups,
                    retained,
                    collection_comparisons_prevalidated,
                    context,
                )
        } else {
            self.selections
                .as_ref()
                .ok_or_else(|| failed("selector aggregate state is absent"))?
                .finish(index, measure, groups, context)
        }
    }

    fn finish_numeric(
        &self,
        index: usize,
        group: usize,
        measure: &Measure,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Value<'_>> {
        #[cfg(all(test, debug_assertions))]
        if matches!(measure.function, Function::Count | Function::CountDistinct) {
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.aggregate_scalar_count_outputs += 1;
            });
        }
        if let Some(table) = &self.compact {
            return table.finish(index, group, measure.function);
        }
        if measure.function.uses_statistics() {
            return self
                .statistics
                .as_ref()
                .ok_or_else(|| failed("statistical aggregate state is absent"))?
                .finish(index, group, measure.function)
                .map(|value| value.map_or(Value::Null, Value::Float));
        }
        if measure.function.is_quantile() {
            return self
                .quantiles
                .as_ref()
                .ok_or_else(|| failed("quantile aggregate state is absent"))?
                .finish(index, group, measure, context);
        }
        final_value(
            &self.states.values[group * self.spec.measures.len() + index],
            measure,
        )
    }
}

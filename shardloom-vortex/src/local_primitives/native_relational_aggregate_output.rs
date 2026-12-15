//! Complete one bounded batch from group ordinals and their admitted state.
//! Grouped and scalar output share the same result buffers and consumer.

use super::{
    Aggregate, ArrayRef, DType, DecimalDType, FieldNames, Function, Measure,
    NativeExecutionContext, Nullability, PType, ReservedVec, Result, RowSet, StructArray, Validity,
    Value, failed, final_value, native_payload, result_batch, vortex_error,
};
use std::ops::Range;
use vortex::array::{IntoArray as _, memory::HostMemorySessionExt as _};

impl Aggregate<'_> {
    pub(in crate::local_primitives) fn finish(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        #[cfg(test)]
        let _cost = crate::local_primitives::native_relational_grouped_cost::scope(
            crate::local_primitives::native_relational_grouped_cost::Phase::Finalization,
        );
        let count = self.groups.as_ref().map_or(1, RowSet::rows);
        let collection_comparisons_prevalidated = if let Some(collections) = &self.collections {
            collections.order_domains_prevalidated(&self.spec, context)?
        } else {
            false
        };
        for start in (0..count).step_by(batch_rows) {
            context.check_cancelled()?;
            let end = count.min(start.saturating_add(batch_rows));
            let mut columns = ReservedVec::new(context.memory())?;
            columns.reserve(self.spec.fields.len())?;
            if let Some(groups) = &self.groups {
                // Group ordinals are dense and follow first occurrence. The
                // endpoints describe the batch even across source segments.
                let gather = groups.source_range(start..end)?;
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
                columns.values.push(self.finish_scalar_column(
                    index,
                    measure,
                    start..end,
                    decimal,
                    context,
                )?);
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
        groups: Range<usize>,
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
                let group = groups.start + row;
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
                        .map(|value| {
                            value.map_or(Value::Null, |value| Value::Decimal(value, output))
                        });
                }
                self.finish_numeric(slot, group, measure, context)
            },
        )
    }

    fn finish_counts(
        &self,
        slot: usize,
        measure: &Measure,
        groups: Range<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let column = self
            .compact
            .as_ref()
            .map(|table| table.count_column(slot))
            .transpose()?;
        let allocator = context.native_session().host_allocator();
        result_batch::build_primitive_buffers::<u64>(
            &measure.dtype,
            groups.len(),
            &allocator,
            |output, _| {
                let mut first = groups.start;
                for block in output.chunks_mut(1024) {
                    context.check_cancelled()?;
                    if let Some(column) = &column {
                        column.copy_into(first, block);
                    } else {
                        for (row, value) in block.iter_mut().enumerate() {
                            *value = self.states.values
                                [(first + row) * self.spec.measures.len() + slot]
                                .count;
                        }
                    }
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
            self.collections
                .as_ref()
                .ok_or_else(|| failed("collection aggregate state is absent"))?
                .finish(
                    index,
                    measure,
                    groups,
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
        if measure.function.is_moment() {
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

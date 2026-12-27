//! Produce the same source positions and bound key record on each worker.
//! Payload selection and output order still belong to the one consumer.

use super::super::{BATCH_ROWS, scan_parallel::PrefixPartial};
use super::{
    ArrayRef, Consumer, NativeExecutionContext, Result, add, column, failed,
    native_relational_sort, positions, record,
};

/// Only direct, unfiltered mappings can drop the physical key columns
/// from the second read. Resolve aliases once before any range starts.
pub(in crate::local_primitives::prepared_relational) struct KeyProgram {
    prefix: native_relational_sort::PrefixProgram,
    physical: Vec<String>,
    pub(in crate::local_primitives::prepared_relational) workspace: u64,
}

pub(in crate::local_primitives::prepared_relational) struct KeyPartial {
    prefix: PrefixPartial,
    batches: u64,
    data_scans: u64,
    rows: u64,
}

impl KeyProgram {
    pub(super) fn bind(
        consumer: &mut Consumer<'_, '_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        if consumer.predicate.is_some() || consumer.program.computed() {
            return Ok(None);
        }
        let sort = consumer
            .rank
            .as_mut()
            .ok_or_else(|| failed("ranking already completed"))?;
        let Some(workspace) = sort.range_cost(BATCH_ROWS, context)? else {
            return Ok(None);
        };
        let physical = consumer
            .rank_spec
            .fields
            .iter()
            .filter(|(name, _)| name != consumer.position_name)
            .map(|(name, _)| {
                let index = consumer
                    .output_spec
                    .fields
                    .iter()
                    .position(|(n, _)| n == name)
                    .ok_or_else(|| failed("ranked key mapping is absent"))?;
                consumer.program.physical_at(index).map(str::to_owned)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(Self {
            prefix: sort.share(context)?,
            physical,
            workspace,
        }))
    }

    pub(in crate::local_primitives::prepared_relational) fn start(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<KeyPartial> {
        Ok(KeyPartial {
            prefix: PrefixPartial::begin(&self.prefix, context)?,
            batches: 0,
            rows: 0,
            data_scans: 0,
        })
    }

    pub(in crate::local_primitives::prepared_relational) fn consume(
        &self,
        partial: &mut KeyPartial,
        array: &ArrayRef,
        first_row: u64,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let mut columns = Vec::with_capacity(self.physical.len() + 1);
        for name in &self.physical {
            columns.push(column(array, name)?);
        }
        columns.push(positions(array, first_row, context)?);
        let ranked = record(self.prefix.fields(), columns, array.len())?;
        partial.prefix.consume(ranked, context)?;
        partial.batches += 1;
        partial.data_scans += u64::from(!array.is_empty());
        partial.rows = partial
            .rows
            .checked_add(array.len() as u64)
            .ok_or_else(|| failed("ranked row count overflow"))?;
        Ok(())
    }
}

impl KeyPartial {
    pub(super) fn merge(
        self,
        consumer: &mut Consumer<'_, '_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let metrics = consumer.metrics;
        let sort = consumer
            .rank
            .as_mut()
            .ok_or_else(|| failed("ranking already completed"))?;
        self.prefix
            .merge_into(sort, &metrics.ordering, None, context)?;
        add(&metrics.scans_started, self.batches)?;
        add(&metrics.data_scans, self.data_scans)?;
        add(&metrics.scan_batches, self.batches)?;
        add(&metrics.scan_rows, self.rows)
    }
}

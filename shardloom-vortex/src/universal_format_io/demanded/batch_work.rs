//! Applied row geometry at compatibility decoder continuation boundaries.
//! Held chunks, dictionaries and stripe streams retain their separate owners.

use super::{PreparedColumnarSource, Result, chunks::SelectedChunks, failed};
use crate::native_work_sizing::ReaderCost;
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Schema};
use parquet::{
    arrow::ProjectionMask,
    file::metadata::{ColumnChunkMetaData, RowGroupMetaData},
};
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_exec::{
    adaptive_work::{AdaptiveWorkReport, AdaptiveWorkSizer, WorkCost, WorkLimits, WorkShape},
    live_memory::LiveMemoryPool,
};

pub(super) const MAX_ROWS: usize = 8192;

#[derive(Default)]
pub(super) struct Sizing(AdaptiveWorkSizer);

impl Sizing {
    pub(super) fn select(
        &self,
        memory: &LiveMemoryPool,
        cost: WorkCost,
        remaining: u64,
        maximum_rows: usize,
    ) -> Result<Option<WorkShape>> {
        // A known empty extent still follows the provider's EOF/validation
        // path. It does not need or certify an invented positive work unit.
        if remaining == 0 {
            return Ok(None);
        }
        self.0
            .select(
                "columnar_decode",
                memory.snapshot(),
                cost,
                WorkLimits {
                    min_units: 1,
                    max_units: remaining.min(maximum_rows as u64),
                    max_in_flight: 1,
                },
            )
            .map(Some)
    }

    /// Key retention is priced for a bounded number of windows. The
    /// physical group supplies complete flat batches up to the final tail.
    /// Leave the payload and ordinary decoder free to resize independently.
    /// A prior frame's observed width is only advice for resizable
    /// continuations. This fixed window was priced by the current group's
    /// physical projection before opening. Recheck that cost against the
    /// live pool without importing another group's feedback.
    pub(super) fn key_window(
        memory: &LiveMemoryPool,
        cost: WorkCost,
        remaining: u64,
    ) -> Result<Option<WorkShape>> {
        let rows = remaining.min(MAX_ROWS as u64);
        if rows == 0 {
            return Ok(None);
        }
        AdaptiveWorkSizer::default()
            .select(
                "columnar_decode",
                memory.snapshot(),
                cost,
                WorkLimits {
                    min_units: rows,
                    max_units: rows,
                    max_in_flight: 1,
                },
            )
            .map(Some)
    }

    pub(super) fn complete(&mut self, selected: WorkShape, batch: &RecordBatch) {
        self.0.complete(selected, Self::observed(batch));
    }

    pub(super) fn complete_extent(&mut self, selected: WorkShape, batch: &RecordBatch) {
        self.0.complete_extent(selected, Self::observed(batch));
    }

    fn observed(batch: &RecordBatch) -> Option<u64> {
        // Value spans guide future row geometry; retained page/dictionary
        // allocations and fixed array headers must not poison a short tail's
        // per-row observation. This observes no decoded values or predicates.
        super::super::work_sizing::observed_row_bytes(batch)
            .map(|bytes| bytes.saturating_mul(4).saturating_add(16))
    }

    pub(super) fn report(&self) -> AdaptiveWorkReport {
        self.0.report()
    }
}

/// Additional decode, alignment and native-intake overlap. This is a sizing
/// estimate, not a new memory grant or an allocator/RSS bound. The existing
/// provider workspace and returned-buffer reservations remain authoritative.
pub(super) fn cost(
    physical: &Schema,
    logical: &Schema,
    partitions: &[(String, Option<String>)],
) -> Result<WorkCost> {
    combined(
        super::super::work_sizing::schema_cost(physical, 8192, 2)?,
        alignment_cost(logical, partitions)?,
    )
}

pub(super) fn projected_cost(
    physical: &Schema,
    projection: &[usize],
    logical: Option<&Schema>,
    partitions: &[(String, Option<String>)],
) -> Result<WorkCost> {
    let decoded = super::super::work_sizing::projected_cost(physical, projection, 8192, 2)?;
    let target = match logical {
        Some(target) => alignment_cost(target, partitions)?,
        None => alignment_width(decoded, projection.len())?,
    };
    combined(decoded, target)
}

fn combined(mut cost: WorkCost, target: WorkCost) -> Result<WorkCost> {
    cost.fixed_bytes = cost
        .fixed_bytes
        .checked_add(target.fixed_bytes)
        .ok_or_else(|| failed("decoder batch metadata capacity overflow"))?;
    cost.bytes_per_unit = cost
        .bytes_per_unit
        .checked_add(target.bytes_per_unit)
        .ok_or_else(|| failed("decoder batch row capacity overflow"))?;
    Ok(cost)
}

fn alignment_width(mut cost: WorkCost, fields: usize) -> Result<WorkCost> {
    cost.fixed_bytes = cost
        .fixed_bytes
        .checked_add(
            (fields as u64)
                .checked_mul(4096)
                .ok_or_else(|| failed("alignment schema width overflow"))?,
        )
        .ok_or_else(|| failed("alignment metadata capacity overflow"))?;
    Ok(cost)
}

pub(super) fn alignment_cost(
    logical: &Schema,
    partitions: &[(String, Option<String>)],
) -> Result<WorkCost> {
    let mut cost = alignment_width(
        super::super::work_sizing::schema_cost(logical, 8192, 2)?,
        logical.fields().len(),
    )?;
    for field in logical.fields() {
        if let Some((_, Some(value))) = partitions.iter().find(|(name, _)| name == field.name()) {
            // Hive constants are known values, not average string-width guesses.
            cost.bytes_per_unit = cost
                .bytes_per_unit
                .checked_add(
                    (value.len() as u64)
                        .checked_mul(2)
                        .ok_or_else(|| failed("partition width overflow"))?,
                )
                .ok_or_else(|| failed("decoder batch row capacity overflow"))?;
        }
    }
    Ok(cost)
}

/// Reuse the decoder's row cost only where both the physical and logical
/// ordinals describe the same fixed-width fields. Dictionary children, name
/// remapping, and partition values may keep additional storage alive.
pub(super) fn fixed_projection(
    prepared: &PreparedColumnarSource,
    index: usize,
) -> Option<WorkCost> {
    let source = &prepared.source;
    let file = &source.files[index];
    if !source.collection.files[index].partitions.is_empty()
        || source.table.is_some()
        || prepared.projection.is_empty()
        || !prepared.projection.iter().all(|&i| {
            let Some(field) = file.schema.fields().get(i) else {
                return false;
            };
            let ty = field.data_type();
            (ty.primitive_width().is_some() || ty == &DataType::Boolean)
                && source.schema.fields().get(i) == Some(field)
                && file
                    .encoded_parquet
                    .as_ref()
                    .is_none_or(|encoded| encoded.schema().fields().get(i) == Some(field))
        })
    {
        return None;
    }
    projected_cost(&file.schema, &prepared.projection, None, &[]).ok()
}

/// Adjacent regions can overlap at a blocked send. Keep the largest batch
/// even when the next cursor opens on a different (larger) region.
#[derive(Default)]
pub(super) struct RegionCosts {
    cursor: u64,
    batch: u64,
    combined: Option<u64>,
}

impl RegionCosts {
    pub(super) fn include(&mut self, cursor: u64, cost: WorkCost, rows: u64) {
        let batch = cost.fixed_bytes.saturating_add(
            cost.bytes_per_unit
                .saturating_mul(rows.min(MAX_ROWS as u64)),
        );
        self.cursor = self.cursor.max(cursor);
        self.batch = self.batch.max(batch);
    }

    pub(super) fn opaque(&mut self, bytes: u64) {
        self.combined = Some(self.combined.unwrap_or(0).max(bytes));
    }

    pub(super) fn finish(self) -> ReaderCost {
        // A proof for one file cannot discharge the next file's owners.
        let separate = ReaderCost::Separate {
            cursor: self.cursor,
            batch: self.batch,
        };
        match self.combined {
            Some(bytes) => separate.live(1).max(bytes).into(),
            None => separate,
        }
    }
}

pub(super) fn column_chunks(
    prepared: &PreparedColumnarSource,
    cancellation: &CancellationToken,
) -> Result<ReaderCost> {
    let mut peak = RegionCosts {
        batch: 64 * 1024,
        ..RegionCosts::default()
    };
    for groups in prepared.row_groups.chunk_by(|a, b| a.file == b.file) {
        let index = groups[0].file;
        let file = prepared.source.parquet_file(index);
        let projection = prepared.source.projection_for(&file, &prepared.projection);
        let mask =
            ProjectionMask::roots(file.metadata.parquet_schema(), projection.iter().copied());
        let batch = fixed_projection(prepared, index);
        for group in groups {
            cancellation.check()?;
            let physical = file.metadata.metadata().row_group(group.index);
            let mut wire = 0_u64;
            let mut count = 0;
            let Ok(workspace) = selected_workspace(physical, &mask, |column| {
                wire = wire
                    .saturating_add(u64::try_from(column.compressed_size()).unwrap_or(u64::MAX));
                count += 1;
            }) else {
                // Preserve the ordinary reader's diagnostic in input order.
                return Ok(u64::MAX.into());
            };
            let held = workspace
                .saturating_add(wire)
                .saturating_add(SelectedChunks::directory_bytes(count).unwrap_or(u64::MAX));
            if let Some(cost) = batch {
                peak.include(held, cost, group.rows);
            } else {
                peak.opaque(held);
            }
        }
    }
    Ok(peak.finish())
}

/// Preserve the admitted Parquet page/decode envelope independently of the
/// next output-row target. Compressed buffers keep their own I/O leases.
pub(super) fn parquet_workspace(group: &RowGroupMetaData, mask: &ProjectionMask) -> Result<u64> {
    selected_workspace(group, mask, |_| {})
}

fn selected_workspace(
    group: &RowGroupMetaData,
    mask: &ProjectionMask,
    mut observe: impl FnMut(&ColumnChunkMetaData),
) -> Result<u64> {
    group
        .columns()
        .iter()
        .enumerate()
        .filter(|(i, _)| mask.leaf_included(*i))
        .try_fold(8192_u64, |sum, (_, column)| {
            observe(column);
            let size = u64::try_from(column.uncompressed_size()).map_err(failed)?;
            sum.checked_add(size)
                .ok_or_else(|| failed("decoder workspace overflow"))
        })
}

#[test]
fn fixed_key_geometry_does_not_inherit_a_prior_groups_width() {
    use arrow_array::StringArray;
    use std::sync::Arc;
    let mut sizing = Sizing::default();
    let narrow = WorkCost {
        fixed_bytes: 8192,
        bytes_per_unit: 128,
    };
    let memory = LiveMemoryPool::new(2 << 20).unwrap();
    let wide = RecordBatch::try_from_iter([(
        "k",
        Arc::new(StringArray::from(vec!["x".repeat(8192)])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let shape = Sizing::key_window(&memory, narrow, 1).unwrap().unwrap();
    sizing.complete(shape, &wide);
    // Ordinary work is resizable. Staged work already proved all window
    // costs from this projection and its physical value bounds.
    assert!(
        sizing
            .select(&memory, narrow, MAX_ROWS as u64, MAX_ROWS)
            .unwrap()
            .unwrap()
            .units()
            < MAX_ROWS as u64
    );
    let next = Sizing::key_window(&memory, narrow, MAX_ROWS as u64)
        .unwrap()
        .unwrap();
    assert_eq!(next.units(), MAX_ROWS as u64);
    assert_eq!(
        next.estimated_bytes_per_lane(),
        narrow.fixed_bytes + narrow.bytes_per_unit * MAX_ROWS as u64
    );
    assert!(
        Sizing::key_window(
            &LiveMemoryPool::new(64 << 10).unwrap(),
            narrow,
            MAX_ROWS as u64
        )
        .is_err()
    );
}

#[test]
fn mixed_reader_lifetimes_require_proof_for_every_region() {
    for first in [true, false] {
        let mut peak = RegionCosts::default();
        if first {
            peak.opaque(12);
        }
        peak.include(
            40,
            WorkCost {
                fixed_bytes: 10,
                bytes_per_unit: 1,
            },
            50,
        );
        if !first {
            peak.opaque(12);
        }
        assert_eq!(peak.finish(), ReaderCost::from(100));
    }
}

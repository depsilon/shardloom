//! Optional read-only directory of complete physical record groups.
//! Framing is a sizing hint only. The ordinary reader validates every block.
use super::{
    Arc, IndependentRead, NativeExecutionContext, PreparedColumnarSource, Result, SourceGroup,
    failed,
};
use crate::{local_primitives::native_capacity::ReservedVec, resident_session::LocalReadMetrics};
use std::sync::atomic::Ordering;

const MIN_BYTES: u64 = 64 << 10;
const MIN_WORKSPACE: u64 = 2 << 20;
// Bound both the optional memory and the number of random probes. Decline
// a stream of tiny frames before its directory competes with real work.
const MAX_BLOCKS: usize = 65_536;

impl PreparedColumnarSource {
    pub(super) fn record_ranges(
        self: &Arc<Self>,
        context: &NativeExecutionContext<'_>,
        directory_bytes: &mut u64,
        can_open: impl FnOnce(usize, u64) -> bool,
    ) -> Result<Option<IndependentRead>> {
        let [file] = self.source.files.as_slice() else {
            return Ok(None);
        };
        if self.max_rows.is_some()
            || self.source.table.is_some()
            || file.identity.generation.len < MIN_BYTES
        {
            return Ok(None);
        }
        let memory = context.memory();
        if !memory.owns(&self.metadata) {
            return Err(failed("independent input changed its memory owner"));
        }
        let Some(mut metadata) = memory.try_reserve(self.metadata.bytes())? else {
            return Ok(None);
        };
        if !can_open(2, MIN_WORKSPACE) {
            return Ok(None);
        }
        self.source
            .validate_generation_controlled(context.cancellation())?;
        let cost = super::super::batch_work::projected_cost(
            &self.source.schema,
            &self.projection,
            None,
            &self.source.collection.files[0].partitions,
        )?;
        let workspace = MIN_WORKSPACE.max(
            cost.fixed_bytes.saturating_add(
                cost.bytes_per_unit
                    .saturating_mul(super::super::batch_work::MAX_ROWS as u64),
            ),
        );
        let (groups, workspace) = if let Some(source) = &file.text {
            let Some((starts, stride)) = source.record_offsets() else {
                return Ok(None);
            };
            let Some(mut groups) = ReservedVec::try_with_capacity(memory, starts.len())? else {
                return Ok(None);
            };
            for (i, &offset) in starts.iter().enumerate() {
                let first = i * stride;
                groups.push(SourceGroup {
                    file: 0,
                    index: usize::try_from(offset).map_err(failed)?,
                    first_row: first as u64,
                    rows: (source.rows() - first).min(stride) as u64,
                })?;
            }
            (groups, workspace.saturating_add(source.replay_workspace()?))
        } else {
            let mut groups = ReservedVec::new(memory)?;
            let Some(workspace) =
                self.avro_blocks(context, &mut groups, directory_bytes, workspace)?
            else {
                return Ok(None);
            };
            (groups, workspace)
        };
        self.source
            .validate_generation_controlled(context.cancellation())?;
        if groups.values.len() < 2 {
            return Ok(None);
        }
        let (row_groups, mut credit) = groups.into_parts();
        metadata.absorb(&mut credit)?;
        Ok(Some(IndependentRead {
            source: Arc::new(Self {
                source: Arc::clone(&self.source),
                projection: self.projection.clone(),
                indexed_file_batches: Some(super::BatchDirectory::records(row_groups.len())),
                scope: self.scope,
                row_groups,
                max_rows: None,
                metadata,
                region_selection: self.region_selection,
                prefer_dictionary_on_miss: false,
            }),
            workspace: workspace.into(),
        }))
    }

    fn avro_blocks(
        &self,
        context: &NativeExecutionContext<'_>,
        groups: &mut ReservedVec<SourceGroup>,
        directory_bytes: &mut u64,
        workspace: u64,
    ) -> Result<Option<u64>> {
        let file = &self.source.files[0];
        let header = file.avro_header()?;
        if !matches!(
            header.compression(),
            Ok(None | Some(arrow_avro::compression::CompressionCodec::Snappy))
        ) {
            return Ok(None);
        }
        let _credit = context
            .memory()
            .reserve((size_of::<LocalReadMetrics>() + 2 * size_of::<usize>()) as u64)?;
        let metrics = Arc::new(LocalReadMetrics::default());
        let input =
            context.local_source_reader(Arc::clone(&file.identity), Arc::clone(&metrics))?;
        let mut offset = header.header_len();
        let mut first_row = 0_u64;
        let mut largest = 0;
        let mut probe = [0_u8; 25];
        while offset < input.len() {
            context.check_cancelled()?;
            if groups.values.len() == MAX_BLOCKS {
                return Ok(None);
            }
            let count =
                usize::try_from((input.len() - offset).min(probe.len() as u64)).map_err(failed)?;
            if directory_bytes.saturating_add(count as u64) > input.len() / 16 {
                return Ok(None);
            }
            input.read_exact_at(&mut probe[..count], offset)?;
            *directory_bytes = metrics.bytes.load(Ordering::Relaxed);
            // Invalid framing is left to the normal decoder in input order.
            // A late header must never mask an earlier checksum or field error.
            let Some((rows, wire, decoded)) = header.block_extent(&probe[..count]) else {
                return Ok(None);
            };
            let Some(end) = offset.checked_add(wire).filter(|&end| end <= input.len()) else {
                return Ok(None);
            };
            let (Ok(index), Some(next)) = (usize::try_from(offset), first_row.checked_add(rows))
            else {
                return Ok(None);
            };
            if rows == 0 || wire == 0 {
                return Ok(None);
            }
            // A worker temporarily owns compressed and inflated storage,
            // projected builders, handoff and its bounded sequential buffer.
            largest = largest.max(wire.saturating_add(decoded.saturating_mul(2)));
            groups.push(SourceGroup {
                file: 0,
                index,
                first_row,
                rows,
            })?;
            first_row = next;
            offset = end;
        }
        Ok(Some(workspace.saturating_add(largest)))
    }
}

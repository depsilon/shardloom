//! Give the native scan owner a bounded look ahead at selected payloads.
//! File-segment coalescing, generation checks, allocator credit and read
//! observations belong to the same provider that supplied the ordering keys.

use super::{
    NativeExecutionContext,
    segment_reuse::{ScanSegmentReuse, SegmentReusePolicy},
};
use shardloom_core::{Result, ShardLoomError};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
use std::{collections::BTreeSet, sync::Arc};
use vortex::{
    buffer::Alignment,
    error::vortex_err,
    file::{SegmentSpec, VortexFile},
    io::runtime::BlockingRuntime,
    layout::{LayoutChildType, LayoutRef, segments::SegmentId},
};

const DEFAULT_GAP_LIMIT_BYTES: u64 = 64 * 1024;
const DEFAULT_COALESCED_RANGE_LIMIT_BYTES: u64 = 4 * 1024 * 1024;
const DEFAULT_AMPLIFICATION_NUMERATOR: u64 = 4;
const DEFAULT_AMPLIFICATION_DENOMINATOR: u64 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SegmentPrefetchPolicy {
    pub(crate) gap_limit_bytes: u64,
    pub(crate) coalesced_range_limit_bytes: u64,
    pub(crate) read_amplification_numerator: u64,
    pub(crate) read_amplification_denominator: u64,
}

impl Default for SegmentPrefetchPolicy {
    fn default() -> Self {
        Self {
            gap_limit_bytes: DEFAULT_GAP_LIMIT_BYTES,
            coalesced_range_limit_bytes: DEFAULT_COALESCED_RANGE_LIMIT_BYTES,
            read_amplification_numerator: DEFAULT_AMPLIFICATION_NUMERATOR,
            read_amplification_denominator: DEFAULT_AMPLIFICATION_DENOMINATOR,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SegmentByteSpan {
    pub(crate) id: SegmentId,
    pub(crate) offset: u64,
    pub(crate) length: u32,
    pub(crate) alignment: Alignment,
}

impl SegmentByteSpan {
    fn end_offset(self) -> Option<u64> {
        self.offset.checked_add(u64::from(self.length))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CoalescedByteRange {
    pub(crate) start_offset: u64,
    pub(crate) end_offset: u64,
    pub(crate) useful_bytes: u64,
    pub(crate) segments: Vec<SegmentByteSpan>,
}

impl CoalescedByteRange {
    #[must_use]
    pub(crate) const fn span_bytes(&self) -> u64 {
        self.end_offset.saturating_sub(self.start_offset)
    }
}

/// Plan sorted, bounded coalesced byte ranges from segment spans while strictly
/// enforcing `gap_limit_bytes`, `coalesced_range_limit_bytes`, and `<= 4x` read
/// amplification (`span_bytes / useful_bytes`).
pub(crate) fn plan_coalesced_byte_ranges(
    segments: &[SegmentByteSpan],
    policy: &SegmentPrefetchPolicy,
) -> Vec<CoalescedByteRange> {
    if policy.coalesced_range_limit_bytes == 0 || policy.read_amplification_denominator == 0 {
        return Vec::new();
    }
    let mut seen_ids = BTreeSet::new();
    let mut normalized = segments
        .iter()
        .copied()
        .filter(|span| {
            span.length > 0
                && span.end_offset().is_some()
                && u64::from(span.length) <= policy.coalesced_range_limit_bytes
                && seen_ids.insert(span.id)
        })
        .collect::<Vec<_>>();
    normalized.sort_unstable_by_key(|span| (span.offset, span.length, span.id));

    let num = u128::from(policy.read_amplification_numerator);
    let denom = u128::from(policy.read_amplification_denominator);
    let mut ranges: Vec<CoalescedByteRange> = Vec::new();

    for span in normalized {
        let Some(seg_end) = span.end_offset() else {
            continue;
        };
        let seg_len = u64::from(span.length);
        if let Some(current) = ranges.last_mut() {
            let gap = span.offset.saturating_sub(current.end_offset);
            let new_end = current.end_offset.max(seg_end);
            let new_span = new_end.saturating_sub(current.start_offset);
            let overlap_bytes = current.end_offset.saturating_sub(span.offset).min(seg_len);
            let new_useful = current
                .useful_bytes
                .saturating_add(seg_len.saturating_sub(overlap_bytes));
            let amplification_ok = new_useful > 0
                && u128::from(new_span).saturating_mul(denom)
                    <= u128::from(new_useful).saturating_mul(num);
            if gap <= policy.gap_limit_bytes
                && new_span <= policy.coalesced_range_limit_bytes
                && amplification_ok
            {
                current.end_offset = new_end;
                current.useful_bytes = new_useful;
                current.segments.push(span);
                continue;
            }
        }
        ranges.push(CoalescedByteRange {
            start_offset: span.offset,
            end_offset: seg_end,
            useful_bytes: seg_len,
            segments: vec![span],
        });
    }

    ranges
}

/// Select only the chunks containing requested physical rows. Offsets on the
/// native Chunked layout are relative to the current parent. Its constructor
/// has already checked cumulative lengths, including empty children.
fn collect_projected_segment_ids(
    layout: &LayoutRef,
    projected_columns: &[String],
    ordinals: &[u64],
    limit: usize,
    cancellation: &CancellationToken,
) -> Result<Vec<SegmentId>> {
    cancellation.check()?;
    if ordinals.is_empty() {
        return Ok(Vec::new());
    }
    if !ordinals.is_sorted()
        || ordinals
            .last()
            .is_some_and(|&last| last >= layout.row_count())
    {
        return Err(prefetch_error("invalid selected source positions"));
    }
    let wanted = projected_columns
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let mut ids = Vec::with_capacity(limit);
    visit_selection(
        layout,
        (!wanted.is_empty()).then_some(&wanted),
        Some((0, ordinals)),
        cancellation,
        &mut ids,
        limit,
    )?;
    Ok(ids)
}

fn visit_selection(
    layout: &LayoutRef,
    wanted: Option<&BTreeSet<&str>>,
    positions: Option<(u64, &[u64])>,
    cancellation: &CancellationToken,
    ids: &mut Vec<SegmentId>,
    limit: usize,
) -> Result<()> {
    cancellation.check()?;
    // The coalescer removes repeated segment references before computing
    // useful bytes. The provider still owns every actual segment request.
    ids.extend(layout.segment_ids().into_iter().take(limit - ids.len()));
    if ids.len() == limit {
        return Ok(());
    }
    if layout.is::<vortex::layout::layouts::chunked::Chunked>()
        && let Some((base, mut rows)) = positions
    {
        while let Some(&first) = rows.first() {
            let local = first
                .checked_sub(base)
                .ok_or_else(|| prefetch_error("chunk offset exceeds selected row"))?;
            let (index, offset) = chunk_for_row(layout, local)?;
            let child = layout
                .slot(index)
                .map_err(prefetch_error)?
                .ok_or_else(|| prefetch_error("absent selected chunk"))?;
            let start = base
                .checked_add(offset)
                .ok_or_else(|| prefetch_error("chunk start overflow"))?;
            let end = start
                .checked_add(child.row_count())
                .ok_or_else(|| prefetch_error("chunk end overflow"))?;
            if !(start..end).contains(&first) {
                return Err(prefetch_error("selected row outside native chunk coverage"));
            }
            let take = rows.partition_point(|row| *row < end);
            visit_selection(
                &child,
                wanted,
                Some((start, &rows[..take])),
                cancellation,
                ids,
                limit,
            )?;
            if ids.len() == limit {
                return Ok(());
            }
            rows = &rows[take..];
        }
        return Ok(());
    }
    for slot in 0..layout.nslots() {
        let kind = layout.slot_type(slot);
        if let Some(LayoutChildType::Field(name)) = &kind
            && wanted.is_some_and(|fields| !fields.contains(name.as_ref()))
        {
            continue;
        }
        let Some(child) = layout.slot(slot).map_err(prefetch_error)? else {
            continue;
        };
        // Dictionary values, list children and zone tables have their own
        // address space. A field consumes its top-level name. Transparent
        // children such as the data under a zone table retain field demand.
        let (fields, rows) = match kind {
            Some(LayoutChildType::Field(_)) => (None, positions),
            Some(LayoutChildType::Transparent(_)) => (wanted, positions),
            Some(LayoutChildType::Chunk(_)) => (wanted, None),
            Some(LayoutChildType::Auxiliary(_)) | None => (None, None),
        };
        let rows = rows.filter(|_| child.row_count() == layout.row_count());
        visit_selection(&child, fields, rows, cancellation, ids, limit)?;
        if ids.len() == limit {
            break;
        }
    }
    Ok(())
}

fn chunk_for_row(layout: &LayoutRef, row: u64) -> Result<(usize, u64)> {
    // Upper bound chooses the last equal start, skipping empty chunks.
    let mut lo = 0;
    let mut hi = layout.nslots();
    let mut found = None;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let Some(LayoutChildType::Chunk((index, start))) = layout.slot_type(mid) else {
            return Err(prefetch_error("missing native chunk offset"));
        };
        if start <= row {
            found = Some((index, start));
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    found.ok_or_else(|| prefetch_error("row precedes first native chunk"))
}

/// A view of the original file. Only the scan-local retention table is
/// optional. Either way, every new segment goes to the same provider.
pub(crate) struct SelectedFile {
    file: VortexFile,
    retention: Option<ScanSegmentReuse>,
}

impl SelectedFile {
    pub(crate) fn new(
        path: &std::path::Path,
        file: &VortexFile,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        let mut file = file.clone();
        let mut retention = None;
        if let Some(identity) = context.path_source_identity(path)? {
            let memory = context.memory();
            let grant = memory.snapshot();
            let available = grant.limit_bytes.saturating_sub(grant.reserved_bytes);
            let mut limits = SegmentReusePolicy::default();
            limits.max_retained_bytes = limits.max_retained_bytes.min(available / 16);
            limits.max_entries = limits.max_entries.min(file.footer().segment_map().len());
            if limits.max_retained_bytes > 0 && limits.max_entries != 0 {
                let cancellation = context.cancellation().clone();
                let hits = context.scan_hits(&identity);
                if let Some(cache) = ScanSegmentReuse::try_new(
                    file.segment_source(),
                    memory.clone(),
                    limits,
                    Some(hits),
                    move || {
                        cancellation
                            .check()
                            .and_then(|()| identity.validate())
                            .map_err(|error| vortex_err!("{error}"))
                    },
                )? {
                    file = file.with_segment_source(Arc::new(cache.clone()));
                    retention = Some(cache);
                }
            }
        }
        Ok(Self { file, retention })
    }

    pub(crate) fn select(
        &self,
        columns: &[String],
        ordinals: &[u64],
        context: &NativeExecutionContext<'_>,
    ) -> Result<&VortexFile> {
        context.check_cancelled()?;
        if let Some(cache) = &self.retention {
            let footer = self.file.footer();
            let map = footer.segment_map();
            let count = map.len().min(SegmentReusePolicy::default().max_entries);
            // Bound projection lookup, segment discovery, range normalization
            // and concurrently registered futures before following any layout.
            let scratch = (count as u64)
                .saturating_mul(2048)
                .saturating_add((columns.len() as u64).saturating_mul(128));
            if let Some(_credit) = context.memory().try_reserve(scratch)? {
                let ids = collect_projected_segment_ids(
                    footer.layout(),
                    columns,
                    ordinals,
                    count,
                    context.cancellation(),
                )?;
                context.runtime().block_on(prefetch_segments(
                    cache,
                    map,
                    &ids,
                    context.memory(),
                    context.cancellation(),
                ))?;
            }
        }
        Ok(&self.file)
    }
}

impl Drop for SelectedFile {
    fn drop(&mut self) {
        if let Some(cache) = &self.retention {
            // Leases follow returned buffers even after this table closes.
            let _ = cache.close();
        }
    }
}

/// Submit related requests together. The resident reader records actual
/// completed ranges, including gaps. A planned group can require no file I/O.
async fn prefetch_segments(
    cache: &ScanSegmentReuse,
    segment_map: &[SegmentSpec],
    segment_ids: &[SegmentId],
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<()> {
    cancellation.check()?;
    let spans = segment_ids
        .iter()
        .filter_map(|&id| {
            let spec = segment_map.get(*id as usize)?;
            Some(SegmentByteSpan {
                id,
                offset: spec.offset,
                length: spec.length,
                alignment: spec.alignment,
            })
        })
        .collect::<Vec<_>>();
    let policy = SegmentPrefetchPolicy::default();
    for range in plan_coalesced_byte_ranges(&spans, &policy) {
        cancellation.check()?;
        let grant = memory.snapshot();
        let available = grant.limit_bytes.saturating_sub(grant.reserved_bytes);
        let reserved = cache.snapshot().map_err(prefetch_error)?.retention;
        let headroom = reserved.limit_bytes.saturating_sub(reserved.reserved_bytes);
        let required = range.segments.iter().try_fold(0u64, |total, span| {
            let capacity =
                crate::owned_buffers::allocation_capacity(span.length as usize, span.alignment)
                    .map_err(prefetch_error)?;
            Ok::<_, ShardLoomError>(total.saturating_add(capacity))
        })?;
        if required > headroom || range.span_bytes().max(required) > available / 4 {
            continue;
        }
        cache
            .prefetch(range.segments.iter().map(|span| span.id))
            .await
            .map_err(prefetch_error)?;
    }
    Ok(())
}

fn prefetch_error(message: impl std::fmt::Display) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native coalesced segment prefetch failed: {message}; no fallback execution was attempted"
    ))
}

#[cfg(test)]
#[path = "resident_segment_prefetch_tests.rs"]
mod tests;

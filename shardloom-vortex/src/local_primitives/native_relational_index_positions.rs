//! Unordered signed keys can retain stable groups of row positions without
//! an entry, link and hash probe for every insertion. Each source worker
//! orders only its positions. The coordinator appends those lists in source
//! order and never copies or reorders the original payload.

use super::super::{
    native_capacity::{ReservedVec, bytes, has_headroom},
    native_relational_batch::Table,
    native_relational_matches::IntegerKey,
};
use super::{JoinKeys, Marks, Sequence, failed, integer::MIN_KEYS, rank::RankPlan, runs::Runs};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;

// Even at the largest admitted span, local counters and coordinates
// cost <= 68 bytes per record. The final rank, starts and positions fit
// alongside them in the scan's existing 96-byte index allowance.
const SLOTS_PER_ROW: usize = 16;

pub(in super::super) struct Positions {
    extent: u32,
    low: i64,
    starts: ReservedVec<u32>,
    rows: ReservedVec<u32>,
}

fn zeros(size: usize, context: &NativeExecutionContext<'_>) -> Result<Option<ReservedVec<u32>>> {
    let Some(mut storage) = ReservedVec::try_with_capacity(context.memory(), size)? else {
        return Ok(None);
    };
    while storage.values.len() < size {
        context.check_cancelled()?;
        storage
            .values
            .resize(size.min(storage.values.len() + 4096), 0);
    }
    Ok(Some(storage))
}

impl Positions {
    /// Reject a sparse domain before allocation. Every subsequent pass borrows
    /// exactly the same typed key owner, including its validity mask.
    pub(in super::super) fn prepare(
        records: &Table,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        context.check_cancelled()?;
        let rows = records.rows();
        let Ok(extent) = u32::try_from(rows) else {
            return Ok(None);
        };
        if rows < MIN_KEYS || extent == u32::MAX {
            return Ok(None);
        }
        let mut low = i64::MAX;
        let mut high = i64::MIN;
        let mut live = 0usize;
        for (_, batch) in records.batches() {
            let Some(key) = IntegerKey::bind(batch)? else {
                return Ok(None);
            };
            for i in 0..batch.array.len() {
                if i.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if let Some(value) = key.value(i) {
                    low = low.min(value);
                    high = high.max(value);
                    live += 1;
                }
            }
            if high >= low && low.abs_diff(high) >= (rows as u64) * SLOTS_PER_ROW as u64 {
                return Ok(None);
            }
        }
        let Some(width) = low
            .abs_diff(high)
            .checked_add(1)
            .and_then(|x| usize::try_from(x).ok())
        else {
            return Ok(None);
        };
        if live < MIN_KEYS
            || width > live.saturating_mul(SLOTS_PER_ROW)
            || !has_headroom(
                context.memory(),
                bytes::<u32>(width)?.saturating_add(bytes::<u32>(live)?),
            )
        {
            return Ok(None);
        }
        let Some(mut starts) = zeros(width, context)? else {
            return Ok(None);
        };
        for (_, batch) in records.batches() {
            let keys = IntegerKey::bind(batch)?.ok_or_else(failed)?;
            for i in 0..batch.array.len() {
                if i.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if let Some(value) = keys.value(i) {
                    starts.values[usize::try_from(low.abs_diff(value)).map_err(|_| failed())?] += 1;
                }
            }
        }
        let mut end = 0;
        for (i, slot) in starts.values.iter_mut().enumerate() {
            if i.is_multiple_of(4096) {
                context.check_cancelled()?;
            }
            end += *slot;
            *slot = end;
        }
        let Some(mut positions) = zeros(live, context)? else {
            return Ok(None);
        };
        // A reverse scatter turns every end back into a start. Processing
        // the last occurrence first preserves original duplicate order.
        for (base, batch) in records.batches().rev() {
            let keys = IntegerKey::bind(batch)?.ok_or_else(failed)?;
            for i in (0..batch.array.len()).rev() {
                if i.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if let Some(value) = keys.value(i) {
                    let end = &mut starts.values
                        [usize::try_from(low.abs_diff(value)).map_err(|_| failed())?];
                    *end -= 1;
                    positions.values[*end as usize] =
                        u32::try_from(base + i).map_err(|_| failed())?;
                }
            }
        }
        Ok(Some(Self {
            low,
            extent,
            starts,
            rows: positions,
        }))
    }

    fn group(&self, key: i64) -> &[u32] {
        if key < self.low {
            return &[];
        }
        let Ok(slot) = usize::try_from(self.low.abs_diff(key)) else {
            return &[];
        };
        let Some(&start) = self.starts.values.get(slot) else {
            return &[];
        };
        let end = self
            .starts
            .values
            .get(slot + 1)
            .map_or(self.rows.values.len(), |v| *v as usize);
        &self.rows.values[start as usize..end]
    }
}

struct Part {
    base: u32,
    data: Positions,
}

// A single set of range evidence lives until the join is published.
// Mixing evidence or declining one page invalidates the whole set.
enum Evidence {
    Positions(ReservedVec<Part>),
    Ordered(ReservedVec<Marks>),
}

pub(in crate::local_primitives) struct Parts(Option<Evidence>);

impl Parts {
    pub(in crate::local_primitives) fn new(
        count: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Ok(Self(
            ReservedVec::try_with_capacity(context.memory(), count)?.map(Evidence::Positions),
        ))
    }

    pub(in super::super) fn append_ordered(
        &mut self,
        base: usize,
        page: Option<Marks>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let (Some(parts), Some(page)) = (self.0.take(), page) else {
            return Ok(());
        };
        let mut ordered = match parts {
            Evidence::Positions(parts) if base == 0 && parts.values.is_empty() => {
                let capacity = parts.values.capacity();
                drop(parts);
                let Some(pages) = ReservedVec::try_with_capacity(context.memory(), capacity)?
                else {
                    return Ok(());
                };
                pages
            }
            Evidence::Ordered(pages) => pages,
            Evidence::Positions(_) => return Ok(()),
        };
        ordered.push(page)?;
        self.0 = Some(Evidence::Ordered(ordered));
        Ok(())
    }

    pub(in super::super) fn complete_ordered(
        self,
        proof: &Sequence,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<JoinKeys>> {
        let Some(Evidence::Ordered(pages)) = self.0 else {
            return Ok(None);
        };
        proof.combine_marks(&pages.values, rows, context)
    }

    pub(in super::super) fn append(&mut self, base: usize, part: Option<Positions>) -> Result<()> {
        let (Some(Evidence::Positions(parts)), Some(data), Ok(base)) =
            (&mut self.0, part, u32::try_from(base))
        else {
            self.0 = None;
            return Ok(());
        };
        parts.push(Part { base, data })
    }

    pub(in super::super) fn complete(
        self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<JoinKeys>> {
        context.check_cancelled()?;
        let Some(Evidence::Positions(parts)) = self.0 else {
            return Ok(None);
        };
        if rows >= u32::MAX as usize || parts.values.is_empty() {
            return Ok(None);
        }
        let mut low = i64::MAX;
        let mut high = i64::MIN;
        let mut live = 0usize;
        let mut end = 0u32;
        for p in &parts.values {
            if p.base != end {
                return Err(failed());
            }
            end = end.checked_add(p.data.extent).ok_or_else(failed)?;
            low = low.min(p.data.low);
            high = high.max(
                p.data
                    .low
                    .checked_add_unsigned((p.data.starts.values.len() - 1) as u64)
                    .ok_or_else(failed)?,
            );
            live += p.data.rows.values.len();
        }
        let Some(width) = low
            .abs_diff(high)
            .checked_add(1)
            .and_then(|w| usize::try_from(w).ok())
        else {
            return Ok(None);
        };
        if end as usize != rows {
            return Err(failed());
        }
        // Bound work across all range directories, including gaps.
        if width.saturating_mul(parts.values.len()) > live.saturating_mul(SLOTS_PER_ROW) {
            return Ok(None);
        }
        let capacity = width.min(live);
        let Some(plan) = RankPlan::new(low, high, capacity) else {
            return Ok(None);
        };
        // The unordered permutation is an optional accelerator. Admit
        // its entire footprint while the worker pages are still live.
        let key_bytes = plan.bytes()?;
        let start_bytes = bytes::<u32>(capacity)?;
        let total = bytes::<u32>(live)?
            .checked_add(start_bytes)
            .and_then(|v| v.checked_add(key_bytes))
            .ok_or_else(failed)?;
        if !has_headroom(context.memory(), total) {
            return Ok(None);
        }
        let Some(mut lease) = context.memory().try_reserve(total)? else {
            return Ok(None);
        };
        let mut keys = plan.allocate(lease.split(key_bytes)?)?;
        let mut starts = ReservedVec::from_admitted(lease.split(start_bytes)?, capacity)?;
        let mut positions = ReservedVec::from_admitted(lease, live)?;
        for (slot, key) in (low..=high).enumerate() {
            if slot.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let start = positions.values.len();
            for part in &parts.values {
                let group = part.data.group(key);
                for chunk in group.chunks(4096) {
                    if group.len() > 4096 {
                        context.check_cancelled()?;
                    }
                    positions
                        .values
                        .extend(chunk.iter().map(|&row| part.base + row));
                }
            }
            if positions.values.len() != start {
                keys.record(key)?;
                starts
                    .values
                    .push(u32::try_from(start).map_err(|_| failed())?);
            }
        }
        if positions.values.len() != live {
            return Err(failed());
        }
        if starts.values.len() < MIN_KEYS
            || width.div_ceil(u64::BITS as usize) > starts.values.len() / 4
        {
            return Ok(None);
        }
        keys.finish(starts.values.len(), context)?;
        Ok(Some(Runs::positioned(keys, starts, positions)))
    }
}

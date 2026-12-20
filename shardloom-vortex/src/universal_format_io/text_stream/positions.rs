//! File offsets observed by the single, generation-held discovery cursor.
//! Compressed readers never expose decompressed offsets as file positions.

use super::{
    Frames, MemoryLease, Ordering, Result, TextFraming, TextReadMetrics, TextSource, failed,
    record_charge,
};

const STARTS: usize = 64;
pub(super) const INITIAL_ROWS: usize = 8192;

/// All but the final group have exactly `stride` rows. Keep only a bounded
/// number of starts, independent of the number or width of the records.
struct Positions {
    offsets: [u64; STARTS],
    len: usize,
    stride: usize,
}

impl Positions {
    fn new() -> Self {
        Self {
            offsets: [0; STARTS],
            len: 1,
            stride: INITIAL_ROWS,
        }
    }

    fn append(&mut self, rows: usize, offset: u64) {
        if !rows.is_multiple_of(self.stride) {
            return;
        }
        if self.len == STARTS {
            for index in 1..STARTS / 2 {
                self.offsets[index] = self.offsets[2 * index];
            }
            self.len /= 2;
            // A full table represents 64 strides in an already checked
            // row count, so doubling the stride cannot overflow.
            self.stride *= 2;
        }
        self.offsets[self.len] = offset;
        self.len += 1;
    }
}

pub(super) struct Directory {
    starts: Box<Positions>,
    _credit: MemoryLease,
}

impl Directory {
    pub(super) fn for_discovery(
        reader: &Frames,
        adapter: &super::TextRecords,
        max_rows: Option<usize>,
        len: u64,
    ) -> Result<Option<Self>> {
        if max_rows.is_some()
            || len < 65_536
            || !matches!(adapter, super::TextRecords::Positional(_))
            || !matches!(reader.framing, TextFraming::Csv)
            || !reader.direct_offsets
        {
            return Ok(None);
        }
        let size = size_of::<Positions>() as u64;
        let live = reader.memory.snapshot();
        if live.limit_bytes.saturating_sub(live.reserved_bytes) / 2048 < size {
            return Ok(None);
        }
        Ok(reader.memory.try_reserve(size)?.map(|credit| Self {
            starts: Box::new(Positions::new()),
            _credit: credit,
        }))
    }

    pub(super) fn observe(
        &mut self,
        rows: usize,
        reader: &mut Frames,
        metrics: &TextReadMetrics,
    ) -> Result<()> {
        if !rows.is_multiple_of(self.starts.stride) {
            return Ok(());
        }
        let next = reader.completed_offset(metrics)?;
        self.observe_offset(rows, next);
        Ok(())
    }

    pub(super) fn observe_offset(&mut self, rows: usize, next: u64) {
        self.starts.append(rows, next);
    }

    pub(super) fn finish(mut self, rows: usize) -> Option<Self> {
        // There may be only blanks or EOF after the final boundary.
        self.starts.len = rows.div_ceil(self.starts.stride);
        (self.starts.len > 1).then_some(self)
    }
}

impl Frames {
    pub(super) fn completed_offset(&mut self, metrics: &TextReadMetrics) -> Result<u64> {
        self.consume_buffered();
        metrics
            .bytes
            .load(Ordering::Relaxed)
            .checked_sub(self.reader.buffer().len() as u64)
            .ok_or_else(|| failed("text reader consumed more than its input"))
    }
}

impl TextSource {
    pub(in crate::universal_format_io) fn record_offsets(&self) -> Option<(&[u64], usize)> {
        let starts = &self.directory.as_ref()?.starts;
        Some((&starts.offsets[..starts.len], starts.stride))
    }

    pub(in crate::universal_format_io) fn replay_workspace(&self) -> Result<u64> {
        // The batch soft limit can be crossed by one complete record.
        let bytes = super::BATCH_BYTES
            .checked_add(self.largest_record_bytes)
            .ok_or_else(|| failed("text batch capacity overflow"))?;
        record_charge(bytes, self.record_expansion + 2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thinning_keeps_absolute_boundaries_across_multiple_doublings() {
        let mut index = Positions::new();
        for block in 1..=1025 {
            index.append(block * INITIAL_ROWS, block as u64 * 41);
            assert!(index.len <= STARTS);
            for (i, &offset) in index.offsets[..index.len].iter().enumerate() {
                assert_eq!(offset, (i * (index.stride / INITIAL_ROWS)) as u64 * 41);
            }
        }
        assert_eq!(index.stride, 32 * INITIAL_ROWS);
    }
}

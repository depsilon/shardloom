// SPDX-License-Identifier: Apache-2.0
//! Preserve physical coordinates across independent key and payload windows.
//! Keep long runs as ranges. Fragmentation must not allocate a range per row.

use super::{NativeExecutionContext, ResidentVortexSession, Result, failed};
use crate::local_primitives::native_capacity::ReservedVec;
use parquet::arrow::arrow_reader::RowSelection;
use std::{ops::Range, sync::Arc};
use vortex::{
    array::memory::WritableHostBuffer,
    buffer::{Alignment, BitBuffer, BitBufferMutView},
    mask::{AllOr, Mask},
};

enum Storage {
    Runs(ReservedVec<Range<usize>>),
    Packed(WritableHostBuffer),
    Shared(BitBuffer),
}

/// The logical extent advances even across an entirely rejected key batch.
/// Never infer the location of a survivor from the number of previous hits.
pub(super) struct GroupRows {
    extent: usize,
    consumed: usize,
    selected: usize,
    storage: Storage,
}

impl GroupRows {
    pub(super) fn new(rows: u64, context: &NativeExecutionContext<'_>) -> Result<Self> {
        Ok(Self {
            extent: usize::try_from(rows).map_err(failed)?,
            consumed: 0,
            selected: 0,
            storage: Storage::Runs(ReservedVec::new(context.memory())?),
        })
    }

    pub(super) fn append(
        &mut self,
        first: usize,
        mask: &Mask,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        if first != self.consumed {
            return Err(failed("filter keys changed row-group coordinates"));
        }
        let end = first
            .checked_add(mask.len())
            .filter(|&end| end <= self.extent)
            .ok_or_else(|| failed("filter keys exceeded their row group"))?;
        let selected = self
            .selected
            .checked_add(mask.true_count())
            .filter(|&n| n <= end)
            .ok_or_else(|| failed("invalid filter survivor count"))?;
        if !mask.all_false() {
            self.append_selected(first, mask, session, context)?;
        }
        self.consumed = end;
        self.selected = selected;
        Ok(())
    }

    fn append_selected(
        &mut self,
        first: usize,
        mask: &Mask,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        match &mut self.storage {
            Storage::Shared(_) => return Err(failed("filter row group was already complete")),
            Storage::Packed(out) => copy_mask(out, self.extent, first, mask),
            Storage::Runs(runs) => {
                if mask.all_true() {
                    if push_run(runs, first..first + mask.len(), self.extent)? {
                        return Ok(());
                    }
                } else {
                    let AllOr::Some(bits) = mask.bit_buffer() else {
                        return Err(failed("nonuniform selection has no bits"));
                    };
                    // A complete, fragmented bitmap already owns exactly
                    // the coordinates needed by both decoder and cursor.
                    if first == 0 && mask.len() == self.extent {
                        self.storage = Storage::Shared(bits.clone());
                        return Ok(());
                    }
                    let mut packed = false;
                    for (i, (start, stop)) in bits.set_slices().enumerate() {
                        if i.is_multiple_of(1024) {
                            context.check_cancelled()?;
                        }
                        if !push_run(runs, first + start..first + stop, self.extent)? {
                            packed = true;
                            break;
                        }
                    }
                    if !packed {
                        return Ok(());
                    }
                }
                // The next allocation for fragmented ranges would cost
                // at least one bit per source row. Promote at most once.
                let mut out = session
                    .native_allocator()
                    .allocate(self.extent.div_ceil(8), Alignment::none())
                    .map_err(failed)?;
                out.as_mut_slice().fill(0);
                let mut dest = BitBufferMutView::new(out.as_mut_slice(), self.extent);
                for (i, run) in runs
                    .values
                    .iter()
                    .take_while(|r| r.start < first)
                    .enumerate()
                {
                    if i.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    dest.fill_range(run.start, run.end.min(first), true);
                }
                copy_mask(&mut out, self.extent, first, mask);
                self.storage = Storage::Packed(out);
            }
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<GroupSelection> {
        if self.consumed != self.extent {
            return Err(failed("incomplete key window coverage"));
        }
        let positions = match self.storage {
            Storage::Runs(runs) => Positions::Runs(Arc::new(runs)),
            Storage::Packed(out) => Positions::Bits(BitBuffer::new(out.freeze(), self.extent)),
            Storage::Shared(bits) => Positions::Bits(bits),
        };
        Ok(GroupSelection {
            positions,
            extent: self.extent,
            selected: self.selected,
        })
    }
}

fn push_run(runs: &mut ReservedVec<Range<usize>>, next: Range<usize>, rows: usize) -> Result<bool> {
    if let Some(last) = runs.values.last_mut()
        && last.end == next.start
    {
        last.end = next.end;
        return Ok(true);
    }
    if runs.bytes_after_push()? >= rows.div_ceil(8) as u64 {
        return Ok(false);
    }
    runs.push(next)?;
    Ok(true)
}

fn copy_mask(out: &mut WritableHostBuffer, extent: usize, first: usize, mask: &Mask) {
    if let AllOr::Some(bits) = mask.bit_buffer() {
        arrow_buffer::bit_mask::set_bits(
            out.as_mut_slice(),
            bits.inner().as_slice(),
            first,
            bits.offset(),
            bits.len(),
        );
    } else {
        BitBufferMutView::new(out.as_mut_slice(), extent).fill_range(
            first,
            first + mask.len(),
            true,
        );
    }
}

enum Positions {
    Runs(Arc<ReservedVec<Range<usize>>>),
    Bits(BitBuffer),
}

pub(super) struct GroupSelection {
    positions: Positions,
    extent: usize,
    selected: usize,
}

impl GroupSelection {
    /// The rank owner has already checked strict global order and membership.
    /// Keep only the runs for this group under the same bounded grant.
    pub(super) fn winners(
        positions: &[u64],
        base: u64,
        rows: u64,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let end = base
            .checked_add(rows)
            .ok_or_else(|| failed("ranked group extent overflow"))?;
        let first = positions.partition_point(|&row| row < base);
        let last = positions.partition_point(|&row| row < end);
        let selected = last - first;
        if selected == 0 {
            return Err(failed("ranked payload group has no winners"));
        }
        let extent = usize::try_from(rows).map_err(failed)?;
        let mut runs = ReservedVec::<Range<usize>>::new(context.memory())?;
        runs.reserve(selected)?;
        for &row in &positions[first..last] {
            let local = usize::try_from(row - base).map_err(failed)?;
            if let Some(run) = runs.values.last_mut()
                && run.end == local
            {
                run.end += 1;
            } else {
                runs.values.push(local..local + 1);
            }
        }
        Ok(Self {
            positions: Positions::Runs(Arc::new(runs)),
            extent,
            selected,
        })
    }

    pub(super) fn count(&self) -> u64 {
        self.selected as u64
    }

    pub(super) fn into_reader(self, base: u64, rows: u64) -> Result<(RowSelection, Cursor)> {
        if self.extent as u64 != rows
            || self.selected > self.extent
            || base.checked_add(rows).is_none()
        {
            return Err(failed("filter positions exceed their source group"));
        }
        let selection = match &self.positions {
            Positions::Runs(runs) => {
                RowSelection::from_consecutive_ranges(runs.values.iter().cloned(), self.extent)
            }
            Positions::Bits(bits) => RowSelection::from_boolean_buffer(bits.clone().into()),
        };
        let cursor = Cursor {
            base,
            positions: self.positions,
            index: 0,
            offset: 0,
        };
        Ok((selection, cursor))
    }
}

/// The decoder and the returned windows share an immutable group. Ranges
/// can straddle many payload batches. Never expand them to row IDs.
pub(super) struct Cursor {
    base: u64,
    positions: Positions,
    index: usize,
    offset: usize,
}

impl Cursor {
    pub(super) fn take(&mut self, rows: usize) -> Result<BatchRowSelection> {
        if rows == 0 {
            return Err(failed("empty sparse payload batch"));
        }
        let exhausted = || failed("sparse payload exceeds selected key positions");
        match &self.positions {
            Positions::Bits(bits) => {
                let rest = bits.slice(self.offset..);
                let end = rest.select(rows - 1).ok_or_else(exhausted)? + 1;
                let first = rest.select(0).ok_or_else(exhausted)?;
                let base = self.base + (self.offset + first) as u64;
                self.offset += end;
                if end - first == rows {
                    return Ok(BatchRowSelection::contiguous(base, rows));
                }
                Ok(BatchRowSelection::Bits {
                    base,
                    positions: rest.slice(first..end),
                    rows,
                })
            }
            Positions::Runs(runs) => {
                let start = self.index;
                let skip = self.offset;
                let mut remaining = rows;
                loop {
                    let range = runs.values.get(self.index).ok_or_else(exhausted)?;
                    let count = remaining.min(range.len() - self.offset);
                    remaining -= count;
                    self.offset += count;
                    let end = self.index + 1;
                    let trim = range.len() - self.offset;
                    if trim == 0 {
                        self.index += 1;
                        self.offset = 0;
                    }
                    if remaining == 0 {
                        if start + 1 == end {
                            return Ok(BatchRowSelection::contiguous(
                                self.base + (range.start + skip) as u64,
                                rows,
                            ));
                        }
                        return Ok(BatchRowSelection::Runs {
                            base: self.base,
                            runs: Arc::clone(runs),
                            indices: start..end,
                            skip,
                            trim,
                            rows,
                        });
                    }
                }
            }
        }
    }
}

/// Exact original coordinates stay with each source owner through a worker
/// handoff. Endpoints are exclusive. Row count need not equal span length.
pub(crate) enum BatchRowSelection {
    Contiguous {
        first: u64,
        rows: usize,
    },
    Bits {
        base: u64,
        positions: BitBuffer,
        rows: usize,
    },
    Runs {
        base: u64,
        runs: Arc<ReservedVec<Range<usize>>>,
        indices: Range<usize>,
        skip: usize,
        trim: usize,
        rows: usize,
    },
}

impl BatchRowSelection {
    pub(super) fn contiguous(first: u64, rows: usize) -> Self {
        Self::Contiguous { first, rows }
    }

    pub(crate) fn first_row(&self) -> u64 {
        match self {
            Self::Contiguous { first, .. } => *first,
            Self::Bits { base, .. } => *base,
            Self::Runs {
                base,
                runs,
                indices,
                skip,
                ..
            } => base + (runs.values[indices.start].start + skip) as u64,
        }
    }

    /// A sparse payload must match the actual winners, including interior
    /// gaps. The operator checks the next expected start and final count.
    pub(super) fn match_winners(&self, winners: &[u64]) -> Result<u64> {
        let first = self.first_row();
        let start = winners.partition_point(|&row| row < first);
        let expected = &winners[start..];
        let matches = match self {
            Self::Contiguous { rows, .. } => expected.get(..*rows).is_some_and(|rows| {
                rows.iter()
                    .copied()
                    .eq((0..rows.len()).map(|i| first + i as u64))
            }),
            Self::Runs {
                base,
                runs,
                indices,
                skip,
                rows,
                ..
            } => expected.get(..*rows).is_some_and(|expected| {
                runs.values[indices.clone()]
                    .iter()
                    .cloned()
                    .flatten()
                    .skip(*skip)
                    .take(*rows)
                    .map(|i| base + i as u64)
                    .eq(expected.iter().copied())
            }),
            Self::Bits { .. } => false,
        };
        if !matches {
            return Err(failed("ranked payload did not preserve winning positions"));
        }
        Ok(first)
    }

    pub(super) fn contiguous_first(&self) -> Result<u64> {
        match self {
            Self::Contiguous { first, .. } => Ok(*first),
            _ => Err(failed(
                "ranked input requires contiguous physical positions",
            )),
        }
    }

    /// Validate local reads and the ordered merge with the same rule.
    /// Validate before committing a new lower bound.
    pub(crate) fn advance(&self, source_rows: usize, lower: &mut u64) -> Result<()> {
        let (rows, extent) = match self {
            Self::Contiguous { rows, .. } => (*rows, *rows),
            Self::Bits {
                positions, rows, ..
            } => (*rows, positions.len()),
            Self::Runs {
                runs,
                indices,
                skip,
                trim,
                rows,
                ..
            } => {
                let first = runs.values[indices.start].start + skip;
                let end = runs.values[indices.end - 1].end - trim;
                (*rows, end - first)
            }
        };
        if rows != source_rows || rows > extent || self.first_row() < *lower {
            return Err(failed(
                "source batch changed row count or overlapped earlier coordinates",
            ));
        }
        *lower = self
            .first_row()
            .checked_add(extent as u64)
            .ok_or_else(|| failed("source position overflow"))?;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn positions(&self) -> Vec<u64> {
        match self {
            Self::Contiguous { first, rows } => (0..*rows).map(|i| first + i as u64).collect(),
            Self::Bits {
                base, positions, ..
            } => positions.set_indices().map(|i| base + i as u64).collect(),
            Self::Runs {
                base,
                runs,
                indices,
                skip,
                rows,
                ..
            } => runs.values[indices.clone()]
                .iter()
                .cloned()
                .flatten()
                .skip(*skip)
                .take(*rows)
                .map(|i| base + i as u64)
                .collect(),
        }
    }
}

#[cfg(test)]
#[path = "selection_tests.rs"]
mod tests;

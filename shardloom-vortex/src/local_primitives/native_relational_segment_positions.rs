//! Exact row location within a sequence of nondecreasing segment starts.
//! A regular layout needs one division. Otherwise compact boundaries
//! restrict the same ordered search, including equal starts for empty
//! segments. Neither proof supplies a row beyond its owner's extent.

#[cfg(test)]
#[path = "native_relational_segment_position_tests.rs"]
mod tests;

const BITS: u32 = 4;
const CUTS: usize = (1 << BITS) - 1;

#[derive(Default)]
pub(in crate::local_primitives) struct SegmentPositions {
    width: usize,
    bounds: StartBounds,
}

/// For each covered boundary (i + 1) * 2^shift, first[i] is the first
/// segment starting at or beyond it. Each table or segmented key owns
/// 32 bytes regardless of the number of input rows, segments or matches.
#[derive(Default)]
struct StartBounds {
    first: [u16; CUTS],
    shift: u8,
    covered: u8,
}

impl SegmentPositions {
    pub(in crate::local_primitives) fn observe(
        &mut self,
        index: usize,
        start: usize,
        length: usize,
    ) {
        if index == 0 {
            self.bounds.covered = 0;
            self.bounds.shift = 0;
            self.width = if start == 0 { length } else { 0 };
            if start == 0 {
                return;
            }
        } else if length == 0 || length > self.width || index.checked_mul(self.width) != Some(start)
        {
            // A short final segment is legal until a later append places it
            // in the interior. Retaining only the first segment resets both proofs.
            self.width = 0;
        }
        self.bounds.record(index, start);
    }

    pub(in crate::local_primitives) fn locate(&self, row: usize) -> Option<(usize, usize)> {
        if row < self.width {
            return Some((0, row));
        }
        row.checked_div(self.width)
            .map(|segment| (segment, row % self.width))
    }

    pub(in crate::local_primitives) fn partition<T>(
        &self,
        segments: &[T],
        row: usize,
        mut start: impl FnMut(&T) -> usize,
    ) -> usize {
        let mut search = self.bounds.interval(segments.len(), row);
        // The two cuts bracket a whole page. Try its proportional position
        // once. Only actual starts may narrow the search, including at
        // repeated starts and in a page spanned by one long segment.
        if search.len() >= 16 && search.end < segments.len() {
            let within = row & ((1usize << self.bounds.shift) - 1);
            if let Some(product) = within.checked_mul(search.len()) {
                let pivot = search.start + (product >> self.bounds.shift);
                if start(&segments[pivot]) <= row {
                    search.start = pivot + 1;
                    for _ in 0..2 {
                        if search.is_empty() || start(&segments[search.start]) > row {
                            return search.start;
                        }
                        search.start += 1;
                    }
                } else {
                    search.end = pivot;
                    for _ in 0..2 {
                        if search.is_empty() || start(&segments[search.end - 1]) <= row {
                            return search.end;
                        }
                        search.end -= 1;
                    }
                }
            }
        }
        search.start + segments[search].partition_point(|part| start(part) <= row)
    }
}

impl StartBounds {
    fn record(&mut self, index: usize, start: usize) {
        let Ok(index) = u16::try_from(index) else {
            // A wider directory uses the complete ordered slice.
            self.covered = 0;
            return;
        };
        let shift = u8::try_from((usize::BITS - start.leading_zeros()).saturating_sub(BITS))
            .expect("the pointer bit width fits in u8");
        if shift > self.shift {
            // On doubling the step, every second old boundary is still
            // exact. A larger jump can discard all old cuts at once.
            let delta = u32::from(shift - self.shift).min(BITS);
            self.covered >>= delta;
            for i in 1..=usize::from(self.covered) {
                self.first[i - 1] = self.first[(i << delta) - 1];
            }
            self.shift = shift;
        }
        let last = start >> self.shift;
        let prior = usize::from(self.covered);
        if last > prior {
            self.first[prior..last].fill(index);
            self.covered = u8::try_from(last).expect("at most fifteen covered boundaries");
        }
    }

    fn interval(&self, count: usize, row: usize) -> std::ops::Range<usize> {
        let covered = usize::from(self.covered);
        if count <= CUTS + 1 || covered == 0 {
            return 0..count;
        }
        // Every start before lo is <= row. Every start at or after hi
        // is > row. A long segment may span the entire interval, making
        // lo == hi and the preceding segment the exact owner.
        let page = (row >> self.shift).min(covered);
        let lo = if page == 0 {
            0
        } else {
            usize::from(self.first[page - 1])
        };
        let hi = if page == covered {
            count
        } else {
            usize::from(self.first[page])
        };
        lo..hi
    }
}

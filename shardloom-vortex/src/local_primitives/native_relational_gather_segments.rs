//! Resolve retained batches once before binding a shared native take.

use super::{ReservedVec, Segment, Table, Take, failed};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use std::ops::Range;

/// The chunks admitted to the take are independent of the order in which
/// their rows were selected. A hole in the chunk set must stay a hole.
pub(super) enum Sources<'a> {
    Span(&'a [Segment]),
    Sparse {
        table: &'a Table,
        ids: ReservedVec<usize>,
    },
}

impl Segment {
    // Table::push checked the end before admitting this nonempty segment.
    fn end(&self) -> usize {
        self.start + self.batch.array.len()
    }
}

fn bounds(segments: &[Segment]) -> Range<usize> {
    match (segments.first(), segments.last()) {
        (Some(first), Some(last)) => first.start..last.end(),
        _ => 0..0,
    }
}

/// On a discontinuity use at most one slot per requested row or per
/// retained segment, whichever is smaller. A slot indexed by segment
/// records membership. Otherwise each position witnesses at most one ID.
struct Touched {
    ids: ReservedVec<usize>,
    by_segment: bool,
}

impl Touched {
    fn new(count: usize, segments: usize, context: &NativeExecutionContext<'_>) -> Result<Self> {
        let by_segment = segments < count;
        let mut ids = ReservedVec::new(context.memory())?;
        ids.reserve(count.min(segments))?;
        if by_segment {
            ids.values.resize(segments, 0);
        }
        Ok(Self { ids, by_segment })
    }

    fn record(&mut self, span: Range<usize>) {
        if self.by_segment {
            self.ids.values[span].fill(1);
        } else {
            self.ids.values.extend(span);
        }
    }

    fn finish(mut self, context: &NativeExecutionContext<'_>) -> Result<ReservedVec<usize>> {
        context.check_cancelled()?;
        let values = &mut self.ids.values;
        if self.by_segment {
            // In-place compaction only writes to already inspected slots.
            let mut count = 0;
            for segment in 0..values.len() {
                if segment.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if values[segment] != 0 {
                    values[count] = segment;
                    count += 1;
                }
            }
            values.truncate(count);
        } else {
            values.sort_unstable();
            values.dedup();
        }
        Ok(self.ids)
    }
}

impl<'a> Sources<'a> {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Span(segments) => segments.len(),
            Self::Sparse { ids, .. } => ids.values.len(),
        }
    }

    pub(super) fn segments(&self) -> impl ExactSizeIterator<Item = &Segment> {
        (0..self.len()).map(|index| match self {
            Self::Span(segments) => &segments[index],
            Self::Sparse { table, ids } => &table.segments.values[ids.values[index]],
        })
    }

    pub(super) fn interval(
        segments: &'a [Segment],
        first: usize,
        count: usize,
    ) -> Result<(Self, Take)> {
        Ok((
            Self::Span(segments),
            Take::interval(bounds(segments).len(), first, count)?,
        ))
    }

    /// Extend the proven span in either direction. Repeated, inverted and
    /// missing positions inside it require no further table lookup. Only a
    /// jump over an untouched batch needs a list of segment numbers.
    pub(super) fn resolve(
        table: &'a Table,
        count: usize,
        ordinal: &impl Fn(usize) -> Option<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let all = &table.segments.values;
        let mut span = 0..0;
        let mut covered = 0..0;
        let mut earlier: Option<Touched> = None;
        for position in 0..count {
            if position.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(row) = ordinal(position) else {
                continue;
            };
            if covered.contains(&row) {
                continue;
            }
            let (segment, _) = table.locate(row)?;
            if span.is_empty() {
                span = segment..segment + 1;
            } else if segment == span.end {
                span.end += 1;
            } else if segment + 1 == span.start {
                span.start = segment;
            } else {
                let touched = match &mut earlier {
                    Some(touched) => touched,
                    None => earlier.insert(Touched::new(count, all.len(), context)?),
                };
                touched.record(span);
                span = segment..segment + 1;
            }
            covered = bounds(&all[span.clone()]);
        }
        if let Some(mut touched) = earlier {
            touched.record(span);
            let ids = touched.finish(context)?;
            span = ids.values[0]..ids.values[ids.values.len() - 1] + 1;
            if span.len() != ids.values.len() {
                return Ok(Self::Sparse { table, ids });
            }
        }
        Ok(Self::Span(&all[span]))
    }

    pub(super) fn take(
        &self,
        count: usize,
        nullable: bool,
        ordinal: impl Fn(usize) -> Option<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Take> {
        let (table, ids) = match self {
            Self::Sparse { table, ids } => (table, ids),
            Self::Span(segments) => {
                let extent = bounds(segments);
                return Take::indexed(extent.len(), count, nullable, context, |position| {
                    ordinal(position)
                        .map(|row| {
                            row.checked_sub(extent.start)
                                .ok_or_else(|| failed("gather index precedes retained input"))
                        })
                        .transpose()
                });
            }
        };
        let mut offsets = ReservedVec::new(context.memory())?;
        offsets.reserve(ids.values.len())?;
        let mut end = 0usize;
        for (index, &segment) in ids.values.iter().enumerate() {
            if index.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            offsets.values.push(end);
            end = end
                .checked_add(table.segments.values[segment].batch.array.len())
                .ok_or_else(|| failed("gather offset overflow"))?;
        }
        Take::indexed(end, count, nullable, context, |position| {
            ordinal(position)
                .map(|row| {
                    // Search only the admitted starts. Resolving a global
                    // segment first would repeat the same search on irregular
                    // sources before looking up that segment's packed offset.
                    let index = ids
                        .values
                        .partition_point(|&id| table.segments.values[id].start <= row)
                        .checked_sub(1)
                        .ok_or_else(|| failed("gather segment is absent"))?;
                    let segment = &table.segments.values[ids.values[index]];
                    if row >= segment.end() {
                        return Err(failed("gather segment is absent"));
                    }
                    offsets.values[index]
                        .checked_add(row - segment.start)
                        .ok_or_else(|| failed("gather index overflow"))
                })
                .transpose()
        })
    }
}

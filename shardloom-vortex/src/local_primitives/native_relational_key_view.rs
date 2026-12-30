//! Address an exact key in its immutable source or the already selected batch.
//! Multiple columns can share the matched positions without copying values.

use super::{KeyColumn, Result, failed};
use crate::local_primitives::{
    native_capacity::ReservedVec,
    native_local_selection::LocalSelection,
    native_relational_batch::{SegmentPositions, SourceRow},
};
use shardloom_exec::live_memory::LiveMemoryPool;

struct KeySegment {
    start: usize,
    values: KeyColumn,
    mapping: Mapping,
}

enum Mapping {
    Direct,
    Selected(LocalSelection),
    Repeated(usize),
}

/// Immutable once exposed to a match frame. Bind the coordinate proof
/// at the same time as the credited native column, once per source.
pub(in crate::local_primitives) struct SegmentedKeys {
    segments: ReservedVec<KeySegment>,
    positions: SegmentPositions,
    signed_i64: bool,
}

impl SegmentedKeys {
    pub(in crate::local_primitives) fn try_with_capacity(
        memory: &LiveMemoryPool,
        capacity: usize,
    ) -> Result<Option<Self>> {
        Ok(
            ReservedVec::try_with_capacity(memory, capacity)?.map(|segments| Self {
                segments,
                positions: SegmentPositions::default(),
                signed_i64: true,
            }),
        )
    }

    pub(in crate::local_primitives) fn push(
        &mut self,
        start: usize,
        values: KeyColumn,
    ) -> Result<()> {
        self.push_selected(start, values, None)
    }

    pub(in crate::local_primitives) fn push_selected(
        &mut self,
        start: usize,
        values: KeyColumn,
        selection: Option<LocalSelection>,
    ) -> Result<()> {
        self.insert(
            start,
            values,
            selection.map_or(Mapping::Direct, Mapping::Selected),
        )
    }

    /// One scalar owner can supply every value in its original constant run.
    /// The logical extent remains distinct from the one physical row.
    pub(in crate::local_primitives) fn push_constant(
        &mut self,
        start: usize,
        rows: usize,
        value: KeyColumn,
    ) -> Result<()> {
        if value.len() != 1 || rows == 0 {
            return Err(failed(
                "constant key requires one value and a nonempty extent",
            ));
        }
        self.insert(start, value, Mapping::Repeated(rows))
    }

    fn insert(&mut self, start: usize, values: KeyColumn, mapping: Mapping) -> Result<()> {
        let index = self.segments.values.len();
        let length = match &mapping {
            Mapping::Direct => values.len(),
            Mapping::Selected(selection) => selection.len(),
            Mapping::Repeated(rows) => *rows,
        };
        let signed = matches!(&values, KeyColumn::Numeric(owner) if owner.i64_values_with_validity().is_some());
        self.segments.push(KeySegment {
            start,
            values,
            mapping,
        })?;
        self.signed_i64 &= signed;
        self.positions.observe(index, start, length);
        Ok(())
    }

    // Bind this physical proof once as the source is built. Repeated
    // match pages can share it without scanning all earlier segments.
    pub(in crate::local_primitives) fn signed_i64(&self) -> bool {
        self.signed_i64
    }

    pub(in crate::local_primitives) fn columns(&self) -> impl Iterator<Item = &KeyColumn> {
        self.segments.values.iter().map(|part| &part.values)
    }

    pub(in crate::local_primitives) fn single(&self) -> Option<&KeyColumn> {
        match &self.segments.values[..] {
            [segment] if segment.start == 0 && matches!(segment.mapping, Mapping::Direct) => {
                Some(&segment.values)
            }
            _ => None,
        }
    }

    pub(in crate::local_primitives) fn locate(&self, row: usize) -> Result<(&KeyColumn, usize)> {
        let segments = self.segments.values.as_slice();
        let outside = || failed("match source ordinal exceeds its native column");
        #[cfg(all(test, debug_assertions))]
        if segments.len() > 1 {
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.matched_key_segment_lookups += 1;
            });
        }
        let (segment, offset) = if let Some((index, local)) = self.positions.locate(row) {
            (segments.get(index).ok_or_else(outside)?, local)
        } else {
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.matched_key_binary_searches += 1;
            });
            let end = self
                .positions
                .partition(segments, row, |segment| segment.start);
            let segment = segments[..end].last().ok_or_else(outside)?;
            (segment, row - segment.start)
        };
        // A regular final segment can be shorter. Never manufacture a
        // coordinate in its unused suffix, even for an untrusted position.
        let offset = match &segment.mapping {
            Mapping::Direct => offset,
            Mapping::Selected(selection) => selection.get(offset).ok_or_else(outside)?,
            Mapping::Repeated(rows) if offset < *rows => 0,
            Mapping::Repeated(_) => return Err(outside()),
        };
        if offset >= segment.values.len() {
            return Err(outside());
        }
        Ok((&segment.values, offset))
    }
}

#[derive(Clone, Copy)]
pub(in crate::local_primitives) enum KeyView<'a> {
    Direct(&'a KeyColumn),
    Matched {
        segments: &'a SegmentedKeys,
        positions: &'a [usize],
    },
    Nullable {
        segments: &'a SegmentedKeys,
        positions: &'a [SourceRow],
    },
}

impl<'a> KeyView<'a> {
    pub(in crate::local_primitives) fn flat(self) -> Option<(&'a KeyColumn, Option<&'a [usize]>)> {
        match self {
            Self::Direct(key) => Some((key, None)),
            Self::Matched {
                segments,
                positions,
            } => segments.single().map(|key| (key, Some(positions))),
            Self::Nullable { .. } => None,
        }
    }

    pub(in crate::local_primitives) fn len(self) -> usize {
        match self {
            Self::Direct(key) => key.len(),
            Self::Matched { positions, .. } => positions.len(),
            Self::Nullable { positions, .. } => positions.len(),
        }
    }

    pub(in crate::local_primitives) fn at(self, row: usize) -> Result<(&'a KeyColumn, usize)> {
        match self {
            Self::Direct(key) => Ok((key, row)),
            Self::Nullable {
                segments,
                positions,
            } => {
                // A null extension uses the same hash, equality and payload
                // as a stored NULL, even when the build has no rows.
                static NULL: KeyColumn = KeyColumn::Null(1);
                match positions
                    .get(row)
                    .ok_or_else(|| failed("match row exceeds its selection"))?
                    .get()
                {
                    Some(position) => segments.locate(position),
                    None => Ok((&NULL, 0)),
                }
            }
            Self::Matched {
                segments,
                positions,
            } => {
                let &position = positions
                    .get(row)
                    .ok_or_else(|| failed("match row exceeds its selection"))?;
                segments.locate(position)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matched_segment_locations_follow_the_original_coordinate_walk() {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let irregular: Vec<_> = (0..79).map(|i| i * 7 % 13).collect();
        for lengths in [
            &irregular[..],
            &[][..],
            &[0],
            &[1],
            &[4, 4],
            &[8, 8, 2],
            &[2, 2, 1, 2],
            &[1, 7, 3],
            &[0, 4, 4],
            &[4, 0, 4],
            &[4, 4, 0],
            &[0, 0, 0],
        ] {
            let mut segments = SegmentedKeys::try_with_capacity(&memory, lengths.len())
                .unwrap()
                .unwrap();
            let mut walk = Vec::new();
            for (part, &length) in lengths.iter().enumerate() {
                segments.push(walk.len(), KeyColumn::Null(length)).unwrap();
                walk.extend((0..length).map(|offset| (part, offset)));
                // Appending can change a formerly short last segment into
                // an interior one. Check every prefix in both directions.
                for row in (0..walk.len()).chain((0..walk.len()).rev()) {
                    let (values, offset) = segments.locate(row).unwrap();
                    assert_eq!(offset, walk[row].1);
                    let expected = &segments.segments.values[walk[row].0].values;
                    assert!(std::ptr::eq(values, expected));
                }
                assert!(segments.locate(walk.len()).is_err());
                assert!(segments.locate(usize::MAX).is_err());
            }
            assert!(segments.locate(walk.len()).is_err());
        }
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        let tiny = LiveMemoryPool::new(1).unwrap();
        assert!(
            SegmentedKeys::try_with_capacity(&tiny, 2)
                .unwrap()
                .is_none()
        );
        assert_eq!(tiny.snapshot().reserved_bytes, 0);
    }
}

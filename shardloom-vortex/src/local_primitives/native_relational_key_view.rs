//! Address an exact key in its immutable source or the already selected batch.
//! Multiple columns can share the matched positions without copying values.

use super::{KeyColumn, Result, failed};

pub(in crate::local_primitives) struct KeySegment {
    pub(in crate::local_primitives) start: usize,
    pub(in crate::local_primitives) values: KeyColumn,
}

impl KeySegment {
    pub(in crate::local_primitives) fn locate(
        segments: &[Self],
        row: usize,
    ) -> Result<(&KeyColumn, usize)> {
        let segment = match segments {
            [single] => single,
            _ => segments[..segments.partition_point(|segment| segment.start <= row)]
                .last()
                .ok_or_else(|| failed("match source ordinal exceeds its native column"))?,
        };
        let index = row
            .checked_sub(segment.start)
            .filter(|&index| index < segment.values.len())
            .ok_or_else(|| failed("match source ordinal exceeds its native column"))?;
        Ok((&segment.values, index))
    }
}

#[derive(Clone, Copy)]
pub(in crate::local_primitives) enum KeyView<'a> {
    Direct(&'a KeyColumn),
    Matched {
        segments: &'a [KeySegment],
        positions: &'a [usize],
    },
}

impl<'a> KeyView<'a> {
    pub(super) fn len(self) -> usize {
        match self {
            Self::Direct(key) => key.len(),
            Self::Matched { positions, .. } => positions.len(),
        }
    }

    pub(in crate::local_primitives) fn at(self, row: usize) -> Result<(&'a KeyColumn, usize)> {
        match self {
            Self::Direct(key) => Ok((key, row)),
            Self::Matched {
                segments,
                positions,
            } => {
                let &position = positions
                    .get(row)
                    .ok_or_else(|| failed("match row exceeds its selection"))?;
                KeySegment::locate(segments, position)
            }
        }
    }
}

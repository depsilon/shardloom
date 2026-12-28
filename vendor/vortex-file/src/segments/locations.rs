// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom on 2026-12-23: lend the original file and metadata
// tables to vortex-io without changing their allocator or making a copy.

use vortex_buffer::Alignment;
use vortex_io::segments::SegmentLocation;
use vortex_io::segments::SegmentLocations;

use crate::SegmentMap;
use crate::SegmentSpec;
use crate::footer::MetadataSegments;

/// The source's existing base and metadata tables, without a concatenation copy.
pub(crate) struct SourceSegments {
    base: SegmentMap,
    metadata: Option<MetadataSegments>,
}

impl SourceSegments {
    pub(crate) fn new(base: SegmentMap, metadata: Option<MetadataSegments>) -> Self {
        Self { base, metadata }
    }

    fn get(&self, index: usize) -> Option<&SegmentSpec> {
        if index < self.base.len() {
            self.base.get(index)
        } else {
            self.metadata
                .as_ref()?
                .get(index - self.base.len())
                .map(|(_, segment)| segment)
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &SegmentSpec> {
        self.base.iter().chain(
            self.metadata
                .iter()
                .flat_map(|metadata| metadata.iter().map(|(_, segment)| segment)),
        )
    }
}


impl From<&SegmentSpec> for SegmentLocation {
    fn from(spec: &SegmentSpec) -> Self {
        Self {
            offset: spec.offset,
            length: spec.length,
            alignment: spec.alignment,
        }
    }
}

impl SegmentLocations for SegmentMap {
    fn location(&self, index: usize) -> Option<SegmentLocation> {
        self.get(index).map(SegmentLocation::from)
    }

    fn max_alignment(&self) -> Alignment {
        self.iter()
            .map(|spec| spec.alignment)
            .max()
            .unwrap_or_else(Alignment::none)
    }
}

impl SegmentLocations for SourceSegments {
    fn location(&self, index: usize) -> Option<SegmentLocation> {
        self.get(index).map(SegmentLocation::from)
    }

    fn max_alignment(&self) -> Alignment {
        self.iter()
            .map(|spec| spec.alignment)
            .max()
            .unwrap_or_else(Alignment::none)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    #[test]
    fn source_segments_borrows_original_base_and_metadata_tables() {
        for width in [0, 1, 8] {
            let base: Arc<[SegmentSpec]> = (0..width)
                .map(|index| SegmentSpec {
                    offset: index as u64,
                    length: 0,
                    alignment: Alignment::none(),
                })
                .collect();
            let metadata = MetadataSegments::from_unchecked(
                (0..16)
                    .map(|index| {
                        (
                            format!("metadata-{index}"),
                            SegmentSpec {
                                offset: 128 * index,
                                length: 0,
                                alignment: Alignment::new(128),
                            },
                        )
                    })
                    .collect(),
            );
            let source = SourceSegments::new(Arc::clone(&base).into(), Some(metadata.clone()));
            for (index, original) in base.iter().enumerate() {
                assert!(std::ptr::eq(source.get(index).unwrap(), original));
            }
            for (index, (_, original)) in metadata.iter().enumerate() {
                assert!(std::ptr::eq(source.get(width + index).unwrap(), original));
            }
            assert_eq!(source.iter().count(), width + 16);
            assert_eq!(source.max_alignment(), Alignment::new(128));
            assert_eq!(source.location(width + 15).unwrap().offset, 128 * 15);
            assert!(source.location(width + 16).is_none());
            assert!(source.get(width + 16).is_none());
            assert!(source.get(usize::MAX).is_none());
        }
        let empty = SourceSegments::new(SegmentMap::default(), None);
        assert_eq!(empty.iter().count(), 0);
        assert!(empty.location(0).is_none());
        assert_eq!(empty.max_alignment(), Alignment::none());
    }


}

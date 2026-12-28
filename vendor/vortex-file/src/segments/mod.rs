// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

// Modified by ShardLoom on 2026-12-23 to retain allocator-owned segment maps.

mod cache;
mod locations;
pub(crate) mod writer;

pub use cache::*;
pub(crate) use locations::SourceSegments;
pub use vortex_io::segments::BufferSegmentSource;
pub use vortex_io::segments::FileSegmentSource;
pub use vortex_io::segments::ReadEvent;
pub use vortex_io::segments::RequestMetrics;

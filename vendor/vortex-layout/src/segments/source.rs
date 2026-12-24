// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom. See README.shardloom.md for the local changes.

use std::sync::Arc;

use futures::FutureExt as _;
use vortex_array::buffer::BufferHandle;
use vortex_array::memory::HostAllocatorRef;

use crate::segments::SegmentId;
pub use vortex_scan::source::SegmentFuture;
pub use vortex_scan::source::SegmentSource;

/// Relocates host segment buffers into an explicit reader storage allocator.
pub(crate) struct StorageAllocatedSegmentSource {
    inner: Arc<dyn SegmentSource>,
    allocator: HostAllocatorRef,
}

impl StorageAllocatedSegmentSource {
    pub(crate) fn wrap(
        inner: Arc<dyn SegmentSource>,
        allocator: HostAllocatorRef,
    ) -> Arc<dyn SegmentSource> {
        Arc::new(Self { inner, allocator })
    }
}

impl SegmentSource for StorageAllocatedSegmentSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let future = self.inner.request(id);
        let allocator = Arc::clone(&self.allocator);
        async move {
            let handle = future.await?;
            if !handle.is_on_host() {
                return Ok(handle);
            }
            let alignment = handle.alignment();
            let source = handle.unwrap_host();
            let mut dst = allocator.allocate(source.len(), alignment)?;
            dst.as_mut_slice().copy_from_slice(source.as_ref());
            drop(source);
            Ok(BufferHandle::new_host(dst.freeze()))
        }
        .boxed()
    }
}

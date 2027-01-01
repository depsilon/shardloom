//! Complete physical input survives an encoded reduction without saving
//! its answer. A hit still traverses the provider, levels and validation.

use super::{Arc, Coverage, PathBuf, Region, SourceIdentity, Store};
use crate::resident_session::OwnedLocalRead;
use bytes::Bytes;
use shardloom_core::Result;

/// Only the positional reader can create a new full allocation here.
/// The bytes retain their original pool lease. Never publish a slice.
#[derive(Clone)]
pub(crate) struct Block {
    field: usize,
    offset: u64,
    size: usize,
    bytes: Bytes,
    borrowed: bool,
}

impl Block {
    pub(crate) fn request(field: usize, offset: u64, size: usize) -> Self {
        Self {
            field,
            offset,
            size,
            bytes: Bytes::new(),
            borrowed: false,
        }
    }

    /// Reserved after dropping all pins on neighboring fields. A hit has
    /// the same whole-allocation backing as the original positional read.
    pub(crate) fn fill(&mut self, source: &OwnedLocalRead) -> Result<u64> {
        if !self.borrowed {
            self.bytes = source.bytes(self.offset, self.size)?;
        }
        Ok(self.read_bytes())
    }

    fn read_bytes(&self) -> u64 {
        if self.borrowed {
            0
        } else {
            self.bytes.len() as u64
        }
    }

    pub(crate) fn offset(&self) -> u64 {
        self.offset
    }

    pub(crate) fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    #[cfg(test)]
    pub(crate) fn fixture(offset: u64, bytes: Bytes) -> Self {
        Self {
            field: 0,
            offset,
            size: bytes.len(),
            bytes,
            borrowed: false,
        }
    }
}

/// A reader can offer verified inputs only to the operation, region and
/// generation that admitted their physical ranges. This ticket is never
/// retained by the directory.
pub(crate) struct Publication {
    source: Arc<SourceIdentity>,
    region: Region,
    operation: u64,
    epoch: u64,
}

impl Store {
    pub(crate) fn resolve_blocks(
        &self,
        source: &OwnedLocalRead,
        region: Region,
        operation: u64,
        publish: bool,
        requests: &mut [Block],
    ) -> Option<Publication> {
        if region.rows == 0
            || (!publish && !self.has_blocks.load(std::sync::atomic::Ordering::Acquire))
            || !source.belongs_to(&self.memory)
        {
            return None;
        }
        let identity = source.identity();
        let (epoch, records) =
            self.candidates(identity, region, operation, self.metadata_limit(0)?, true)?;
        for record in records.iter().map_while(Option::as_ref) {
            for block in requests.iter_mut().filter(|b| !b.borrowed) {
                if let Ok(i) = record
                    .blocks
                    .binary_search_by_key(&block.field, |b| b.field)
                {
                    let candidate = &record.blocks[i];
                    if block.offset == candidate.offset && block.size == candidate.bytes.len() {
                        block.bytes = candidate.bytes.clone();
                        block.borrowed = true;
                    }
                }
            }
        }
        publish.then(|| Publication {
            source: Arc::clone(identity),
            region,
            operation,
            epoch,
        })
    }

    /// Called after exact extent and generation checks. The normal
    /// operation barrier still has to succeed before another reader can hit.
    pub(crate) fn stage_blocks(
        &self,
        ticket: &Publication,
        operation: u64,
        input: &[Block],
    ) -> Option<u64> {
        let source = &ticket.source;
        let region = ticket.region;
        if ticket.operation != operation || input.iter().any(|b| b.size != b.bytes.len()) {
            return None;
        }
        let fresh = input.iter().filter(|b| !b.borrowed && !b.bytes.is_empty());
        let count = fresh.clone().count();
        if count == 0 {
            return self.retained_bytes();
        }
        if !input.is_sorted_by(|a, b| a.field < b.field) {
            return None;
        }
        let path_bytes = source.path().as_os_str().len();
        let bytes = count
            .checked_mul(size_of::<Block>() + 64)?
            .checked_add(path_bytes)?
            .checked_add(4096)? as u64;
        let limit = self.metadata_limit(bytes)?;
        let retained = fresh
            .clone()
            .try_fold(bytes, |n, block| n.checked_add(block.read_bytes()))?;
        if retained > limit {
            return None;
        }
        let metadata = self.memory.try_reserve(bytes).ok()??;
        let mut path = PathBuf::new();
        path.try_reserve_exact(path_bytes).ok()?;
        path.push(source.path());
        let mut blocks = Vec::new();
        blocks.try_reserve_exact(count).ok()?;
        if path.capacity() > path_bytes || blocks.capacity() > count {
            return None;
        }
        blocks.extend(fresh.cloned());
        let record = Coverage {
            path,
            generation: source.generation.clone(),
            region,
            fields: Vec::new(),
            fragments: Vec::new(),
            blocks,
            filled: region.rows,
            validated: true,
            bytes: retained,
            _metadata: metadata,
        };
        self.insert(record, operation, limit, Some(ticket.epoch))?;
        self.retained_bytes()
    }
}

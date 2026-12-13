//! Account for each successful partial write and collect exactly the two
//! byte ranges the held-generation reader verifies. Memory stays bounded
//! even when a write crosses both envelope boundaries.

use super::{
    BOUNDED_HEAD_BYTES, CHECKSUM_SCRATCH_BYTES, Result, RunFileGeneration, capture_run_generation,
    io_error,
};
use sha2::{Digest, Sha256};
use std::{fs::File, io::Write, sync::Arc};

pub(super) struct WrittenQueryRun {
    pub(super) bytes: u64,
    pub(super) generation: RunFileGeneration,
    pub(super) head_digest: [u8; 32],
    pub(super) tail_digest: [u8; 32],
}

pub(super) struct QuotaWriter {
    file: File,
    quota: Arc<crate::query_spill_quota::Quota>,
    remaining: u64,
    pub(super) written: u64,
    head_digest: Sha256,
    head_hashed: usize,
    tail_ring: Box<[u8]>,
    tail_pos: usize,
}
impl QuotaWriter {
    pub(super) fn new(
        file: File,
        quota: Arc<crate::query_spill_quota::Quota>,
        remaining: u64,
    ) -> Self {
        #[cfg(unix)]
        {
            const _: () =
                assert!(BOUNDED_HEAD_BYTES == crate::resident_session::BOUNDED_ENVELOPE_HEAD_BYTES);
            const _: () = assert!(
                CHECKSUM_SCRATCH_BYTES == crate::resident_session::BOUNDED_ENVELOPE_TAIL_BYTES
            );
        }
        Self {
            file,
            quota,
            remaining,
            written: 0,
            head_digest: Sha256::new(),
            head_hashed: 0,
            tail_ring: vec![0_u8; CHECKSUM_SCRATCH_BYTES].into_boxed_slice(),
            tail_pos: 0,
        }
    }

    fn record_tail(&mut self, chunk: &[u8]) {
        if chunk.is_empty() {
            return;
        }
        let capacity = self.tail_ring.len();
        if chunk.len() >= capacity {
            self.tail_ring
                .copy_from_slice(&chunk[chunk.len() - capacity..]);
            self.tail_pos = 0;
            return;
        }
        let first = chunk.len().min(capacity - self.tail_pos);
        self.tail_ring[self.tail_pos..self.tail_pos + first].copy_from_slice(&chunk[..first]);
        if first < chunk.len() {
            let rem = chunk.len() - first;
            self.tail_ring[..rem].copy_from_slice(&chunk[first..]);
        }
        self.tail_pos = (self.tail_pos + chunk.len()) % capacity;
    }

    pub(super) fn finish(mut self) -> Result<WrittenQueryRun> {
        self.file.flush().map_err(io_error)?;
        let generation = capture_run_generation(&self.file.metadata().map_err(io_error)?)?;
        let bytes = self.written;
        let (head_digest, tail_digest) = self.finish_digests();
        Ok(WrittenQueryRun {
            bytes,
            generation,
            head_digest,
            tail_digest,
        })
    }

    fn finish_digests(self) -> ([u8; 32], [u8; 32]) {
        let mut tail_digest = Sha256::new();
        let capacity = self.tail_ring.len();
        if self.written < capacity as u64 {
            let valid = usize::try_from(self.written).unwrap_or(capacity);
            tail_digest.update(&self.tail_ring[..valid]);
        } else {
            tail_digest.update(&self.tail_ring[self.tail_pos..]);
            tail_digest.update(&self.tail_ring[..self.tail_pos]);
        }
        (
            self.head_digest.finalize().into(),
            tail_digest.finalize().into(),
        )
    }
}
impl Write for QuotaWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > self.remaining {
            return Err(std::io::Error::other(
                "native sort spill byte quota exhausted",
            ));
        }
        let pending = self
            .quota
            .reserve(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
            .map_err(std::io::Error::other)?;
        let count = self.file.write(bytes)?;
        pending
            .commit(count as u64)
            .map_err(std::io::Error::other)?;
        let chunk = &bytes[..count];
        if self.head_hashed < BOUNDED_HEAD_BYTES {
            let take = chunk.len().min(BOUNDED_HEAD_BYTES - self.head_hashed);
            self.head_digest.update(&chunk[..take]);
            self.head_hashed += take;
        }
        self.record_tail(chunk);
        self.remaining -= count as u64;
        self.written += count as u64;
        Ok(count)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

//! Size admitted IPC ranges without decoding a value or requesting a
//! skipped field. The caller has already checked the block and the entire
//! directory with the empty projection of the owned Arrow decoder.

use super::{Reader, Result, add, failed};
use arrow_ipc::{Block, CompressionType};

// One-shot Zstandard uses the pinned decoder context for the reader's
// lifetime. The context test checks this allowance against that provider.
const ZSTD_CONTEXT: u64 = 256 << 10;

// The LZ4 block descriptor bounds transient input and output storage in
// the pinned IPC reader. Only the first six bytes of the frame are needed.
// Keep the actual format checks and allocation with the decoder.
fn lz4_scratch(reader: &Reader, start: u64, bytes: u64) -> Result<u64> {
    if bytes < 6 {
        return Ok(u64::MAX);
    }
    let mut header = [0; 6];
    reader.input.read_exact_at(&mut header, start)?;
    match header {
        [0x02, 0x21, 0x4c, 0x18, ..] => Ok(16 << 20),
        [0x04, 0x22, 0x4d, 0x18, flags, descriptor] => {
            let capacity = match descriptor >> 4 {
                4 => 64 << 10,
                5 => 256 << 10,
                6 => 1 << 20,
                7 => 4 << 20,
                _ => return Ok(u64::MAX),
            };
            // Linked frames retain the preceding output and 64 KiB history.
            let history = if flags & 0x20 == 0 {
                capacity + (64 << 10)
            } else {
                0
            };
            Ok(2 * capacity + history)
        }
        _ => Ok(u64::MAX),
    }
}

/// Include the live wire block and all selected decompression outputs.
/// Unknown framing denies multiple readers. The ordinary decoder remains
/// responsible for any payload diagnostic in physical order.
pub(super) fn decoded_block(
    reader: &Reader,
    block: &Block,
    metadata: &[u8],
    sizes: &[u64],
    roots: &[usize],
) -> Result<u64> {
    // Both the continuation marker and legacy length prefix are legal.
    // The checked decoder consumed this exact metadata owner.
    let prefix = if metadata.starts_with(&[255; 4]) {
        8
    } else {
        4
    };
    let message = arrow_ipc::root_as_message(
        metadata
            .get(prefix..)
            .ok_or_else(|| failed("truncated IPC directory prefix"))?,
    )
    .map_err(failed)?;
    let batch = message
        .header_as_record_batch()
        .ok_or_else(|| failed("missing IPC batch header"))?;
    let wire = u64::try_from(block.bodyLength()).map_err(failed)?;
    let mut extent = add(wire, metadata.len() as u64)?;
    let Some(compression) = batch.compression() else {
        return Ok(extent);
    };
    let mut scratch = 0;
    let body = add(
        u64::try_from(block.offset()).map_err(failed)?,
        metadata.len() as u64,
    )?;
    let buffers = batch
        .buffers()
        .ok_or_else(|| failed("IPC directory missing buffers"))?;
    let mut buffers = buffers.iter().filter(|buffer| buffer.length() != 0);
    let ordered = roots.windows(2).all(|pair| pair[0] < pair[1]);
    for (index, &bytes) in sizes.iter().enumerate() {
        // Match local_projection's row carrier for a missing-only projection.
        let selected = if roots.is_empty() {
            index == 0
        } else if ordered {
            roots.binary_search(&index).is_ok()
        } else {
            roots.contains(&index)
        };
        // The decoder reports the sum of physical buffer lengths per
        // root, including nested and variadic children, without padding.
        let mut remaining = bytes;
        while remaining != 0 {
            reader.cancellation.check()?;
            let buffer = buffers
                .next()
                .ok_or_else(|| failed("incomplete IPC buffer directory"))?;
            let length = u64::try_from(buffer.length()).map_err(failed)?;
            remaining = remaining
                .checked_sub(length)
                .ok_or_else(|| failed("IPC root buffer extent mismatch"))?;
            if !selected {
                continue;
            }
            let offset = u64::try_from(buffer.offset()).map_err(failed)?;
            if length < 8 || add(offset, length)? > wire {
                return Ok(u64::MAX);
            }
            let mut prefix = [0; 8];
            reader
                .input
                .read_exact_at(&mut prefix, add(body, offset)?)?;
            let decoded = i64::from_le_bytes(prefix);
            // A -1 frame is stored raw. Its bytes already belong to wire.
            if decoded == -1 {
                continue;
            }
            let Ok(decoded) = u64::try_from(decoded) else {
                return Ok(u64::MAX);
            };
            // AdmittedBuffer rounds the backing allocation to a cache line.
            // Its boxed credit survives the decoder alongside that allocation.
            let capacity = decoded.checked_next_multiple_of(64).unwrap_or(u64::MAX);
            extent = extent
                .saturating_add(capacity)
                .saturating_add(super::memory::reservation_metadata() as u64);
            if length > 8 || decoded != 0 {
                // Each buffer is decompressed in turn. The reader retains
                // the output, while codec scratch is reused or released.
                let bytes = match compression.codec() {
                    CompressionType::ZSTD => ZSTD_CONTEXT,
                    CompressionType::LZ4_FRAME => {
                        lz4_scratch(reader, add(add(body, offset)?, 8)?, length - 8)?
                    }
                    _ => return Ok(u64::MAX),
                };
                scratch = scratch.max(bytes);
            }
        }
    }
    if buffers.next().is_some() {
        return Ok(u64::MAX);
    }
    Ok(extent.saturating_add(scratch))
}

#[cfg(test)]
#[test]
fn ipc_workspace_covers_the_pinned_zstd_decoder() {
    let memory = shardloom_exec::live_memory::LiveMemoryPool::new(ZSTD_CONTEXT).unwrap();
    let mut decoder = vortex_zstd::DecoderWorkspace::default();
    decoder
        .prepare(&crate::owned_buffers::ReservedHostAllocator::new(
            memory.clone(),
        ))
        .unwrap();
    let held = memory.snapshot().reserved_bytes;
    assert!(held > 0 && held <= ZSTD_CONTEXT);
    drop(decoder);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

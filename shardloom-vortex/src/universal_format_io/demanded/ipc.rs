//! IPC physical messages keep independent byte, schema and decoder owners.
//! A projection may omit file buffers. A row slice never shrinks a decode unit.

use super::{ExactPayload, OwnedLocalRead, Result, failed, generic::decoder::source_error};
use crate::universal_format_io::owned_batch::OwnedBatch;
use arrow_buffer::Buffer;
use arrow_ipc::{
    Block, MessageHeader, MetadataVersion,
    reader::{OwnedFileDecoder, OwnedRecordBatch, OwnedSchema},
};
use shardloom_exec::{
    compute_pool::CancellationToken,
    live_memory::{Budgeted, LiveMemoryPool, MemoryLease},
};
use std::{mem::size_of, sync::Arc};

#[path = "ipc_memory.rs"]
mod memory;
#[cfg(test)]
#[path = "ipc_tests.rs"]
mod tests;
#[path = "ipc_workspace.rs"]
mod workspace;

pub(super) struct Metadata {
    pub(super) schema: OwnedSchema,
    version: MetadataVersion,
    layout: Layout,
    _credit: MemoryLease,
}

enum Layout {
    File {
        dictionaries: Vec<Block>,
        batches: Vec<Block>,
        boundary: u64,
    },
    Stream {
        start: u64,
    },
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| failed("IPC source extent overflow"))
}

// OwnedLocalRead credits the exact Vec payload. Admit its Bytes owner record,
// this extra owner record, Arrow's shared Bytes record and their Arc headers
// separately. These are named structures, not allocator bookkeeping or RSS.
fn wire(
    input: &OwnedLocalRead,
    start: u64,
    length: usize,
    memory: &LiveMemoryPool,
) -> Result<Buffer> {
    let controls = size_of::<Budgeted<Vec<u8>>>()
        + size_of::<OwnedBytes>()
        + size_of::<bytes::Bytes>()
        + size_of::<Buffer>()
        + 12 * size_of::<usize>();
    let credit = memory.reserve(u64::try_from(controls).map_err(failed)?)?;
    let bytes = input.bytes(start, length)?;
    Ok(Buffer::from(bytes::Bytes::from_owner(OwnedBytes {
        bytes,
        _credit: credit,
    })))
}

struct OwnedBytes {
    bytes: bytes::Bytes,
    _credit: MemoryLease,
}
impl AsRef<[u8]> for OwnedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Keep the exact physical allocation visible to the native intake. The sealed
/// batch owns its credit until the shared import has either reserved the full
/// allocation or copied the buffer. The caller cannot supply an Arrow owner.
fn private_range(
    input: &OwnedLocalRead,
    start: u64,
    length: usize,
    credit: &mut MemoryLease,
) -> Result<Buffer> {
    // Cover the Arrow Bytes record and Arc header before constructing it.
    let control = size_of::<Buffer>()
        + 12 * size_of::<usize>()
        + if credit.bytes() == 0 {
            // Shared tuple retaining the decoder's owner and this lease.
            size_of::<Arc<dyn Send + Sync>>() + size_of::<MemoryLease>() + 2 * size_of::<usize>()
        } else {
            0
        };
    credit.resize(add(
        credit.bytes(),
        u64::try_from(control).map_err(failed)?,
    )?)?;
    let (data, mut payload) = input.allocation(start, length)?.into_parts();
    if let Err(error) = credit.absorb(&mut payload) {
        drop(data);
        return Err(error);
    }
    Ok(Buffer::from_vec(data))
}

/// Return the metadata start/length and body start, without heap allocation.
fn header(input: &OwnedLocalRead, position: u64) -> Result<Option<(u64, usize, u64)>> {
    if position == input.len() {
        return Ok(None);
    }
    let mut length = [0; 4];
    input.read_exact_at(&mut length, position)?;
    let start = if length == [255; 4] {
        input.read_exact_at(&mut length, add(position, 4)?)?;
        add(position, 8)?
    } else {
        add(position, 4)?
    };
    let length = usize::try_from(i32::from_le_bytes(length)).map_err(failed)?;
    if length == 0 {
        return Ok(None);
    }
    let body = add(start, length as u64)?;
    if body > input.len() {
        return Err(failed("truncated IPC message metadata"));
    }
    Ok(Some((start, length, body)))
}

/// The schema inspector reads the same file or stream framing as a demand reader but
/// does not allocate, interpret or require a batch index.
pub(in crate::universal_format_io) fn file_schema(
    input: &OwnedLocalRead,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<OwnedSchema> {
    if let Some(schema) = with_file_footer(input, memory, cancellation, |schema, _, _| Ok(schema))?
    {
        return Ok(schema);
    }
    Ok(stream_schema(input, memory, cancellation)?.0)
}

fn stream_schema(
    input: &OwnedLocalRead,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<(OwnedSchema, MetadataVersion, Layout)> {
    let admission = memory::new(memory, cancellation)?;
    let (start, length, body) =
        header(input, 0)?.ok_or_else(|| failed("IPC stream has no schema message"))?;
    if length > super::super::metadata::MAX_FOOTER_BYTES {
        return Err(failed("IPC stream schema exceeds metadata admission"));
    }
    let bytes = wire(input, start, length, memory)?;
    let message = arrow_ipc::root_as_message(&bytes).map_err(failed)?;
    if message.bodyLength() != 0 {
        return Err(failed("IPC schema message has a body"));
    }
    let schema = message
        .header_as_schema()
        .ok_or_else(|| failed("IPC first stream message is not a schema"))?;
    let schema = arrow_ipc::reader::read_schema_with_memory(schema, admission.as_ref())
        .map_err(source_error)?;
    cancellation.check()?;
    Ok((schema, message.version(), Layout::Stream { start: body }))
}

fn with_file_footer<T>(
    input: &OwnedLocalRead,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
    visit: impl FnOnce(OwnedSchema, arrow_ipc::Footer<'_>, u64) -> Result<T>,
) -> Result<Option<T>> {
    cancellation.check()?;
    if input.len() < 6 {
        return Ok(None);
    }
    let mut magic = [0; 6];
    input.read_exact_at(&mut magic, 0)?;
    if &magic != b"ARROW1" {
        return Ok(None);
    }
    if input.len() < 16 {
        return Err(failed("IPC file is too short"));
    }
    let mut tail = [0; 10];
    input.read_exact_at(&mut tail, input.len() - 10)?;
    let length = arrow_ipc::reader::read_footer_length(tail).map_err(source_error)?;
    if length == 0
        || length > super::super::metadata::MAX_FOOTER_BYTES
        || length as u64 > input.len() - 16
    {
        return Err(failed("IPC footer is malformed or exceeds admission"));
    }
    let boundary = input.len() - 10 - length as u64;
    let bytes = wire(input, boundary, length, memory)?;
    let footer = arrow_ipc::root_as_footer(&bytes).map_err(failed)?;
    let schema = footer
        .schema()
        .ok_or_else(|| failed("IPC footer has no schema"))?;
    let admission = memory::new(memory, cancellation)?;
    let schema = arrow_ipc::reader::read_schema_with_memory(schema, admission.as_ref())
        .map_err(source_error)?;
    cancellation.check()?;
    visit(schema, footer, boundary).map(Some)
}

pub(super) fn discover(
    input: &OwnedLocalRead,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<Arc<Metadata>> {
    cancellation.check()?;
    let mut credit = memory.reserve((size_of::<Metadata>() + 2 * size_of::<usize>()) as u64)?;
    let file = with_file_footer(input, memory, cancellation, |schema, footer, boundary| {
        let dictionaries = footer.dictionaries();
        let batches = footer
            .recordBatches()
            .ok_or_else(|| failed("IPC footer has no batch index"))?;
        let count = dictionaries
            .map_or(0, |blocks| blocks.len())
            .checked_add(batches.len())
            .ok_or_else(|| failed("IPC block index count overflow"))?;
        let capacity = count
            .checked_mul(size_of::<Block>())
            .ok_or_else(|| failed("IPC block index capacity overflow"))?;
        credit.resize(add(
            credit.bytes(),
            u64::try_from(capacity).map_err(failed)?,
        )?)?;
        let dictionaries = copy_blocks(dictionaries, boundary)?;
        let batches = copy_blocks(Some(batches), boundary)?;
        Ok((
            schema,
            footer.version(),
            Layout::File {
                dictionaries,
                batches,
                boundary,
            },
        ))
    })?;
    let (schema, version, layout) = if let Some(file) = file {
        file
    } else {
        stream_schema(input, memory, cancellation)?
    };
    cancellation.check()?;
    Ok(Arc::new(Metadata {
        schema,
        version,
        layout,
        _credit: credit,
    }))
}

fn block_extent(block: &Block, boundary: u64) -> Result<(u64, usize)> {
    let start = u64::try_from(block.offset()).map_err(failed)?;
    let metadata = u64::try_from(block.metaDataLength()).map_err(failed)?;
    let body = u64::try_from(block.bodyLength()).map_err(failed)?;
    let length = add(metadata, body)?;
    if start < 8 || metadata < 4 || add(start, length)? > boundary {
        return Err(failed("IPC block exceeds admitted file body"));
    }
    Ok((start, usize::try_from(length).map_err(failed)?))
}

fn copy_blocks(
    blocks: Option<flatbuffers::Vector<'_, Block>>,
    boundary: u64,
) -> Result<Vec<Block>> {
    let count = blocks.map_or(0, |blocks| blocks.len());
    let mut output = Vec::new();
    output.try_reserve_exact(count).map_err(failed)?;
    if output.capacity() > count {
        return Err(failed("IPC block index exceeds admitted capacity"));
    }
    if let Some(blocks) = blocks {
        for block in blocks {
            block_extent(block, boundary)?;
            output.push(*block);
        }
    }
    Ok(output)
}

/// A file directory is sufficient for an empty projection. This affects
/// record batches only. Streams and dictionary messages stay contiguous.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BatchRead {
    Complete,
    PrivateComplete,
    Directory,
    Ranges,
    PrivateRanges,
}

impl Metadata {
    pub(super) fn independent_batches(&self) -> Option<usize> {
        match &self.layout {
            Layout::File { batches, .. } if self.supports_metadata_count() => Some(batches.len()),
            _ => None,
        }
    }

    fn supports_metadata_count(&self) -> bool {
        matches!(&self.layout, Layout::File { dictionaries, .. } if dictionaries.is_empty())
            && self.schema.dictionary_field_count() == 0
    }
}

/// This wire estimate only screens out unproductive directory opens.
/// The checked directory adds decoded buffer sizes before scheduling.
pub(super) fn range_workspace(
    files: &[super::generic::File],
    context: &super::NativeExecutionContext<'_>,
) -> Result<Option<u64>> {
    let mut headers = 0;
    let mut payload = 0;
    let mut largest = 0;
    for file in files {
        context.check_cancelled()?;
        let Layout::File { batches, .. } = &file.ipc_metadata()?.layout else {
            return Ok(None);
        };
        for (index, block) in batches.iter().enumerate() {
            if index.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let header = u64::try_from(block.metaDataLength()).map_err(failed)?;
            let body = u64::try_from(block.bodyLength()).map_err(failed)?;
            headers = add(headers, header)?;
            payload = add(payload, body)?;
            largest = largest.max(add(header, body)?);
        }
    }
    Ok((payload >= 64 * 1024 && payload > headers).then_some(largest))
}

/// Byte upper bound and mandatory header costs from the held descriptors.
pub(super) fn directory_cost(
    files: &[super::generic::File],
    context: &super::NativeExecutionContext<'_>,
) -> Result<super::projected_read::ReadBound> {
    let mut headers = 0;
    let mut bodies = 0;
    for file in files {
        context.check_cancelled()?;
        let Layout::File { batches, .. } = &file.ipc_metadata()?.layout else {
            return Err(failed("indexed projection lost its held directory"));
        };
        for (index, block) in batches.iter().enumerate() {
            if index.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            headers = add(
                headers,
                u64::try_from(block.metaDataLength()).map_err(failed)?,
            )?;
            bodies = add(bodies, u64::try_from(block.bodyLength()).map_err(failed)?)?;
        }
    }
    Ok(super::projected_read::ReadBound {
        total: add(headers, bodies)?,
        unavoidable: headers.saturating_mul(2),
    })
}

pub(super) fn count_files(
    files: &[super::generic::File],
    context: &super::NativeExecutionContext<'_>,
) -> Result<Option<(u64, u64)>> {
    for file in files {
        context.check_cancelled()?;
        if !file.ipc_metadata()?.supports_metadata_count() {
            return Ok(None);
        }
    }
    visit_directories(files, context, Directory::Rows, |_, _, _| Ok(())).map(Some)
}

/// Only independent range admission inspects compression framing. Counting
/// and ranking keep their header-only contracts.
pub(super) enum Directory<'a> {
    Rows,
    Costs(&'a mut [u64]),
    Ranges {
        sizes: &'a mut [u64],
        roots: &'a [usize],
        workspace: &'a mut u64,
    },
}

impl Directory<'_> {
    fn sizes(&mut self) -> Option<&mut [u64]> {
        match self {
            Self::Rows => None,
            Self::Costs(sizes) | Self::Ranges { sizes, .. } => Some(sizes),
        }
    }
}

pub(super) fn visit_directories(
    files: &[super::generic::File],
    context: &super::NativeExecutionContext<'_>,
    mut directory: Directory<'_>,
    mut visit: impl FnMut(super::SourceGroup, &Block, &[u64]) -> Result<()>,
) -> Result<(u64, u64)> {
    let memory = context.memory();
    let _credit =
        memory.reserve((size_of::<super::LocalReadMetrics>() + 2 * size_of::<usize>()) as u64)?;
    let metrics = Arc::new(super::LocalReadMetrics::default());
    let mut rows = 0_u64;
    let mut bytes = 0_u64;
    for (file_index, file) in files.iter().enumerate() {
        context.check_cancelled()?;
        let metadata = file.ipc_metadata()?;
        let Layout::File { batches, .. } = &metadata.layout else {
            return Err(failed("IPC directory requires an indexed file"));
        };
        let input =
            context.local_source_reader(Arc::clone(&file.identity), Arc::clone(&metrics))?;
        let mut reader = Reader::new(
            input,
            Arc::clone(metadata),
            &[],
            memory,
            context.cancellation(),
            false,
        )?;
        for (index, block) in batches.iter().enumerate() {
            let batch = reader
                .next_with_directory(&mut directory)?
                .ok_or_else(|| failed("IPC directory ended before its batch index"))?;
            if batch.num_columns() != 0 {
                return Err(failed("IPC metadata count returned a payload column"));
            }
            let length = batch.num_rows() as u64;
            let group = super::SourceGroup {
                file: file_index,
                index,
                first_row: rows,
                rows: length,
            };
            rows = super::metadata_count::add_rows(rows, length)?;
            visit(group, block, directory.sizes().unwrap_or_default())?;
        }
        bytes = add(
            bytes,
            metrics.bytes.swap(0, std::sync::atomic::Ordering::Relaxed),
        )?;
    }
    context.check_cancelled()?;
    Ok((rows, bytes))
}

/// Charge exactly the access mode selected by `Reader::new`. A full block
/// includes padding, while ranges request only the projected wire buffers.
pub(super) fn projected_bytes(block: &Block, sizes: &[u64], roots: &[usize]) -> Result<u64> {
    let header = u64::try_from(block.metaDataLength()).map_err(failed)?;
    if roots.iter().copied().eq(0..sizes.len()) {
        return add(header, u64::try_from(block.bodyLength()).map_err(failed)?);
    }
    roots.iter().try_fold(header, |bytes, &root| {
        let size = sizes
            .get(root)
            .ok_or_else(|| failed("IPC projection exceeds its directory"))?;
        add(bytes, *size)
    })
}

fn independently_decoded(input: &Buffer, framed: bool) -> bool {
    framed
        && input
            .first_chunk::<8>()
            .is_some_and(|size| i64::from_le_bytes(*size) >= 0)
}

pub(super) struct Reader {
    decoder: Option<OwnedFileDecoder>,
    input: OwnedLocalRead,
    metadata: Arc<Metadata>,
    memory: LiveMemoryPool,
    cancellation: CancellationToken,
    dictionary: usize,
    batch: usize,
    end_batch: Option<usize>,
    position: u64,
    batch_read: BatchRead,
    _credit: MemoryLease,
}

impl Reader {
    pub(super) fn new(
        input: OwnedLocalRead,
        metadata: Arc<Metadata>,
        projection: &[usize],
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        private: bool,
    ) -> Result<Self> {
        cancellation.check()?;
        let credit = memory.reserve(size_of::<Self>() as u64)?;
        let decoder = OwnedFileDecoder::new(
            metadata.schema.clone(),
            metadata.version,
            Some(projection),
            memory::new(memory, cancellation)?,
        )
        .map_err(source_error)?;
        let position = match metadata.layout {
            Layout::Stream { start } => start,
            Layout::File { .. } => 0,
        };
        let batch_read = match &metadata.layout {
            Layout::Stream { .. } => BatchRead::Complete,
            Layout::File { .. } if projection.is_empty() => BatchRead::Directory,
            Layout::File { .. }
                if projection
                    .iter()
                    .copied()
                    .eq(0..metadata.schema.schema().fields().len()) =>
            {
                if private && metadata.supports_metadata_count() {
                    BatchRead::PrivateComplete
                } else {
                    BatchRead::Complete
                }
            }
            Layout::File { .. } if private => BatchRead::PrivateRanges,
            Layout::File { .. } => BatchRead::Ranges,
        };
        Ok(Self {
            batch_read,
            decoder: Some(decoder),
            input,
            metadata,
            memory: memory.clone(),
            cancellation: cancellation.clone(),
            dictionary: 0,
            batch: 0,
            end_batch: None,
            position,
            _credit: credit,
        })
    }

    /// The shared region reader supplies the physical batch ordinal.
    /// Never seek through streams or bypass an IPC dictionary message.
    pub(super) fn select_batch(&mut self, index: usize) -> Result<()> {
        if !self.metadata.supports_metadata_count()
            || !matches!(&self.metadata.layout, Layout::File { batches, .. } if index < batches.len())
        {
            return Err(failed("IPC source cannot seek to this indexed batch"));
        }
        self.batch = index;
        self.end_batch = Some(index + 1);
        Ok(())
    }

    pub(super) const fn retains_ranges(&self) -> bool {
        matches!(self.batch_read, BatchRead::PrivateRanges)
    }

    /// The controlled decoder builds each decompressed buffer in a
    /// separately charged 64-byte-rounded allocation. A message alone,
    /// uncompressed frames and dictionaries cannot confer that permission.
    pub(super) fn next_physical(
        &mut self,
        memory: &LiveMemoryPool,
    ) -> Result<Option<(OwnedBatch, Option<ExactPayload>)>> {
        let Some((batch, decoded)) = self.next_frame(&mut Directory::Rows)? else {
            return Ok(None);
        };
        let proof = if decoded && self.memory.owns_same_pool(memory) {
            ExactPayload::for_batch(&batch, 64, memory::reservation_metadata() as u64)
        } else {
            None
        };
        Ok(Some((batch, proof)))
    }

    pub(super) fn next(&mut self) -> Result<Option<OwnedBatch>> {
        self.next_with_directory(&mut Directory::Rows)
    }

    fn next_with_directory(&mut self, directory: &mut Directory<'_>) -> Result<Option<OwnedBatch>> {
        Ok(self.next_frame(directory)?.map(|(batch, _)| batch))
    }

    fn next_frame(&mut self, directory: &mut Directory<'_>) -> Result<Option<(OwnedBatch, bool)>> {
        if self.decoder.is_none() || self.end_batch == Some(self.batch) {
            return Ok(None);
        }
        let output = self.read_next(directory);
        if !matches!(output, Ok(Some(_))) {
            self.decoder.take();
        }
        output
    }

    fn read_file_batch(
        &self,
        block: &Block,
        boundary: u64,
        directory: &mut Directory<'_>,
        ranges: &mut Option<MemoryLease>,
        decoded: &mut bool,
    ) -> Result<OwnedRecordBatch> {
        let decoder = self
            .decoder
            .as_ref()
            .ok_or_else(|| failed("IPC decoder owner missing"))?;
        let (start, length) = block_extent(block, boundary)?;
        if self.batch_read == BatchRead::Complete {
            let input = wire(&self.input, start, length, &self.memory)?;
            decoder.read_record_batch(block, &input)
        } else if self.batch_read == BatchRead::PrivateComplete {
            // Full-file projection still reads the entire block exactly once.
            // Let the same checked decoder expose each frame's ownership
            // before it can be consumed, even when the wire owner is shared.
            let size = usize::try_from(block.metaDataLength()).map_err(failed)?;
            let input = wire(&self.input, start, length, &self.memory)?;
            let metadata = input.slice_with_length(0, size);
            let body = input.slice(size);
            *decoded = true;
            decoder.read_record_batch_ranges(block, &metadata, |offset, bytes, framed| {
                let range = body.slice_with_length(offset, bytes);
                *decoded &= independently_decoded(&range, framed);
                Ok(range)
            })
        } else {
            let size = usize::try_from(block.metaDataLength()).map_err(failed)?;
            let metadata = wire(&self.input, start, size, &self.memory)?;
            if let Some(sizes) = directory.sizes() {
                let batch = decoder
                    .inspect_record_batch_directory(block, &metadata, sizes)
                    .map_err(source_error)?;
                if let Directory::Ranges {
                    sizes,
                    roots,
                    workspace,
                } = directory
                {
                    let extent = workspace::decoded_block(self, block, &metadata, sizes, roots)?;
                    **workspace = (**workspace).max(extent);
                }
                Ok(Some(batch))
            } else {
                let body = add(start, size as u64)?;
                decoder.read_record_batch_ranges(block, &metadata, |offset, bytes, framed| {
                    if self.batch_read == BatchRead::Directory {
                        return Err(memory::external(failed(
                            "empty IPC projection requested a body buffer",
                        )));
                    }
                    let start = add(body, offset as u64).map_err(memory::external)?;
                    // Compression framing can produce temporary wire inputs.
                    // Their credits must end with the individual buffers.
                    if let Some(credit) = ranges.as_mut().filter(|_| !framed) {
                        *decoded = false;
                        private_range(&self.input, start, bytes, credit).map_err(memory::external)
                    } else {
                        let input = wire(&self.input, start, bytes, &self.memory)
                            .map_err(memory::external)?;
                        // A -1 prefix passes a slice of the wire input through.
                        // Invalid framing is diagnosed by the ordinary decoder.
                        *decoded &= independently_decoded(&input, framed);
                        Ok(input)
                    }
                })
            }
        }
        .map_err(source_error)?
        .ok_or_else(|| failed("IPC record batch index contains a non-batch message"))
    }

    fn read_next(&mut self, directory: &mut Directory<'_>) -> Result<Option<(OwnedBatch, bool)>> {
        loop {
            self.cancellation.check()?;
            let mut ranges = self
                .retains_ranges()
                .then(|| self.memory.reserve(0))
                .transpose()?;
            let decoder = self
                .decoder
                .as_mut()
                .ok_or_else(|| failed("IPC decoder owner missing"))?;
            let mut decoded = false;
            let output = match &self.metadata.layout {
                Layout::File {
                    dictionaries,
                    batches,
                    boundary,
                } => {
                    if let Some(block) = dictionaries.get(self.dictionary) {
                        let (start, length) = block_extent(block, *boundary)?;
                        let input = wire(&self.input, start, length, &self.memory)?;
                        decoder
                            .read_dictionary(block, &input)
                            .map_err(source_error)?;
                        self.dictionary += 1;
                        continue;
                    }
                    let Some(block) = batches.get(self.batch) else {
                        return Ok(None);
                    };
                    decoded = ranges.is_some() && self.metadata.supports_metadata_count();
                    let output = self.read_file_batch(
                        block,
                        *boundary,
                        directory,
                        &mut ranges,
                        &mut decoded,
                    )?;
                    self.batch += 1;
                    output
                }
                Layout::Stream { .. } => {
                    let Some((start, length, body)) = header(&self.input, self.position)? else {
                        return Ok(None);
                    };
                    let metadata = wire(&self.input, start, length, &self.memory)?;
                    let message = arrow_ipc::root_as_message(&metadata).map_err(failed)?;
                    let length = usize::try_from(message.bodyLength()).map_err(failed)?;
                    let next = add(body, length as u64)?;
                    if next > self.input.len() {
                        return Err(failed("truncated IPC message body"));
                    }
                    let input = wire(&self.input, body, length, &self.memory)?;
                    match message.header_type() {
                        MessageHeader::DictionaryBatch => {
                            decoder
                                .read_dictionary_message(&message, &input)
                                .map_err(source_error)?;
                            self.position = next;
                            continue;
                        }
                        MessageHeader::RecordBatch => {
                            let output = decoder
                                .read_record_batch_message(&message, &input)
                                .map_err(source_error)?
                                .ok_or_else(|| failed("IPC stream batch message missing"))?;
                            self.position = next;
                            output
                        }
                        _ => return Err(failed("unexpected IPC stream message type")),
                    }
                }
            };
            self.cancellation.check()?;
            let (batch, owner) = output.into_parts();
            let owner: Arc<dyn Send + Sync> = match ranges {
                Some(credit) if credit.bytes() != 0 => Arc::new((owner, credit)),
                _ => owner,
            };
            return Ok(Some((OwnedBatch::with_owner(batch, owner), decoded)));
        }
    }
}

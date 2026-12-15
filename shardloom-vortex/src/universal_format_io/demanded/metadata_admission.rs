//! Connect provider footer parsing to the source's existing shared credit owner.

use super::{
    ArrowReaderMetadata, CancellationToken, LiveMemoryPool, MemoryLease, OwnedLocalRead, Result,
    failed,
};
use parquet::{errors::ParquetError, file::metadata::MetadataMemoryReservation};
use shardloom_core::ShardLoomError;
use std::sync::{Arc, Mutex};

/// The provider asks for the trailer and then the metadata range. Bound both
/// requests to the held file before any variable-sized allocation. Page/index
/// reads belong to the selected-chunk decoder.
struct Footer<'a> {
    input: &'a OwnedLocalRead,
    trailer: [u8; 8],
    start: u64,
}

impl parquet::file::reader::Length for Footer<'_> {
    fn len(&self) -> u64 {
        self.input.len()
    }
}

impl parquet::file::reader::ChunkReader for Footer<'_> {
    type T = std::io::Cursor<[u8; 8]>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        if start != self.input.len() - 8 {
            return Err(ParquetError::General(
                "unexpected Parquet trailer offset".into(),
            ));
        }
        Ok(std::io::Cursor::new(self.trailer))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<bytes::Bytes> {
        if start != self.start || length as u64 != self.input.len() - 8 - start {
            return Err(ParquetError::General(
                "unexpected Parquet metadata range".into(),
            ));
        }
        self.input
            .bytes(start, length)
            .map_err(|error| ParquetError::External(Box::new(error)))
    }
}

/// Direct field binding and explicit schema inspection impose an extra cap.
/// Preparation, name mapping and table reads use the action grant alone.
/// Both the wire bytes and the provider allocations stay charged in either case.
pub(in crate::universal_format_io) fn load(
    input: &OwnedLocalRead,
    footer_limit: Option<usize>,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<(ArrowReaderMetadata, MemoryLease)> {
    cancellation.check()?;
    if input.len() < 12 {
        return Err(failed("input is too short for its schema footer"));
    }
    let mut header = [0; 4];
    let mut trailer = [0; 8];
    input.read_exact_at(&mut header, 0)?;
    input.read_exact_at(&mut trailer, input.len() - 8)?;
    let tail = parquet::file::metadata::FooterTail::try_new(&trailer).map_err(source_error)?;
    let length = tail.metadata_length();
    if &header != b"PAR1"
        || tail.is_encrypted_footer()
        || length == 0
        || footer_limit.is_some_and(|cap| length > cap)
        || length as u64 > input.len() - 12
    {
        return Err(failed(
            "input schema footer is malformed or exceeds admission",
        ));
    }
    let reader = Footer {
        input,
        trailer,
        start: input.len() - 8 - length as u64,
    };
    let admission = Admission::new(memory, cancellation)?;
    let metadata = ArrowReaderMetadata::load(
        &reader,
        crate::universal_format_io::parquet_metadata_first_reader_options()
            .with_metadata_memory_reservation(admission.clone()),
    )
    .map_err(source_error)?;
    Ok((metadata, admission.finish()?))
}

#[derive(Debug)]
struct Admission {
    credit: Mutex<MemoryLease>,
    cancellation: CancellationToken,
}

impl Admission {
    fn new(memory: &LiveMemoryPool, cancellation: &CancellationToken) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            credit: Mutex::new(memory.reserve(0)?),
            cancellation: cancellation.clone(),
        }))
    }

    fn finish(self: Arc<Self>) -> Result<MemoryLease> {
        self.cancellation.check()?;
        let this = Arc::try_unwrap(self)
            .map_err(|_| failed("metadata parser retained its admission callback"))?;
        Ok(this
            .credit
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
    }
}

impl MetadataMemoryReservation for Admission {
    fn resize(&self, bytes: usize) -> parquet::errors::Result<()> {
        self.cancellation
            .check()
            .map_err(|error| ParquetError::External(Box::new(error)))?;
        let bytes =
            u64::try_from(bytes).map_err(|error| ParquetError::External(Box::new(error)))?;
        self.credit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .resize(bytes)
            .map_err(|error| ParquetError::External(Box::new(error)))
    }
}

pub(in super::super) fn source_error(error: ParquetError) -> ShardLoomError {
    match error {
        ParquetError::External(error) => match error.downcast::<ShardLoomError>() {
            Ok(error) => *error,
            Err(error) => failed(error),
        },
        error => failed(error),
    }
}

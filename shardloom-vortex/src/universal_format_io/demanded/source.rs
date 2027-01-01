//! Held file generations, ordered directory membership and optional full-byte
//! fingerprints. Metadata admission never decodes pages or writes preparation.

use super::{ArrowReaderMetadata, CancellationToken, OwnedLocalRead, Result, failed};
use crate::{source_identity::SourceIdentity, universal_format_io::local_dataset::LocalDataset};
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

#[path = "metadata_admission.rs"]
pub(super) mod metadata_admission;

#[derive(Clone, Copy)]
pub(super) struct PhysicalParquetFile<'a> {
    pub(super) identity: &'a Arc<SourceIdentity>,
    pub(super) metadata: &'a ArrowReaderMetadata,
    pub(super) encoded_metadata: Option<&'a ArrowReaderMetadata>,
    pub(super) partitions: &'a [(String, Option<String>)],
}

/// Coordinates justified by *all* the held physical owners. Independently
/// addressing a message does not imply that its decoded length is known.
/// Only the retained directory variants already own exact region extents.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RegionAccess {
    Sequential,
    /// A stream of records may supply verified offsets under a separate grant.
    Records,
    /// An index supplies addresses but no cumulative row positions.
    Indexed(usize),
    /// All region boundaries are held, independently of column access.
    Held,
}

impl RegionAccess {
    pub(super) fn held(self) -> bool {
        self == Self::Held
    }

    /// We never combine dissimilar providers into a single coordinate system.
    pub(super) fn common(self, other: Self) -> Self {
        if let (Self::Indexed(a), Self::Indexed(b)) = (self, other) {
            a.checked_add(b).map_or(Self::Sequential, Self::Indexed)
        } else if self == other {
            self
        } else {
            Self::Sequential
        }
    }
}

/// An independently readable column projection. Direct ordinals require
/// an unchanged query schema across the whole inventory. Aligned columns
/// still support key reads after resolving each file's name map.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ChunkProjection {
    Direct,
    Aligned,
}

/// A checked inventory of one local source and its file-level metadata.
/// Query demand and full preparation retain the same generations.
pub struct LocalColumnarSource {
    #[cfg(test)]
    pub(crate) contributions: Option<Arc<super::ContributionFixture>>,
    #[cfg(test)]
    pub(super) message_projection: Option<Arc<super::MessageProjection>>,
    pub(super) collection: LocalDataset,
    pub(super) invalidated: AtomicBool,
    pub(super) format: &'static str,
    pub(super) schema: arrow_schema::SchemaRef,
    pub(super) files: Vec<super::generic::File>,
    pub(super) schema_discovery_read_bytes: u64,
    pub(super) preparation_dictionary_status: Option<&'static str>,
    pub(super) table: Option<Arc<super::generic::Snapshot>>,
    pub(super) chunks: Option<ChunkProjection>,
    pub(super) regions: RegionAccess,
    pub(super) metadata_read_bytes: u64,
    pub(super) metadata_credit: MemoryLease,
    pub(super) row_groups_total: usize,
    pub(super) fingerprint_read_bytes: u64,
    pub(super) content_fingerprints: Vec<String>,
}

impl LocalColumnarSource {
    pub(super) fn schema(&self) -> arrow_schema::SchemaRef {
        Arc::clone(&self.schema)
    }

    pub(super) fn inventory(&self) -> impl Iterator<Item = (&Path, &Arc<SourceIdentity>)> {
        self.files
            .iter()
            .map(|file| (file.identity.path(), &file.identity))
    }

    /// Physical metadata stays available even for name alignment and virtual columns.
    pub(super) fn parquet_metadata(&self) -> impl Iterator<Item = &ArrowReaderMetadata> {
        self.files.iter().filter_map(|file| file.parquet.as_ref())
    }

    pub(super) fn direct_chunks(&self) -> bool {
        self.chunks == Some(ChunkProjection::Direct)
    }

    pub(super) fn projection_for<'a>(
        &self,
        file: &PhysicalParquetFile<'_>,
        requested: &'a [usize],
    ) -> std::borrow::Cow<'a, [usize]> {
        if self.direct_chunks() {
            std::borrow::Cow::Borrowed(requested)
        } else {
            std::borrow::Cow::Owned(super::generic::schema::local_projection(
                file.metadata.schema(),
                &self.schema,
                requested,
            ))
        }
    }

    pub(super) fn parquet_file(&self, file_index: usize) -> PhysicalParquetFile<'_> {
        let file = &self.files[file_index];
        PhysicalParquetFile {
            identity: &file.identity,
            metadata: file
                .parquet
                .as_ref()
                .expect("admitted Parquet file metadata"),
            encoded_metadata: file.encoded_parquet.as_ref(),
            partitions: &self.collection.files[file_index].partitions,
        }
    }

    pub(crate) fn validate_generation(&self) -> Result<()> {
        self.validate_generation_controlled(&CancellationToken::default())
    }

    pub(crate) fn validate_generation_controlled(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.check()?;
        if self.invalidated.load(Ordering::Acquire) {
            return Err(failed(
                "source inventory was invalidated; prepare the source again",
            ));
        }
        let result = (|| {
            for (_, identity) in self.inventory() {
                cancellation.check()?;
                identity.validate()?;
            }
            self.collection.validate(cancellation)?;
            if let Some(table) = &self.table {
                table.validate(cancellation)?;
            }
            cancellation.check()
        })();
        if result.is_err() && !cancellation.is_cancelled() {
            self.invalidated.store(true, Ordering::Release);
        }
        result
    }

    pub(crate) fn validate_destination(&self, path: &Path) -> Result<()> {
        use std::os::unix::fs::MetadataExt as _;
        self.validate_generation()?;
        self.collection.validate_destination(path)?;
        if let Some(table) = &self.table {
            table.validate_destination(path)?;
        }
        match std::fs::metadata(path) {
            Ok(target)
                if self.inventory().any(|(_, identity)| {
                    target.dev() == identity.generation.device
                        && target.ino() == identity.generation.inode
                }) =>
            {
                Err(failed("source and output must be different files"))
            }
            Ok(_) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(failed(error)),
        }
    }

    /// Bind file/directory metadata without decoding row pages or persisting a
    /// native copy. Directory membership follows shared preparation discovery.
    /// # Errors
    /// Rejects unsupported formats, empty/mixed-schema inventories, malformed
    /// metadata, source changes, cancellation and insufficient shared capacity.
    pub fn admit(
        path: &Path,
        format: &str,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Arc<Self>> {
        Self::admit_with_content_fingerprint(path, format, false, memory, cancellation)
    }

    /// Optionally fingerprint every source byte under the same memory owner.
    /// Fingerprinting does not decode/validate undemanded pages. Values use the
    /// existing local FNV-64 content-digest convention, not authentication.
    /// # Errors
    /// Propagates admission, read, cancellation and generation failures.
    pub fn admit_with_content_fingerprint(
        path: &Path,
        format: &str,
        fingerprint: bool,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Arc<Self>> {
        super::generic::admit(
            path,
            format,
            fingerprint,
            memory,
            cancellation,
            super::generic::Admission::Query,
        )
    }
}

/// Incremental form of the existing full-file identifier. Readers feeding it
/// must traverse the held bytes in order, before any decompression.
struct ContentFingerprint(u64);

impl ContentFingerprint {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325_u64)
    }

    fn update(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 ^= u64::from(byte);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }

    fn finish(&self) -> String {
        format!("fnv64:{:016x}", self.0)
    }
}

/// Only constructed for an explicitly requested digest. The decoder receives
/// Read alone, so it cannot rewind or skip ranges in the fingerprint stream.
struct DiscoveryReader {
    cursor: super::ColumnarCursor,
    hash: ContentFingerprint,
    complete: Arc<std::sync::OnceLock<String>>,
}

impl std::io::Read for DiscoveryReader {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let count = self.cursor.read(bytes)?;
        self.hash.update(&bytes[..count]);
        if self.cursor.position == self.cursor.input.len() {
            self.complete.get_or_init(|| self.hash.finish());
        }
        Ok(count)
    }
}

pub(super) fn discovery_reader(
    cursor: super::ColumnarCursor,
    fingerprint: bool,
) -> (
    Box<dyn std::io::Read + Send>,
    Option<Arc<std::sync::OnceLock<String>>>,
) {
    if !fingerprint {
        return (Box::new(cursor), None);
    }
    let complete = Arc::new(std::sync::OnceLock::new());
    let reader = DiscoveryReader {
        cursor,
        hash: ContentFingerprint::new(),
        complete: Arc::clone(&complete),
    };
    (Box::new(reader), Some(complete))
}

pub(super) fn content_fingerprint(reader: &OwnedLocalRead) -> Result<String> {
    let mut hash = ContentFingerprint::new();
    reader.visit_bytes(|bytes| hash.update(bytes))?;
    Ok(hash.finish())
}

//! Admit one ordered inventory. Only provider metadata and the requested
//! field mapping differ across formats and preparation modes.

use super::super::source::{ChunkProjection, RegionAccess};
use super::super::{OwnedLocalRead, Result, failed, ipc, orc, source};
use super::{
    File, LocalColumnarSource, TextFactory, add, bind_encoded_parquet_metadata, decoder, schema,
    schema_bytes, table,
};
use crate::universal_format_io::text_stream::{TextDiscovery, TextFraming, TextSource};
use crate::{source_identity::SourceIdentity, universal_format_io::local_dataset::LocalDataset};
use arrow_schema::SchemaRef;
use shardloom_exec::{
    compute_pool::CancellationToken,
    live_memory::{LiveMemoryPool, MemoryLease},
};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

type PathTextFactory<'a> =
    dyn Fn(&Path, &LiveMemoryPool, &CancellationToken) -> Result<Arc<TextSource>> + 'a;

#[derive(Clone, Copy)]
pub(in super::super) enum Admission<'a> {
    Query,
    Inspection,
    Preparation,
    Text(&'a TextFactory<'a>),
}

impl LocalColumnarSource {
    /// Bind a local table snapshot through its format-specific visibility rules.
    /// Declaration remains inert; this method is called under action admission.
    /// # Errors
    /// Rejects unsupported table states, changed inputs and insufficient grants.
    pub fn admit_table(
        path: &Path,
        format: &str,
        selection: &shardloom_core::input::LocalTableSelection,
        fingerprint: bool,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Arc<Self>> {
        let snapshot = table::Snapshot::admit(path, format, selection, memory, cancellation)?;
        let collection =
            LocalDataset::selected(&snapshot.root, snapshot.paths(), memory, cancellation)?;
        admit_collection(
            collection,
            "parquet",
            fingerprint,
            memory,
            cancellation,
            Admission::Query,
            Some(snapshot),
        )
    }

    /// Admit text through the existing adapter's schema/coercion provider.
    /// File generations and directory membership use the same source owner as
    /// binary formats. The factory must use the supplied pool and cancellation.
    /// # Errors
    /// Rejects unsupported formats, incompatible schemas, source changes and
    /// resource or adapter failures. This does not authorize metadata-only count.
    pub fn admit_text_with(
        path: &Path,
        format: &str,
        fingerprint: bool,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        factory: &PathTextFactory<'_>,
    ) -> Result<Arc<Self>> {
        admit(
            path,
            format,
            fingerprint,
            memory,
            cancellation,
            Admission::Text(&|input, pool, token| {
                Ok((factory(input.identity().path(), pool, token)?, None))
            }),
        )
    }

    /// Bind a text codec to the inventory's held descriptor. The same checked
    /// positional reader supplies the header and discovery under this grant.
    /// # Errors
    /// Rejects incompatible formats, changes of file or pool, and adapter errors.
    pub fn admit_text_discovery(
        path: &Path,
        format: &str,
        fingerprint: bool,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        factory: impl Fn(TextDiscovery) -> Result<Arc<TextSource>>,
    ) -> Result<Arc<Self>> {
        cancellation.check()?;
        let framing = TextFraming::for_format(format)?;
        admit(
            path,
            format,
            fingerprint,
            memory,
            cancellation,
            Admission::Text(&|input, pool, token| {
                let identity = input.identity();
                let (reader, digest) =
                    source::discovery_reader(super::cursor(input.clone()), fingerprint);
                let discovery = TextDiscovery::from_reader(
                    Arc::clone(identity),
                    Arc::clone(input.metrics()),
                    reader,
                    framing,
                    pool,
                    token,
                )?;
                let source = factory(discovery)?;
                if !Arc::ptr_eq(identity, &source.identity()) {
                    return Err(failed("text adapter replaced its admitted reader"));
                }
                let digest = digest
                    .map(|result| {
                        result
                            .get()
                            .cloned()
                            .ok_or_else(|| failed("incomplete text fingerprint"))
                    })
                    .transpose()?;
                Ok((source, digest))
            }),
        )
    }
}

pub(in super::super) fn admit(
    path: &Path,
    format: &str,
    fingerprint: bool,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
    admission: Admission<'_>,
) -> Result<Arc<LocalColumnarSource>> {
    cancellation.check()?;
    if matches!(admission, Admission::Inspection)
        && !matches!(format, "parquet" | "arrow-ipc" | "orc")
    {
        return Err(failed("source has no admitted metadata-only schema reader"));
    }
    let format = match (format, matches!(admission, Admission::Text(_))) {
        ("parquet", false) => "parquet",
        ("arrow-ipc" | "arrow_ipc" | "arrow" | "ipc" | "feather", false) => "arrow-ipc",
        ("orc", false) => "orc",
        ("avro", false) => "avro",
        ("csv", true) => "csv",
        ("tsv", true) => "tsv",
        ("json", true) => "json",
        ("jsonl" | "ndjson", true) => "jsonl",
        _ => return Err(failed("source has no admitted demand reader")),
    };
    let collection = LocalDataset::admit(path, format, memory, cancellation)?;
    admit_collection(
        collection,
        format,
        fingerprint,
        memory,
        cancellation,
        admission,
        None,
    )
}

#[allow(clippy::too_many_lines)]
fn admit_collection(
    collection: LocalDataset,
    format: &'static str,
    fingerprint: bool,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
    admission: Admission<'_>,
    table: Option<Arc<table::Snapshot>>,
) -> Result<Arc<LocalColumnarSource>> {
    let mut credit = memory.reserve(8192)?;
    let mut direct_chunks = matches!(admission, Admission::Query | Admission::Inspection)
        && format == "parquet"
        && table.is_none()
        && !collection.union_by_name;
    for collected in &collection.files {
        cancellation.check()?;
        direct_chunks &= collected.partitions.is_empty();
        let path_bytes = (collected.path.as_os_str().len() as u64)
            .checked_mul(8)
            .ok_or_else(|| failed("source inventory capacity overflow"))?;
        credit.resize(add(credit.bytes(), add(path_bytes, 8192)?)?)?;
    }
    let mut files = Vec::new();
    files
        .try_reserve_exact(collection.files.len())
        .map_err(failed)?;
    let mut schema: Option<SchemaRef> = table.as_ref().map(|table| Arc::clone(&table.schema));
    let mut metadata_read_bytes = table.as_ref().map_or(0, |table| table.metadata_bytes());
    let mut schema_discovery_read_bytes = 0_u64;
    let mut fingerprint_read_bytes = 0_u64;
    let mut content_fingerprints = Vec::new();
    if fingerprint {
        content_fingerprints
            .try_reserve_exact(collection.files.len())
            .map_err(failed)?;
    }
    let mut row_groups_total = 0_usize;
    let mut access: Option<RegionAccess> = None;
    let mut table_rows = 0_u64;
    for collected in &collection.files {
        cancellation.check()?;
        let identity = Arc::new(SourceIdentity::capture(&collected.path)?);
        let input = OwnedLocalRead::metadata(identity, memory, cancellation)?;
        let (mut file, discovery_fingerprint) = discover(
            format,
            admission,
            (direct_chunks || matches!(admission, Admission::Inspection))
                .then_some(crate::universal_format_io::metadata::MAX_FOOTER_BYTES),
            &input,
            memory,
            cancellation,
            &mut credit,
        )?;
        if let Some(text) = &file.text {
            schema_discovery_read_bytes = add(schema_discovery_read_bytes, text.discovery_bytes())?;
        }
        let (coordinates, regions) = if let Some(metadata) = &file.parquet {
            let count = metadata.metadata().num_row_groups();
            // Preparation chooses its final string representation after the
            // row count is known. Build only the view the consumer can use.
            if table.is_none() && matches!(admission, Admission::Query) {
                bind_encoded_parquet_metadata(&mut file, memory, cancellation, &mut credit)?;
            }
            (RegionAccess::Held, count)
        } else if let Some(metadata) = &file.orc {
            (RegionAccess::Held, metadata.stripe_metadatas().len())
        } else if let Some(n) = file.ipc.as_ref().and_then(|m| m.independent_batches()) {
            (RegionAccess::Indexed(n), 0)
        } else if file.avro.is_some()
            || file
                .text
                .as_ref()
                .is_some_and(|t| t.record_offsets().is_some())
        {
            (RegionAccess::Records, 0)
        } else {
            (RegionAccess::Sequential, 0)
        };
        access = Some(access.map_or(coordinates, |current| current.common(coordinates)));
        row_groups_total = row_groups_total
            .checked_add(regions)
            .ok_or_else(|| failed("source region count overflow"))?;
        // Direct Parquet borrows the provider schema already charged by
        // footer admission. The logical layouts below construct new fields.
        if direct_chunks {
            if schema
                .as_ref()
                .is_some_and(|first| first.fields() != file.schema.fields())
            {
                return Err(failed("source directory files have incompatible schemas"));
            }
            schema.get_or_insert_with(|| Arc::clone(&file.schema));
        } else {
            let bytes = schema_bytes(&file.schema, (memory, cancellation).into())?;
            credit.resize(add(
                credit.bytes(),
                bytes
                    // Original Avro/IPC schemas already retain provider credits;
                    // partition/merged copies still need native capacity.
                    .checked_mul(if matches!(format, "avro" | "arrow-ipc") {
                        2
                    } else {
                        3
                    })
                    .ok_or_else(|| failed("schema capacity overflow"))?,
            )?)?;
            if let Some(table) = &table {
                credit.resize(add(
                    credit.bytes(),
                    bytes
                        .checked_mul(4)
                        .ok_or_else(|| failed("table mapping capacity overflow"))?,
                )?)?;
                let metadata = file
                    .parquet
                    .as_ref()
                    .ok_or_else(|| failed("table file requires Parquet metadata"))?;
                let rows =
                    super::super::metadata_count::file_rows(metadata.metadata(), cancellation)?;
                file.table = Some(table::FileMapping::admit(
                    table,
                    files.len(),
                    &file.schema,
                    rows,
                    table_rows,
                )?);
                table_rows = add(table_rows, rows)?;
            } else {
                let discovered = schema::with_partitions(&file.schema, &collected.partitions)?;
                schema = Some(schema::merge(
                    schema.as_ref(),
                    &discovered,
                    collection.union_by_name,
                )?);
            }
        }
        // The text factory uses this same cursor for discovery. Its bytes
        // were charged to schema discovery above, before any fingerprint.
        if file.text.is_none() {
            metadata_read_bytes = add(
                metadata_read_bytes,
                input.metrics().bytes.load(Ordering::Relaxed),
            )?;
        }
        if let Some(digest) = discovery_fingerprint {
            content_fingerprints.push(digest);
        } else if fingerprint {
            content_fingerprints.push(source::content_fingerprint(&input)?);
            fingerprint_read_bytes = add(fingerprint_read_bytes, input.len())?;
        }
        file.identity.validate()?;
        files.push(file);
    }
    let source = Arc::new(LocalColumnarSource {
        #[cfg(test)]
        contributions: None,
        #[cfg(test)]
        message_projection: None,
        collection,
        invalidated: AtomicBool::new(false),
        chunks: if direct_chunks {
            Some(ChunkProjection::Direct)
        } else if table.is_none() && files.iter().all(|file| file.parquet.is_some()) {
            Some(ChunkProjection::Aligned)
        } else {
            None
        },
        regions: access.unwrap_or(RegionAccess::Sequential),
        format,
        schema: schema.ok_or_else(|| failed("source inventory is empty"))?,
        files,
        schema_discovery_read_bytes,
        preparation_dictionary_status: None,
        table,
        metadata_read_bytes,
        metadata_credit: credit,
        row_groups_total,
        fingerprint_read_bytes,
        content_fingerprints,
    });
    source.validate_generation_controlled(cancellation)?;
    Ok(source)
}

/// Admit only the format metadata here. Demand, identity, ordering, counters
/// and publication use the single inventory above.
fn discover(
    format: &str,
    admission: Admission<'_>,
    footer_limit: Option<usize>,
    input: &OwnedLocalRead,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
    credit: &mut MemoryLease,
) -> Result<(File, Option<String>)> {
    let mut discovery_fingerprint = None;
    let mut identity = Arc::clone(input.identity());
    let mut text = None;
    let mut ipc = None;
    let mut parquet = None;
    let mut orc = None;
    let mut avro = None;
    let schema = if let Admission::Text(factory) = admission {
        let (adapter, digest) = factory(input, memory, cancellation)?;
        discovery_fingerprint = digest;
        if !adapter.is_owned_by(memory) {
            return Err(failed("text source belongs to a different memory owner"));
        }
        let held = adapter.identity();
        if !held.same_generation(&identity) {
            return Err(failed(
                "text adapter returned a different source generation",
            ));
        }
        identity.validate()?;
        // The adapter and the inventory retain the same checked descriptor.
        identity = held;
        let schema = adapter.schema();
        text = Some(adapter);
        schema
    } else {
        match format {
            "parquet" => {
                let (metadata, mut held) =
                    source::metadata_admission::load(input, footer_limit, memory, cancellation)?;
                let schema = Arc::clone(metadata.schema());
                if matches!(admission, Admission::Inspection) {
                    retain_schema(&schema, credit, memory, cancellation)?;
                } else {
                    credit.absorb(&mut held)?;
                    parquet = Some(metadata);
                }
                schema
            }
            "arrow-ipc" if matches!(admission, Admission::Inspection) => {
                let held = ipc::file_schema(input, memory, cancellation)?;
                retain_schema(held.schema(), credit, memory, cancellation)?;
                Arc::clone(held.schema())
            }
            "arrow-ipc" => {
                let metadata = ipc::discover(input, memory, cancellation)?;
                let schema = Arc::clone(metadata.schema.schema());
                ipc = Some(metadata);
                schema
            }
            "orc" => {
                let _workspace = memory.reserve(metadata_workspace(input)?)?;
                let (metadata, mut held) = orc::admit(input.clone(), memory, cancellation)?;
                let schema = orc_rust::ArrowReaderBuilder::new_with_metadata(
                    input.clone(),
                    Arc::clone(&metadata),
                )
                .schema();
                if matches!(admission, Admission::Inspection) {
                    retain_schema(&schema, credit, memory, cancellation)?;
                } else {
                    credit.absorb(&mut held)?;
                    orc = Some(metadata);
                }
                schema
            }
            "avro" => {
                let (schema, metadata) = decoder::avro_schema(input.clone(), memory, cancellation)?;
                avro = Some(metadata);
                schema
            }
            _ => return Err(failed("missing native source adapter")),
        }
    };
    Ok((
        File {
            identity,
            schema,
            text,
            ipc,
            parquet,
            orc,
            encoded_parquet: None,
            avro,
            table: None,
        },
        discovery_fingerprint,
    ))
}

/// Exchange the temporary provider reservation for just the retained
/// field structure before the footer, stripe plan or IPC message drops.
fn retain_schema(
    schema: &SchemaRef,
    credit: &mut MemoryLease,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<()> {
    let bytes = schema_bytes(schema, (memory, cancellation).into())?;
    credit.resize(add(credit.bytes(), bytes)?)
}

fn metadata_workspace(input: &OwnedLocalRead) -> Result<u64> {
    input
        .len()
        .min(64 << 10)
        .checked_mul(32)
        .and_then(|n| n.checked_add(8192))
        .ok_or_else(|| failed("source metadata workspace overflow"))
}

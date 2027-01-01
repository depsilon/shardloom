//! Explicit full-source preparation reuses the same held format readers and
//! schema alignment. It has no query demand or partial-source cache semantics.

use super::{
    LocalColumnarSource, LocalReadMetrics, PreparedColumnarSource, Result, failed, generic,
};
use crate::universal_format_io::owned_batch::{
    ArrowReader, BatchResult, OwnedBatchReader, SchemaReader,
};
use crate::universal_format_io::{
    FlatColumnarStreamSourcePlan, FlatLocalColumnarStreamSource, IngestColumnarStreamSource,
    first_batch_profile::FirstBatchProfile, flat_columnar_stream_source_from_reader,
};
use arrow_schema::{ArrowError, SchemaRef};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
use std::{path::Path, sync::Arc};

#[cfg(feature = "vortex-write")]
#[path = "complete_parquet.rs"]
mod parquet;

/// A bound provider can annotate its physical extents even when the grant
/// admits only one continuation. The engine selects concurrency before the
/// provider constructs any tasks or starts the cursor.
type RegionProducer = fn(
    FlatLocalColumnarStreamSource,
    CompleteReader,
    Option<usize>,
) -> Result<IngestColumnarStreamSource>;

struct Preparation {
    regions: Option<RegionProducer>,
    // A private decoder with a bulk continuation accepts the full native
    // writer's product policy, including the established large-input limit.
    bulk: Option<fn(Option<usize>) -> usize>,
    profile_first_frame: bool,
}

impl Preparation {
    fn bind(source: &LocalColumnarSource) -> Self {
        let mut access = Self {
            regions: None,
            bulk: None,
            profile_first_frame: false,
        };
        if let Some(file) = source.files.first() {
            file.bind_preparation(source, &mut access);
        }
        access
    }
}

impl generic::File {
    fn bind_preparation(&self, source: &LocalColumnarSource, access: &mut Preparation) {
        if self.parquet.is_some() {
            parquet::bind(source, access);
        }
        access.profile_first_frame = self.profile_on_first_frame();
    }

    fn held_profile(&self, schema: &arrow_schema::Schema) -> Option<FirstBatchProfile> {
        if let Some(metadata) = &self.parquet {
            Some(FirstBatchProfile::from_parquet_metadata(
                schema,
                Some(metadata.metadata().as_ref()),
            ))
        } else {
            self.text.as_ref()?.first_batch_profile().cloned()
        }
    }
}

impl LocalColumnarSource {
    /// Check source aliases and collection membership before staging an output.
    /// # Errors
    /// Rejects changed inputs and destinations that would change the source.
    pub fn validate_output_destination(&self, path: &Path) -> Result<()> {
        self.validate_destination(path)
    }

    /// Admit binary files/collections for complete native preparation. This
    /// deliberately reads every source row; it does not select query regions.
    /// Text codecs bind to the held inventory with `Self::admit_text_discovery`.
    /// # Errors
    /// Rejects malformed input, unsupported formats, changes and denied credit.
    pub fn admit_complete(
        path: &Path,
        format: &str,
        fingerprint: bool,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Arc<Self>> {
        let source = generic::admit(
            path,
            format,
            fingerprint,
            memory,
            cancellation,
            generic::Admission::Preparation,
        )?;
        generic::preparation_layout(source, memory, cancellation)
    }

    /// Physical bytes in the held selected file inventory, before decoding.
    /// # Errors
    /// Rejects an overflowing aggregate source size.
    pub fn source_byte_size(&self) -> Result<u64> {
        self.inventory().try_fold(0_u64, |sum, (_, identity)| {
            sum.checked_add(identity.generation.len)
                .ok_or_else(|| failed("source size overflow"))
        })
    }

    /// Ordered complete-file digests computed only when explicitly requested.
    #[must_use]
    pub fn content_fingerprints(&self) -> &[String] {
        &self.content_fingerprints
    }

    /// Stream all admitted fields/rows to the explicit ingestion boundary.
    /// This remains validated-copy ingress. Publication must also carry the
    /// preparation binding so collection membership is checked at commit.
    /// This ordinary Arrow export retains buffer owners but cannot attach an
    /// independent metadata owner to a bufferless `RecordBatch`. For native
    /// ingestion, use `complete_ingest_stream` with the writer feature enabled.
    /// # Errors
    /// Rejects a different resource owner or a source admitted for selected
    /// chunks only; data, row-budget, cancellation and generation errors remain
    /// errors in the resulting reader, never a successful truncated source.
    pub fn complete_stream(
        self: &Arc<Self>,
        max_rows: Option<usize>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<FlatLocalColumnarStreamSource> {
        let (mut source, reader) = self.complete_source(max_rows, memory, cancellation, None)?;
        // Explicit public Arrow export; native ingest uses the owned path below.
        source.reader = Box::new(ArrowReader(Box::new(reader)));
        Ok(source)
    }

    /// Stream complete input to the native writer while retaining schema and
    /// structural owners with each queued batch, including bufferless arrays.
    /// Only private allocations with a verified owner can move across this
    /// boundary. The ordinary validated copy is always available.
    /// # Errors
    /// Returns the same source, resource, cancellation and row-budget errors as
    /// [`Self::complete_stream`].
    #[cfg(feature = "vortex-write")]
    pub fn complete_ingest_stream(
        self: &Arc<Self>,
        max_rows: Option<usize>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<IngestColumnarStreamSource> {
        self.complete_ingest_stream_with_parallelism(max_rows, 1, memory, cancellation)
    }

    /// Stream complete input with eligible ordered source tasks on the existing
    /// shared ingest runtime. The caller's CPU and memory ceilings also cover
    /// conversion and writing; this does not allocate an independent grant.
    /// Other formats retain their complete sequential provider continuation.
    /// # Errors
    /// Returns complete-source admission errors and rejects zero parallelism or
    /// an indivisible source workspace that does not fit the shared pool.
    #[cfg(feature = "vortex-write")]
    pub fn complete_ingest_stream_with_parallelism(
        self: &Arc<Self>,
        max_rows: Option<usize>,
        requested_max_parallelism: usize,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<IngestColumnarStreamSource> {
        if requested_max_parallelism == 0 {
            return Err(failed("max_parallelism must be positive"));
        }
        let binding = Preparation::bind(self);
        let (mut source, reader) =
            self.complete_source(max_rows, memory, cancellation, Some(&binding))?;
        if let Some(produce) = binding.regions {
            let grant = (requested_max_parallelism > 1
                && reader.prepared.evidence().independent_regions().is_some())
            .then_some(requested_max_parallelism);
            return produce(source, reader, grant);
        }
        let reader: Box<dyn OwnedBatchReader> =
            if binding.profile_first_frame && source.first_batch_profile.is_none() {
                let mut peeked = PeekedOwnedBatchReader::new(Box::new(reader));
                source.first_batch_profile = peeked.take_profile();
                Box::new(peeked)
            } else {
                Box::new(reader)
            };
        Ok(IngestColumnarStreamSource::from_owned(
            source, reader, memory,
        ))
    }

    fn complete_source(
        self: &Arc<Self>,
        max_rows: Option<usize>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        preparation: Option<&Preparation>,
    ) -> Result<(FlatLocalColumnarStreamSource, CompleteReader)> {
        cancellation.check()?;
        if !memory.owns(&self.metadata_credit) || self.direct_chunks() {
            return Err(failed(
                "complete stream requires its own full-source admission and memory owner",
            ));
        }
        self.validate_generation_controlled(cancellation)?;
        let row_count_hint = self.row_count_hint(cancellation)?;
        if max_rows
            .zip(row_count_hint)
            .is_some_and(|(limit, rows)| rows > limit)
        {
            return Err(failed("complete source exceeds its declared row budget"));
        }
        let schema = self.schema();
        // Vec growth can retain up to twice the selected region count. Charge
        // that actual index shape, not a full decoder workspace per row group.
        let groups_bytes = (self.row_groups_total as u64)
            .checked_mul(2 * std::mem::size_of::<super::SourceGroup>() as u64)
            .ok_or_else(|| failed("complete source group capacity overflow"))?;
        let metadata = memory.reserve(
            (schema.fields().len() as u64)
                .checked_mul(8192)
                .and_then(|bytes| bytes.checked_add(groups_bytes))
                .and_then(|bytes| bytes.checked_add(8192))
                .ok_or_else(|| failed("complete source metadata capacity overflow"))?,
        )?;
        let header = schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        let prepared = Arc::new(PreparedColumnarSource {
            source: Arc::clone(self),
            projection: (0..header.len()).collect(),
            row_groups: self.prepare_row_groups(None, &[], &[], cancellation)?,
            indexed_file_batches: None,
            scope: crate::universal_format_io::demanded::evidence::Scope::Scan,
            max_rows: None,
            metadata,
            region_selection: None,
            prefer_dictionary_on_miss: false,
        });
        let ceiling = preparation
            .and_then(|bound| bound.bulk)
            .map_or(super::batch_work::MAX_ROWS, |bulk| bulk(row_count_hint));
        let stream_plan = complete_stream_plan(self, ceiling);
        let batch_rows = stream_plan.stream_batch_size;
        let reader = CompleteReader {
            prepared,
            reader: Some(if preparation.is_some() {
                generic::Reader::for_preparation(0..usize::MAX, batch_rows)
            } else {
                generic::Reader::new()
            }),
            schema: Arc::clone(&schema),
            metrics: Arc::new(LocalReadMetrics::default()),
            memory: memory.clone(),
            cancellation: cancellation.clone(),
            rows: 0,
            max_rows,
        };
        let mut source = flat_columnar_stream_source_from_reader(
            schema.as_ref(),
            header.clone(),
            header.clone(),
            header,
            row_count_hint,
            &stream_plan,
            Box::new(SchemaReader(Arc::clone(&schema))),
        );
        source.source_identities = self
            .inventory()
            .map(|(_, identity)| Arc::clone(identity))
            .collect();
        if let Some(identity) = self.collection.manifest_identity() {
            source.source_identities.push(identity);
        }
        let discovery = self.schema_discovery_read_bytes;
        let shared_policy = format!(
            "complete_local_dataset_incremental_record_batch_stream_batch_size_{batch_rows};schema_discovery_read_bytes={discovery};no_partial_source_reuse"
        );
        source.source_stream_policy = if self.files.first().is_some_and(|file| file.text.is_some())
        {
            source.source_stream_unit_hint_kind = "width_bounded_text_record_batches".into();
            // Preserve text-source evidence; the generic constructor's binary
            // adapter annotation does not describe these typed text builders.
            source.source_dictionary_preservation_status =
                "text_typed_builders_no_source_dictionary".into();
            format!(
                "incremental_{}_schema_discovery_replay;record_batch_stream_batch_size_8192;single_record_and_credited_batch;{shared_policy}",
                self.format,
            )
        } else {
            shared_policy
        };
        source.first_batch_profile = self
            .files
            .first()
            .and_then(|file| file.held_profile(schema.as_ref()));
        source.ingest_executor_kind = "sequential_generation_held_local_dataset".into();
        Ok((source, reader))
    }
}

fn complete_stream_plan(
    source: &LocalColumnarSource,
    ceiling: usize,
) -> FlatColumnarStreamSourcePlan {
    // A native bulk writer retains one layout subtree per source batch.
    // Reuse its established product ceiling; the shared decoder still selects
    // actual batches from current headroom and observed costs. Ordinary queries
    // and public Arrow export retain their existing small ceiling.
    FlatColumnarStreamSourcePlan::product_batches(
        ceiling,
        None,
        "complete_local_dataset_batches_unknown_before_read",
        source
            .preparation_dictionary_status
            .unwrap_or("provider_dictionary_layout_preserved_when_admitted"),
    )
}

struct CompleteReader {
    prepared: Arc<PreparedColumnarSource>,
    reader: Option<generic::Reader>,
    schema: SchemaRef,
    metrics: Arc<LocalReadMetrics>,
    memory: LiveMemoryPool,
    cancellation: CancellationToken,
    rows: usize,
    max_rows: Option<usize>,
}

impl Iterator for CompleteReader {
    type Item = BatchResult;
    fn next(&mut self) -> Option<Self::Item> {
        let reader = self.reader.as_mut()?;
        let result = reader
            .next_preparation(
                &self.prepared,
                &self.metrics,
                &self.memory,
                &self.cancellation,
            )
            .and_then(|item| {
                if let Some((batch, _)) = item {
                    self.rows = self
                        .rows
                        .checked_add(batch.num_rows())
                        .ok_or_else(|| failed("complete source row count overflow"))?;
                    if self.max_rows.is_some_and(|max| self.rows > max) {
                        return Err(failed("complete source exceeds its declared row budget"));
                    }
                    Ok(Some(batch))
                } else {
                    Ok(None)
                }
            });
        match result {
            Ok(Some(batch)) => Some(Ok(batch)),
            Ok(None) => {
                self.reader.take();
                None
            }
            Err(error) => {
                self.reader.take();
                Some(Err(ArrowError::ExternalError(Box::new(error))))
            }
        }
    }
}

struct PeekedOwnedBatchReader {
    schema: SchemaRef,
    first: Option<BatchResult>,
    first_profile: Option<FirstBatchProfile>,
    inner: Box<dyn OwnedBatchReader + Send>,
}

impl PeekedOwnedBatchReader {
    fn new(mut inner: Box<dyn OwnedBatchReader + Send>) -> Self {
        let schema = inner.schema();
        let first = inner.next();
        let first_profile = match &first {
            Some(Ok(batch)) => Some(FirstBatchProfile::from_record_batch(batch)),
            _ => None,
        };
        Self {
            schema,
            first,
            first_profile,
            inner,
        }
    }

    fn take_profile(&mut self) -> Option<FirstBatchProfile> {
        self.first_profile.take()
    }
}

impl Iterator for PeekedOwnedBatchReader {
    type Item = BatchResult;

    fn next(&mut self) -> Option<Self::Item> {
        self.first.take().or_else(|| self.inner.next())
    }
}

impl OwnedBatchReader for PeekedOwnedBatchReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl OwnedBatchReader for CompleteReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

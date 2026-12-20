//! Incremental text framing, exact schema discovery, and generation-held replay.
//!
//! Syntax and coercion remain the caller's existing adapter. Discovery retains
//! one record or a credited window of complete declared rows. Declared sources
//! may lend optional, bounded column pages to their first held reader.
//! A schema-free document is scanned twice; the first pass is reported explicitly.

use super::owned_batch::{BatchResult, OwnedBatch};
use super::{Field, RecordBatch, ScalarValue, Schema, SchemaRef, TextRecordBatchBuilder};
use crate::source_identity::SourceIdentity;
use arrow_array::{ArrayRef, RecordBatchReader, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_schema::{ArrowError, DataType};
use shardloom_core::{Result, ShardLoomError};
use shardloom_exec::{
    adaptive_work::{AdaptiveWorkReport, AdaptiveWorkSizer, WorkCost, WorkLimits, WorkShape},
    compute_pool::CancellationToken,
    live_memory::{Budgeted, LiveMemoryPool, MemoryLease},
};
use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read},
    path::Path,
    sync::{Arc, atomic::Ordering},
};

#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
mod declared;
mod discovery;
#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
mod positions;
#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
mod projection;
mod record;
const BATCH_BYTES: usize = 1 << 20;
pub use discovery::TextObservation;
pub use record::resolve_record_fields;

/// Framing only; record syntax is validated by the supplied text adapter.
#[derive(Clone, Copy, Debug)]
pub enum TextFraming {
    JsonDocument,
    JsonLines,
    Csv,
}

impl TextFraming {
    /// Select record boundaries at the format edge for query and preparation.
    /// # Errors
    /// Other formats do not use the incremental text reader.
    pub fn for_format(format: &str) -> Result<Self> {
        match format {
            "csv" | "tsv" => Ok(Self::Csv),
            "json" => Ok(Self::JsonDocument),
            "jsonl" | "ndjson" => Ok(Self::JsonLines),
            _ => Err(failed("text source format has no incremental adapter")),
        }
    }
}

/// The decoder must preserve the adapter's existing duplicate/coercion rules.
pub type TextRecordDecoder = Arc<dyn Fn(&str) -> Result<Vec<(String, ScalarValue)>> + Send + Sync>;

/// Optional projection-aware record decoder that skips parsing unprojected
/// fields while still validating record framing and complete field widths.
pub type TextProjectedDecoder =
    Arc<dyn Fn(&str, &[usize]) -> Result<Vec<(String, ScalarValue)>> + Send + Sync>;

/// The selection and operation that own this one replay. The names borrow
/// the reader's existing binding, including columns needed only by a predicate.
pub struct TextReplay<'a> {
    /// Complete schema discovered at the held generation.
    pub source_schema: &'a Schema,
    /// Selected source positions in output order.
    pub indices: &'a [usize],
    /// Output slots in source order for a reordered delimited projection.
    pub source_order: Option<&'a [usize]>,
    /// Cancellation belongs to the current reader, even on a reused source.
    pub cancellation: &'a CancellationToken,
    ordinals: &'a HashMap<String, usize>,
    positions: &'a [ReplayField],
}

impl TextReplay<'_> {
    /// Whether the bound consumer uses this name. A decoder must still
    /// surface unexpected names to the reader for generation validation.
    #[must_use]
    pub fn requests(&self, name: &str) -> bool {
        self.ordinals
            .get(name)
            .is_some_and(|&ordinal| self.positions[ordinal].output.is_some())
    }
}

/// Decode one validated record with the reader's binding and cancellation.
pub type TextReplayDecoder =
    Arc<dyn Fn(&str, TextReplay<'_>) -> Result<Vec<(String, ScalarValue)>> + Send + Sync>;

/// Optional adapter conversion of a winning field. Both admission and replay
/// run this after full record parsing and duplicate resolution, before any
/// observation, promotion or construction of output values.
pub type TextFieldCoercion = Arc<dyn Fn(&str, ScalarValue) -> Result<ScalarValue> + Send + Sync>;

/// The syntax and declared codecs for one file. A projected decoder, when
/// supplied, still validates the complete record. Field order, duplicate
/// resolution and generation checks always belong to the text reader.
pub struct TextRecordAdapter {
    pub discover: TextRecordDecoder,
    pub replay: Option<TextReplayDecoder>,
    pub coerce_field: Option<TextFieldCoercion>,
}

/// A fixed header already defines every input position. Discovery returns all
/// cells in header order. Replay returns only requested cells in output order.
/// Both calls validate record syntax and width, including discarded fields.
pub type TextPositionalDecoder = Arc<
    dyn Fn(&str, Option<TextReplay<'_>>, &CancellationToken) -> Result<Vec<ScalarValue>>
        + Send
        + Sync,
>;

/// Verify the unsampled rows without materializing a vector of field values.
pub type TextPositionalObserver =
    Arc<dyn Fn(&str, &mut TextObservation<'_>, &CancellationToken) -> Result<()> + Send + Sync>;

/// How the input syntax identifies fields. The stream owns discovery,
/// projection, cancellation and batch construction for both forms.
pub enum TextRecords {
    Named(TextRecordAdapter),
    Positional(TextPositionalDecoder),
}

impl From<TextRecordAdapter> for TextRecords {
    fn from(adapter: TextRecordAdapter) -> Self {
        Self::Named(adapter)
    }
}

enum ReplayDecoder {
    Named(TextReplayDecoder),
    Positional(TextPositionalDecoder),
}

/// Existing adapter inference/coercion rules, kept outside source ownership.
#[derive(Clone, Copy)]
pub struct TextTypePolicy {
    pub merge: fn(&DataType, &DataType) -> Result<DataType>,
    pub coerce: fn(ScalarValue, &DataType, &str) -> Result<ScalarValue>,
}

pub use crate::source_identity::LocalReadMetrics as TextReadMetrics;

/// Read one framed header under the same resource and generation checks.
/// The count includes actual buffer reads, which may include source read-ahead.
/// # Errors
/// Rejects absent/malformed headers, cancellation, changes and denied memory.
pub fn read_header(
    path: &Path,
    framing: TextFraming,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<(Budgeted<Vec<u8>>, u64)> {
    let mut input = TextDiscovery::open(path, framing, memory, cancellation)?;
    let header = input.header()?;
    Ok((header, input.metrics.bytes.load(Ordering::Relaxed)))
}

/// A single admitted cursor for header parsing and complete discovery. In
/// particular, compressed members and bytes buffered past a header are not
/// read twice. Replay still opens a fresh cursor on this exact generation.
pub struct TextDiscovery {
    identity: Arc<SourceIdentity>,
    metrics: Arc<TextReadMetrics>,
    reader: Frames,
    skip_first: bool,
    observer: Option<TextPositionalObserver>,
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    hint: Option<projection::Hint>,
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    workers: Option<crate::resident_session::ResidentVortexSession>,
}

impl TextDiscovery {
    /// Open one generation for schema discovery under the caller's grant.
    /// # Errors
    /// Returns cancellation, memory, codec or file errors before admission.
    pub fn open(
        path: &Path,
        framing: TextFraming,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        cancellation.check()?;
        let identity = Arc::new(SourceIdentity::capture(path)?);
        let metrics = Arc::new(TextReadMetrics::default());
        let reader = Frames::new(
            Arc::clone(&identity),
            framing,
            false,
            memory,
            cancellation,
            Arc::clone(&metrics),
        )?;
        Ok(Self::new(identity, metrics, reader))
    }

    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub(super) fn from_reader(
        identity: Arc<SourceIdentity>,
        metrics: Arc<TextReadMetrics>,
        reader: Box<dyn Read + Send>,
        framing: TextFraming,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        let frames = Frames::from_reader(
            identity.path(),
            reader,
            framing,
            false,
            memory,
            cancellation,
        )?;
        Ok(Self::new(identity, metrics, frames))
    }

    fn new(identity: Arc<SourceIdentity>, metrics: Arc<TextReadMetrics>, reader: Frames) -> Self {
        Self {
            identity,
            metrics,
            reader,
            skip_first: false,
            observer: None,
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            hint: None,
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            workers: None,
        }
    }

    /// Bind a field observation callback for positional rows after
    /// the profile sample. Without one, the decoder supplies every field.
    #[must_use]
    pub fn with_positional_observer(mut self, observer: TextPositionalObserver) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Consume the header once, retaining read-ahead and codec state.
    /// # Errors
    /// Rejects repeated or absent headers, malformed records, or a changed source.
    pub fn header(&mut self) -> Result<Budgeted<Vec<u8>>> {
        if self.skip_first {
            return Err(failed("text header already consumed"));
        }
        let record = self
            .reader
            .next_record()?
            .ok_or_else(|| failed("text source has no header"))?;
        self.identity.validate()?;
        self.skip_first = true;
        Ok(Budgeted::new(record.bytes, record.credit))
    }

    fn validate_adapter(&self, adapter: &TextRecords, seed_columns: &[String]) -> Result<()> {
        match adapter {
            TextRecords::Positional(_) if seed_columns.is_empty() => {
                Err(failed("positional text records require a header"))
            }
            TextRecords::Named(_) if self.observer.is_some() => Err(failed(
                "positional text observation requires a positional decoder",
            )),
            _ => Ok(()),
        }
    }

    /// Finish discovery after the adapter binds names and its scalar codecs.
    /// # Errors
    /// Propagates syntax, schema, resource, cancellation and generation errors.
    pub fn admit(
        self,
        adapter: TextRecords,
        declared: Option<&Schema>,
        max_rows: Option<usize>,
        seed_columns: &[String],
        type_policy: Option<TextTypePolicy>,
    ) -> Result<Arc<TextSource>> {
        self.validate_adapter(&adapter, seed_columns)?;
        let Self {
            identity,
            metrics,
            mut reader,
            skip_first,
            observer,
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            hint,
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            workers,
        } = self;
        let framing = reader.framing;
        let token = reader.cancellation.clone();
        let cancellation = &token;
        let memory = reader.memory.clone();
        cancellation.check()?;
        identity.validate()?;
        let metadata = memory.reserve(8192)?;
        let record_expansion = record_expansion(declared);
        let mut discovery = discovery::Discovery::new(declared, seed_columns, metadata)?;
        #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
        let directory = positions::Directory::for_discovery(
            &reader,
            &adapter,
            max_rows,
            identity.generation.len,
        )?;
        #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
        let capture = directory
            .as_ref()
            .and_then(|_| projection::Capture::start(hint?, declared?, seed_columns));
        let mut records = DiscoveryRows {
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            directory,
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            workers,
            adapter: &adapter,
            observer: observer.as_ref(),
            type_policy,
            max_rows,
            seed_columns,
            profile: super::first_batch_profile::DynamicFirstBatchProfileBuilder::new(),
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            capture,
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            prefix: None,
        };
        let (rows, largest_record_bytes) = records.read(
            &mut discovery,
            &mut reader,
            record_expansion,
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            &metrics,
        )?;
        let profile = records.profile;
        #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
        let coverage = records
            .capture
            .and_then(|active| active.finish(rows, identity.generation.len))
            .or(records.prefix);
        #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
        let directory = records.directory.and_then(|index| index.finish(rows));
        let (decoder, coerce_field) = adapter.into_replay();
        let discovery::Discovered {
            schema,
            ordinals,
            metadata,
        } = discovery.finish(rows)?;
        let first_batch_profile = (rows > 0).then(|| profile.finish(schema.as_ref()));
        identity.validate()?;
        cancellation.check()?;
        Ok(Arc::new(TextSource {
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            coverage,
            identity,
            schema,
            ordinals,
            decoder,
            coerce_field,
            framing,
            skip_first,
            max_rows,
            rows,
            largest_record_bytes,
            record_expansion,
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            directory,
            discovery_bytes: metrics.bytes.load(Ordering::Relaxed),
            type_policy,
            metadata,
            first_batch_profile,
        }))
    }
}

struct DiscoveryRows<'a> {
    adapter: &'a TextRecords,
    observer: Option<&'a TextPositionalObserver>,
    type_policy: Option<TextTypePolicy>,
    max_rows: Option<usize>,
    seed_columns: &'a [String],
    profile: super::first_batch_profile::DynamicFirstBatchProfileBuilder,
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    capture: Option<projection::Capture>,
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    prefix: Option<projection::Coverage>,
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    directory: Option<positions::Directory>,
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    workers: Option<crate::resident_session::ResidentVortexSession>,
}

impl DiscoveryRows<'_> {
    fn read(
        &mut self,
        discovery: &mut discovery::Discovery<'_>,
        reader: &mut Frames,
        record_expansion: u64,
        #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
        metrics: &TextReadMetrics,
    ) -> Result<(usize, usize)> {
        let mut rows = 0_usize;
        let mut largest_record_bytes = 0;
        let mut record = reader.new_record()?;
        while reader.next_into(&mut record)? {
            reader.cancellation.check()?;
            let bytes = reader.bytes(&record);
            largest_record_bytes = largest_record_bytes.max(bytes.len());
            let scratch = reader
                .memory
                .reserve(record_charge(bytes.len(), record_expansion)?)?;
            let raw = std::str::from_utf8(bytes).map_err(failed)?;
            let next = rows
                .checked_add(1)
                .ok_or_else(|| failed("text row count overflow"))?;
            self.observe(discovery, raw, next, &reader.cancellation)?;
            rows = next;
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            self.complete_row(rows, reader, metrics)?;
            drop(scratch);
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            if rows == positions::INITIAL_ROWS
                && let Some(session) = self.workers.take()
                && let Some(index) = &mut self.directory
                && let Some(observe) = self.observer
                && let Some(width) = discovery.declared_width()
            {
                declared::Window {
                    reader,
                    record: &mut record,
                    metrics,
                    index,
                    observe,
                    discovery,
                    capture: &mut self.capture,
                    prefix: &mut self.prefix,
                    rows: &mut rows,
                    largest: &mut largest_record_bytes,
                    width,
                    expansion: record_expansion,
                }
                .run(&session)?;
            }
        }
        Ok((rows, largest_record_bytes))
    }

    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    fn complete_row(
        &mut self,
        rows: usize,
        reader: &mut Frames,
        metrics: &TextReadMetrics,
    ) -> Result<()> {
        if let Some(active) = &mut self.capture
            && active.append(rows, reader, metrics).is_none()
        {
            // Discard the open page and stop requesting cells. Complete
            // pages are still private until discovery and validation finish.
            self.prefix = self.capture.take().and_then(projection::Capture::completed);
        }
        if let Some(index) = &mut self.directory {
            index.observe(rows, reader, metrics)?;
        }
        Ok(())
    }

    fn observe(
        &mut self,
        discovery: &mut discovery::Discovery<'_>,
        raw: &str,
        next: usize,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let rows = next - 1;
        match self.adapter {
            TextRecords::Named(adapter) => {
                let decoded = discovery.resolve(
                    (adapter.discover)(raw)?,
                    adapter.coerce_field.as_ref(),
                    rows,
                )?;
                self.profile.observe_named_row(&decoded);
                enforce_rows(next, self.max_rows)?;
                discovery.observe(&decoded, self.type_policy)?;
            }
            TextRecords::Positional(decode) => {
                if rows >= super::first_batch_profile::MAX_PROFILE_SAMPLE_ROWS
                    && let Some(observe) = self.observer
                {
                    let mut row = discovery.positions(self.type_policy);
                    #[cfg(all(
                        feature = "vortex-local-primitives",
                        feature = "vortex-write",
                        unix
                    ))]
                    if let Some(active) = &mut self.capture {
                        row.capture = active.current();
                    }
                    observe(raw, &mut row, cancellation)?;
                    enforce_rows(next, self.max_rows)?;
                    row.finish()?;
                } else {
                    let values = decode(raw, None, cancellation)?;
                    self.profile
                        .observe_fields(self.seed_columns.iter().zip(&values));
                    enforce_rows(next, self.max_rows)?;
                    discovery.observe_positions(&values, self.type_policy)?;
                    #[cfg(all(
                        feature = "vortex-local-primitives",
                        feature = "vortex-write",
                        unix
                    ))]
                    if let Some(active) = &mut self.capture {
                        active.observe_values(&values);
                    }
                }
            }
        }
        Ok(())
    }
}

impl TextRecords {
    fn into_replay(self) -> (ReplayDecoder, Option<TextFieldCoercion>) {
        match self {
            TextRecords::Named(TextRecordAdapter {
                discover,
                replay,
                coerce_field,
            }) => (
                ReplayDecoder::Named(
                    replay.unwrap_or_else(|| Arc::new(move |raw, _| discover(raw))),
                ),
                coerce_field,
            ),
            TextRecords::Positional(decode) => (ReplayDecoder::Positional(decode), None),
        }
    }
}

/// A held text generation with a stable schema and an explicit discovery pass.
pub struct TextSource {
    identity: Arc<SourceIdentity>,
    schema: SchemaRef,
    ordinals: HashMap<String, usize>,
    decoder: ReplayDecoder,
    coerce_field: Option<TextFieldCoercion>,
    framing: TextFraming,
    skip_first: bool,
    max_rows: Option<usize>,
    rows: usize,
    largest_record_bytes: usize,
    record_expansion: u64,
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    directory: Option<positions::Directory>,
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    coverage: Option<projection::Coverage>,
    discovery_bytes: u64,
    type_policy: Option<TextTypePolicy>,
    metadata: MemoryLease,
    first_batch_profile: Option<super::first_batch_profile::FirstBatchProfile>,
}

impl TextSource {
    /// Discover all fields/types without retaining records or typed columns.
    /// Supplied field types are authoritative; the decoder performs declared
    /// coercion. Additional fields retain ordinary adapter inference.
    /// # Errors
    /// Rejects malformed records, incompatible types, source changes, denied
    /// memory, cancellation and row-budget exhaustion.
    #[allow(clippy::too_many_arguments)]
    pub fn admit(
        path: &Path,
        framing: TextFraming,
        skip_first: bool,
        decoder: TextRecordDecoder,
        declared: Option<SchemaRef>,
        max_rows: Option<usize>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Arc<Self>> {
        Self::admit_adapted(
            path,
            framing,
            skip_first,
            decoder,
            declared,
            max_rows,
            &[],
            None,
            memory,
            cancellation,
        )
    }

    /// As `admit`, with the adapter's existing type-promotion/coercion policy.
    /// # Errors
    /// Propagates schema, adapter, resource and generation errors.
    #[allow(clippy::too_many_arguments)]
    pub fn admit_adapted(
        path: &Path,
        framing: TextFraming,
        skip_first: bool,
        decoder: TextRecordDecoder,
        declared: Option<SchemaRef>,
        max_rows: Option<usize>,
        seed_columns: &[String],
        type_policy: Option<TextTypePolicy>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Arc<Self>> {
        Self::admit_records(
            path,
            framing,
            skip_first,
            TextRecordAdapter {
                discover: decoder,
                replay: None,
                coerce_field: None,
            },
            declared,
            max_rows,
            seed_columns,
            type_policy,
            memory,
            cancellation,
        )
    }

    /// Discover and replay a text file under one field resolution policy.
    /// # Errors
    /// Propagates syntax, conversion, schema, resource and generation errors.
    #[allow(clippy::too_many_arguments, clippy::needless_pass_by_value)] // Matches admit's schema ownership.
    pub fn admit_records(
        path: &Path,
        framing: TextFraming,
        skip_first: bool,
        adapter: impl Into<TextRecords>,
        declared: Option<SchemaRef>,
        max_rows: Option<usize>,
        seed_columns: &[String],
        type_policy: Option<TextTypePolicy>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Arc<Self>> {
        let mut input = TextDiscovery::open(path, framing, memory, cancellation)?;
        input.skip_first = skip_first;
        input.reader.skip_first = skip_first;
        input.admit(
            adapter.into(),
            declared.as_deref(),
            max_rows,
            seed_columns,
            type_policy,
        )
    }

    #[must_use]
    pub fn first_batch_profile(&self) -> Option<&super::first_batch_profile::FirstBatchProfile> {
        self.first_batch_profile.as_ref()
    }

    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
    #[must_use]
    pub fn rows(&self) -> usize {
        self.rows
    }
    #[must_use]
    pub fn discovery_bytes(&self) -> u64 {
        self.discovery_bytes
    }

    /// Add measured adapter header reads before sharing the descriptor.
    /// # Errors
    /// Rejects a shared descriptor or counter overflow.
    pub fn add_header_read_bytes(source: &mut Arc<Self>, bytes: u64) -> Result<()> {
        let source =
            Arc::get_mut(source).ok_or_else(|| failed("text descriptor is already shared"))?;
        source.discovery_bytes = source
            .discovery_bytes
            .checked_add(bytes)
            .ok_or_else(|| failed("text discovery byte count overflow"))?;
        Ok(())
    }

    /// Attach a projection-aware decoder before sharing the descriptor.
    /// # Errors
    /// Rejects a shared descriptor.
    pub fn set_projected_decoder(
        source: &mut Arc<Self>,
        projected_decoder: TextProjectedDecoder,
    ) -> Result<()> {
        Self::set_replay_decoder(
            source,
            Arc::new(move |raw, replay| projected_decoder(raw, replay.indices)),
        )
    }

    /// Bind the projection-aware record decoder before sharing the descriptor.
    /// Both positional and named adapters share this callback on replay.
    /// # Errors
    /// Rejects a shared descriptor.
    pub fn set_replay_decoder(source: &mut Arc<Self>, decoder: TextReplayDecoder) -> Result<()> {
        let source =
            Arc::get_mut(source).ok_or_else(|| failed("text descriptor is already shared"))?;
        #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
        {
            source.coverage = None;
        }
        source.decoder = ReplayDecoder::Named(decoder);
        Ok(())
    }
    #[must_use]
    pub fn identity(&self) -> Arc<SourceIdentity> {
        Arc::clone(&self.identity)
    }

    #[must_use]
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub(crate) fn is_owned_by(&self, memory: &LiveMemoryPool) -> bool {
        memory.owns(&self.metadata)
    }

    /// Start an independent cursor on the held generation. Projection avoids
    /// output construction. Parsing and full schema discovery still apply.
    /// # Errors
    /// Rejects invalid projection, source changes and denied resource admission.
    pub fn open(
        self: &Arc<Self>,
        projection: &[usize],
        batch_rows: usize,
        cancellation: &CancellationToken,
        metrics: Arc<TextReadMetrics>,
    ) -> Result<TextReader> {
        let schema = Arc::new(self.schema.project(projection).map_err(failed)?);
        let frames = Frames::new(
            Arc::clone(&self.identity),
            self.framing,
            self.skip_first,
            self.metadata.pool(),
            cancellation,
            metrics,
        )?;
        TextReader::new(Arc::clone(self), schema, projection, frames, batch_rows)
    }

    /// The demanded source supplies its already generation-checked, I/O-admitted
    /// cursor. This private boundary never accepts an external producer.
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub(crate) fn open_with_reader(
        self: &Arc<Self>,
        projection: &[usize],
        batch_rows: usize,
        cancellation: &CancellationToken,
        reader: std::io::Take<super::demanded::ColumnarCursor>,
        rows: std::ops::Range<usize>,
    ) -> Result<TextReader> {
        self.identity.validate()?;
        if rows.start > rows.end
            || rows.end > self.rows
            || (rows != (0..self.rows) && self.directory.is_none())
        {
            return Err(failed("invalid held text replay extent"));
        }
        let schema = Arc::new(self.schema.project(projection).map_err(failed)?);
        let replay = self
            .coverage
            .as_ref()
            .and_then(|coverage| coverage.bind(projection, rows.start));
        let input: Box<dyn Read + Send> = match &replay {
            Some(active) => active.deferred(reader),
            None => Box::new(reader),
        };
        let frames = Frames::from_reader(
            self.identity.path(),
            input,
            self.framing,
            self.skip_first && rows.start == 0,
            self.metadata.pool(),
            cancellation,
        )?;
        let mut reader = TextReader::new(Arc::clone(self), schema, projection, frames, batch_rows)?;
        reader.replay = replay.map(Box::new);
        reader.rows = rows.start;
        reader.end_rows = rows.end;
        Ok(reader)
    }
}

#[derive(Default)]
struct ReplayField {
    output: Option<usize>,
    occurrence: record::Occurrence,
}

struct ReplayBinding {
    projection: Vec<usize>,
    source_order: Option<Budgeted<Vec<usize>>>,
    names: Vec<String>,
    positions: Vec<ReplayField>,
    _binding: MemoryLease,
}

impl ReplayBinding {
    fn decode_row(
        &mut self,
        source: &TextSource,
        schema: &Schema,
        cancellation: &CancellationToken,
        rows: usize,
        record: &[u8],
    ) -> Result<Vec<ScalarValue>> {
        let raw = std::str::from_utf8(record).map_err(failed)?;
        let replay = TextReplay {
            source_schema: source.schema.as_ref(),
            indices: &self.projection,
            source_order: self
                .source_order
                .as_ref()
                .map(|order| order.value().as_slice()),
            cancellation,
            ordinals: &source.ordinals,
            positions: &self.positions,
        };
        let fields = match &source.decoder {
            ReplayDecoder::Named(decode) => decode(raw, replay)?,
            ReplayDecoder::Positional(decode) => {
                let mut values = decode(raw, Some(replay), cancellation)?;
                if values.len() != self.projection.len() {
                    return Err(failed(
                        "text replay width differs from the bound projection",
                    ));
                }
                if let Some(policy) = source.type_policy {
                    for (slot, value) in values.iter_mut().enumerate() {
                        let field = schema.field(slot);
                        let original = std::mem::replace(value, ScalarValue::Null);
                        *value = (policy.coerce)(original, field.data_type(), field.name())?;
                    }
                }
                return Ok(values);
            }
        };
        let decoded = record::decode(fields, source.coerce_field.as_ref(), |name, next| {
            let &ordinal = source.ordinals.get(name)?;
            Some(self.positions[ordinal].occurrence.position(rows, next))
        })?;
        let mut values = vec![ScalarValue::Null; self.names.len()];
        for (name, value) in decoded {
            let Some(&ordinal) = source.ordinals.get(&name) else {
                return Err(failed("text replay introduced an undiscovered field"));
            };
            if let Some(index) = self.positions[ordinal].output {
                values[index] = if let Some(policy) = source.type_policy {
                    (policy.coerce)(value, schema.field(index).data_type(), &name)?
                } else {
                    value
                };
            }
        }
        Ok(values)
    }
}

pub struct TextReader {
    source: Arc<TextSource>,
    schema: SchemaRef,
    binding: ReplayBinding,
    frames: Frames,
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    replay: Option<Box<projection::Replay>>,
    batch_rows: usize,
    sizing: AdaptiveWorkSizer,
    cost: WorkCost,
    downstream_cost: WorkCost,
    record_workspace: u64,
    rows: usize,
    end_rows: usize,
    ended: bool,
}

impl TextReader {
    fn new(
        source: Arc<TextSource>,
        schema: SchemaRef,
        projection: &[usize],
        frames: Frames,
        batch_rows: usize,
    ) -> Result<Self> {
        // Include initial column builders, copied names and one framed record.
        // The largest discovered record guides safe continuation without making
        // an undemanded large record a hard minimum for an earlier prefix.
        let mut cost = super::work_sizing::schema_cost(&schema, 8192 + 4096, 2)?;
        cost.bytes_per_unit = cost.bytes_per_unit.max(builder_row_bytes(&schema)?);
        let record_workspace =
            record_charge(source.largest_record_bytes, source.record_expansion + 2)?;
        // Discovery owns the name index. Concurrent readers need only their
        // ordinal slots and current record state. Grant those separately from
        // the batches, which can outlive this reader.
        let width = source.schema.fields().len();
        let slots_bytes = (width as u64)
            .checked_mul(std::mem::size_of::<ReplayField>() as u64)
            .ok_or_else(|| failed("text reader capacity overflow"))?;
        let binding_bytes = schema
            .fields()
            .iter()
            .try_fold(slots_bytes, |total, field| {
                total
                    .checked_add(
                        (std::mem::size_of::<String>() + std::mem::size_of::<usize>()) as u64,
                    )
                    .and_then(|sum| sum.checked_add(field.name().len() as u64))
                    .ok_or_else(|| failed("text reader capacity overflow"))
            })?;
        let binding = source.metadata.pool().reserve(binding_bytes)?;
        let names = schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>();
        let mut positions = Vec::new();
        positions.try_reserve_exact(width).map_err(failed)?;
        positions.resize_with(width, ReplayField::default);
        for (slot, &ordinal) in projection.iter().enumerate() {
            positions
                .get_mut(ordinal)
                .ok_or_else(|| failed("text projection introduced an undiscovered field"))?
                .output = Some(slot);
        }
        let source_order = if matches!(source.framing, TextFraming::Csv) && !projection.is_sorted()
        {
            let lease = source
                .metadata
                .pool()
                .reserve(std::mem::size_of_val(projection) as u64)?;
            let mut slots = (0..projection.len()).collect::<Vec<_>>();
            slots.sort_unstable_by_key(|&slot| projection[slot]);
            Some(Budgeted::new(slots, lease))
        } else {
            None
        };
        Ok(Self {
            end_rows: source.rows,
            source,
            schema,
            binding: ReplayBinding {
                projection: projection.to_vec(),
                source_order,
                names,
                positions,
                _binding: binding,
            },
            frames,
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            replay: None,
            batch_rows: batch_rows.clamp(1, 8192),
            sizing: AdaptiveWorkSizer::default(),
            cost,
            downstream_cost: WorkCost {
                fixed_bytes: 0,
                bytes_per_unit: 0,
            },
            record_workspace,
            rows: 0,
            ended: false,
        })
    }

    /// Applied batch targets under this reader's existing memory owner. Targets
    /// are capacities; EOF, byte limits or a complete-record boundary can yield
    /// a shorter batch. This is estimated workspace, not process memory.
    #[must_use]
    pub fn adaptive_work_report(&self) -> AdaptiveWorkReport {
        self.sizing.report()
    }

    /// The private shared-source adapter includes schema alignment and native
    /// intake overlap in the next row target, under the same pool. It does not
    /// acquire a second grant or change this reader's actual buffer ownership.
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub(crate) fn with_downstream_cost(mut self, cost: WorkCost) -> Self {
        self.downstream_cost = cost;
        self
    }

    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub(crate) fn limit_next_batch(&mut self, rows: usize) -> Result<()> {
        if rows == 0 {
            return Err(failed("text next-batch limit must be positive"));
        }
        self.batch_rows = self.batch_rows.min(rows);
        Ok(())
    }

    fn batch_geometry(&self) -> Result<(WorkShape, usize, u64)> {
        let snapshot = self.source.metadata.pool().snapshot();
        let cost = WorkCost {
            fixed_bytes: self
                .cost
                .fixed_bytes
                .checked_add(self.downstream_cost.fixed_bytes)
                .ok_or_else(|| failed("text downstream workspace overflow"))?,
            bytes_per_unit: self
                .cost
                .bytes_per_unit
                .checked_add(self.downstream_cost.bytes_per_unit)
                .ok_or_else(|| failed("text downstream row capacity overflow"))?,
        };
        let selected = self.sizing.select(
            "text_batch",
            snapshot,
            cost,
            WorkLimits {
                min_units: 1,
                max_units: (self.end_rows - self.rows).min(self.batch_rows) as u64,
                max_in_flight: 1,
            },
        )?;
        let target_rows = usize::try_from(selected.units()).map_err(failed)?;
        let builder_row_bytes = builder_row_bytes(&self.schema)?;
        let capacity = usize::try_from(
            snapshot
                .limit_bytes
                .saturating_sub(snapshot.reserved_bytes)
                .saturating_sub(cost.fixed_bytes)
                .saturating_sub(self.record_workspace)
                / builder_row_bytes,
        )
        .unwrap_or(usize::MAX)
        .clamp(1, target_rows.min(1024));
        let initial = builder_row_bytes
            .checked_mul(capacity as u64)
            .and_then(|bytes| self.cost.fixed_bytes.checked_sub(4096)?.checked_add(bytes))
            .ok_or_else(|| failed("text batch capacity overflow"))?;
        Ok((selected, capacity, initial))
    }

    fn read_batch(&mut self) -> Result<Option<OwnedBatch>> {
        if self.ended {
            return Ok(None);
        }
        self.source.identity.validate()?;
        self.frames.cancellation.check()?;
        if self.rows == self.end_rows {
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            if self.replay.is_some() {
                self.ended = true;
                return Ok(None);
            }
            if self.frames.next_record()?.is_some() {
                return Err(failed("text replay row count changed"));
            }
            self.source.identity.validate()?;
            self.frames.cancellation.check()?;
            self.ended = true;
            return Ok(None);
        }
        let (selected, capacity, initial) = self.batch_geometry()?;
        let target_rows = usize::try_from(selected.units()).map_err(failed)?;
        #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
        if let (Some(replay), Some(coverage)) = (&mut self.replay, &self.source.coverage) {
            if let Some(batch) = replay.read(coverage, &self.schema, self.rows, target_rows)? {
                self.rows += batch.num_rows();
                self.sizing.complete(selected, None);
                self.source.identity.validate()?;
                self.frames.cancellation.check()?;
                return Ok(Some(batch));
            }
            // The held cursor will start after the last fully delivered page.
            self.frames.skip_first &= self.rows == 0;
            self.replay = None;
        }
        self.decode_batch(selected, target_rows, capacity, initial)
    }

    fn decode_batch(
        &mut self,
        selected: WorkShape,
        target_rows: usize,
        capacity: usize,
        initial: u64,
    ) -> Result<Option<OwnedBatch>> {
        let mut credit = self.source.metadata.pool().reserve(initial)?;
        let mut builder = TextRecordBatchBuilder::new(
            Arc::clone(&self.schema),
            &self.binding.names,
            capacity,
            "streaming text source",
        )?;
        let mut count = 0;
        let mut raw_bytes = 0_usize;
        let mut record = self.frames.new_record()?;
        while count < target_rows && (count == 0 || raw_bytes < BATCH_BYTES) {
            // End at a record boundary while enough accounted headroom remains
            // for a complete next record. No decoder, callback or input read is
            // replayed after pressure. An irreducible record still fails at its
            // ordinary authoritative reservation if it cannot fit on its own.
            let current = self.source.metadata.pool().snapshot();
            if count > 0
                && current.limit_bytes.saturating_sub(current.reserved_bytes)
                    < self.record_workspace
            {
                break;
            }
            if !self.frames.next_into(&mut record)? {
                self.ended = true;
                if self.rows != self.end_rows {
                    return Err(failed("text replay row count changed"));
                }
                break;
            }
            self.rows = self
                .rows
                .checked_add(1)
                .ok_or_else(|| failed("text replay count overflow"))?;
            enforce_rows(self.rows, self.source.max_rows)?;
            let bytes = self.frames.bytes(&record);
            // Admit raw parsing and growing Arrow builders before the decoder.
            // Large individual records may exceed the soft batch target with
            // complete credit; there is no 64 KiB / 8 MiB value truncation.
            credit.resize(
                credit
                    .bytes()
                    .checked_add(
                        (bytes.len() as u64)
                            .checked_mul(self.source.record_expansion)
                            .ok_or_else(|| failed("text batch capacity overflow"))?,
                    )
                    .ok_or_else(|| failed("text batch capacity overflow"))?,
            )?;
            let values = self.binding.decode_row(
                &self.source,
                &self.schema,
                &self.frames.cancellation,
                self.rows,
                bytes,
            )?;
            builder.append_row(&values)?;
            raw_bytes = raw_bytes
                .checked_add(bytes.len())
                .ok_or_else(|| failed("text record size overflow"))?;
            count += 1;
        }
        drop(record);
        self.source.identity.validate()?;
        self.frames.cancellation.check()?;
        if count == 0 {
            return Ok(None);
        }
        let batch = builder.finish()?;
        let actual = batch.get_array_memory_size() as u64;
        if actual > credit.bytes() {
            return Err(failed(
                "text builder exceeded its admitted allocation envelope",
            ));
        }
        credit.resize(actual)?;
        let observed = (raw_bytes as u64)
            .saturating_mul(self.source.record_expansion)
            .saturating_add(actual.saturating_mul(2))
            .div_ceil(count as u64);
        let batch = credited_batch(batch, credit)?;
        self.sizing.complete(selected, Some(observed));
        Ok(Some(batch))
    }

    pub(crate) fn next_owned(&mut self) -> Option<BatchResult> {
        match self.read_batch() {
            Ok(batch) => batch.map(Ok),
            Err(error) => {
                self.ended = true;
                Some(Err(ArrowError::ExternalError(Box::new(error))))
            }
        }
    }
}

fn builder_row_bytes(schema: &arrow_schema::Schema) -> Result<u64> {
    (schema.fields().len() as u64)
        .checked_mul(16)
        .map(|bytes| bytes.max(1))
        .ok_or_else(|| failed("text batch capacity overflow"))
}

impl Iterator for TextReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;
    fn next(&mut self) -> Option<Self::Item> {
        self.next_owned()
            .map(|batch| batch.map(|batch| batch.into_parts().0))
    }
}
impl RecordBatchReader for TextReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

struct HeldRead {
    position: u64,
    identity: Arc<SourceIdentity>,
    cancellation: CancellationToken,
    metrics: Arc<TextReadMetrics>,
}
impl Read for HeldRead {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let count = self
            .identity
            .read_at(
                bytes,
                self.position,
                &self.cancellation,
                &self.metrics,
                |_| Ok(()),
            )
            .map_err(std::io::Error::other)?;
        // The positional read is bounded by the held file length.
        self.position += count as u64;
        Ok(count)
    }
}

#[derive(Clone, Copy)]
enum State {
    Start,
    ArrayFirst,
    ArrayNext,
    SingleEnd,
    Done,
}

struct Frames {
    reader: BufReader<Box<dyn Read + Send>>,
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    direct_offsets: bool,
    // Length excluding LF. A lent row stays in the admitted read buffer until
    // the next mutable access. Empty physical lines are never returned.
    buffered_line: usize,
    // A bounded discovery window may stop before a row is complete.
    // The retained fragment and its quote parity stay on this cursor.
    resume_quote: Option<bool>,
    framing: TextFraming,
    state: State,
    skip_first: bool,
    memory: LiveMemoryPool,
    cancellation: CancellationToken,
    _buffer: MemoryLease,
}

impl Frames {
    #[allow(clippy::needless_pass_by_value)] // The held reader owns an Arc; the caller releases its input reference.
    fn new(
        identity: Arc<SourceIdentity>,
        framing: TextFraming,
        skip_first: bool,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        metrics: Arc<TextReadMetrics>,
    ) -> Result<Self> {
        cancellation.check()?;
        identity.validate()?;
        let input = Box::new(HeldRead {
            position: 0,
            identity: Arc::clone(&identity),
            cancellation: cancellation.clone(),
            metrics,
        });
        Self::from_reader(
            identity.path(),
            input,
            framing,
            skip_first,
            memory,
            cancellation,
        )
    }

    fn from_reader(
        path: &Path,
        input: Box<dyn Read + Send>,
        framing: TextFraming,
        skip_first: bool,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        cancellation.check()?;
        let mut buffer = memory.reserve(65_536)?;
        let extension = path
            .extension()
            .and_then(|value| value.to_str())
            .unwrap_or("");
        let gzip = extension.eq_ignore_ascii_case("gz");
        let zstd = extension.eq_ignore_ascii_case("zst") || extension.eq_ignore_ascii_case("zstd");
        let input: Box<dyn Read + Send> = if gzip {
            buffer.resize(65_536 + (1 << 20))?;
            Box::new(flate2::read::MultiGzDecoder::new(input))
        } else if zstd {
            // Limit the provider's window before the first decoded byte. The
            // credited envelope also covers codec state and its input buffer.
            let window = (memory.snapshot().limit_bytes / 8)
                .max(1024)
                .ilog2()
                .min(23);
            buffer.resize(65_536 + (2_u64 << window) + (512 << 10))?;
            let mut decoder = zstd::stream::read::Decoder::new(input).map_err(failed)?;
            decoder.window_log_max(window).map_err(failed)?;
            Box::new(decoder)
        } else {
            input
        };
        Ok(Self {
            reader: BufReader::with_capacity(65_536, input),
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            direct_offsets: !gzip && !zstd,
            buffered_line: 0,
            resume_quote: None,
            framing,
            state: State::Start,
            skip_first,
            memory: memory.clone(),
            cancellation: cancellation.clone(),
            _buffer: buffer,
        })
    }

    fn byte(&mut self) -> Result<Option<u8>> {
        let bytes = self.reader.fill_buf().map_err(failed)?;
        let next = bytes.first().copied();
        if next.is_some() {
            self.reader.consume(1);
        }
        Ok(next)
    }

    fn nonspace(&mut self) -> Result<Option<u8>> {
        loop {
            self.cancellation.check()?;
            match self.byte()? {
                Some(byte) if byte.is_ascii_whitespace() => {}
                other => return Ok(other),
            }
        }
    }

    fn next_record(&mut self) -> Result<Option<Record>> {
        let mut record = self.new_record()?;
        if !self.next_into(&mut record)? {
            return Ok(None);
        }
        // The header may outlive the reader and must own its bytes.
        if self.buffered_line != 0 {
            record.extend(&self.reader.buffer()[..self.buffered_line])?;
            self.consume_buffered();
        }
        Ok(Some(record))
    }

    fn bytes<'a>(&'a self, record: &'a Record) -> &'a [u8] {
        if self.buffered_line == 0 {
            record.value()
        } else {
            &self.reader.buffer()[..self.buffered_line]
        }
    }

    fn consume_buffered(&mut self) {
        let length = std::mem::take(&mut self.buffered_line);
        if length != 0 {
            self.reader.consume(length + 1);
        }
    }

    fn next_into(&mut self, record: &mut Record) -> Result<bool> {
        loop {
            self.consume_buffered();
            self.cancellation.check()?;
            if matches!(self.state, State::Done) {
                return Ok(false);
            }
            if self.resume_quote.is_none() {
                record.reset()?;
            }
            let present = match self.framing {
                TextFraming::JsonDocument => self.json_record(record)?,
                TextFraming::JsonLines | TextFraming::Csv => {
                    self.line_record(record, usize::MAX)?
                }
            };
            if self.skip_first {
                self.skip_first = false;
                continue;
            }
            return Ok(present);
        }
    }

    fn json_record(&mut self, record: &mut Record) -> Result<bool> {
        let first = if matches!(self.state, State::Start) {
            let mut byte = self.nonspace()?;
            if byte == Some(0xef) {
                if self.byte()? != Some(0xbb) || self.byte()? != Some(0xbf) {
                    return Err(failed("invalid JSON byte-order mark"));
                }
                byte = self.nonspace()?;
            }
            match byte {
                Some(b'[') => {
                    self.state = State::ArrayFirst;
                    self.nonspace()?
                }
                Some(b'{') => {
                    self.state = State::SingleEnd;
                    Some(b'{')
                }
                _ => {
                    return Err(failed(
                        "JSON source must be an object or an array of objects",
                    ));
                }
            }
        } else if matches!(self.state, State::SingleEnd) {
            if self.nonspace()?.is_some() {
                return Err(failed("JSON source has trailing content"));
            }
            self.state = State::Done;
            return Ok(false);
        } else {
            let next = self.nonspace()?;
            if matches!(self.state, State::ArrayNext) {
                match next {
                    // Preserve the existing local JSON adapter's explicit
                    // trailing-comma compatibility at document-array level.
                    Some(b',') => self.nonspace()?,
                    Some(b']') => Some(b']'),
                    _ => return Err(failed("JSON array rows must be separated by ','")),
                }
            } else {
                next
            }
        };
        if first == Some(b']') && !matches!(self.state, State::SingleEnd) {
            if self.nonspace()?.is_some() {
                return Err(failed("JSON source has trailing content"));
            }
            self.state = State::Done;
            return Ok(false);
        }
        if first != Some(b'{') {
            return Err(failed("JSON rows must be objects"));
        }
        if !matches!(self.state, State::SingleEnd) {
            self.state = State::ArrayNext;
        }
        append(record, b'{')?;
        let mut depth = 1_usize;
        let mut quoted = false;
        let mut escaped = false;
        while depth != 0 {
            if record.value().len().is_multiple_of(4096) {
                self.cancellation.check()?;
            }
            let byte = self
                .byte()?
                .ok_or_else(|| failed("JSON object is not closed"))?;
            append(record, byte)?;
            if quoted {
                if escaped {
                    escaped = false;
                } else if byte == b'\\' {
                    escaped = true;
                } else if byte == b'"' {
                    quoted = false;
                }
            } else {
                match byte {
                    b'"' => quoted = true,
                    b'{' | b'[' => {
                        depth = depth
                            .checked_add(1)
                            .ok_or_else(|| failed("JSON nesting overflow"))?;
                    }
                    b'}' | b']' => depth -= 1,
                    _ => {}
                }
            }
        }
        Ok(true)
    }

    fn line_record(&mut self, record: &mut Record, limit: usize) -> Result<bool> {
        loop {
            let mut quoted = self.resume_quote.take().unwrap_or(false);
            loop {
                self.cancellation.check()?;
                let available = self.reader.fill_buf().map_err(failed)?;
                if available.is_empty() {
                    self.state = State::Done;
                    break;
                }
                let previous = quoted;
                let newline = line_end(available, self.framing, &mut quoted, &self.cancellation)?;
                let end = newline.unwrap_or(available.len());
                if end > limit.saturating_sub(record.value().len()) {
                    // No bytes of this chunk have been consumed. The next
                    // ordinary read resumes even in a multiline quoted cell.
                    self.resume_quote = Some(previous);
                    return Ok(false);
                }
                if newline.is_some() && end != 0 && record.value().is_empty() {
                    self.buffered_line = end;
                    break;
                }
                // Only a real refill requires staging. Keep quoted newlines
                // in the staged bytes and consume the row delimiter once.
                record.extend(&available[..end])?;
                self.reader.consume(end + usize::from(newline.is_some()));
                if newline.is_some() {
                    break;
                }
            }
            if quoted {
                return Err(failed("CSV quoted record is not closed"));
            }
            // Delimiters and whitespace fields are data in CSV/TSV. Only an
            // empty physical line (including CRLF) is blank in this framing.
            // JSON Lines retains its whitespace-only-line behavior.
            let bytes = self.bytes(record);
            let has_record = match self.framing {
                TextFraming::Csv => bytes.iter().any(|b| *b != b'\r'),
                TextFraming::JsonLines | TextFraming::JsonDocument => {
                    bytes.iter().any(|b| !b.is_ascii_whitespace())
                }
            };
            if has_record {
                return Ok(true);
            }
            self.consume_buffered();
            record.reset()?;
            if matches!(self.state, State::Done) {
                return Ok(false);
            }
        }
    }

    fn new_record(&self) -> Result<Record> {
        Ok(Record {
            bytes: Vec::new(),
            credit: self.memory.reserve(0)?,
        })
    }
}

// Keep cancellation checks independent of the size of a physical record.
// Two escaped quotes toggle twice, including across a read or scan boundary.
fn line_end(
    available: &[u8],
    framing: TextFraming,
    quoted: &mut bool,
    cancellation: &CancellationToken,
) -> Result<Option<usize>> {
    let mut start = 0;
    while start < available.len() {
        let chunk = &available[start..available.len().min(start + 4096)];
        let newline = memchr::memchr(b'\n', chunk);
        let end = newline.unwrap_or(chunk.len());
        if matches!(framing, TextFraming::Csv) {
            *quoted ^= !memchr::memchr_iter(b'"', &chunk[..end])
                .count()
                .is_multiple_of(2);
        }
        if newline.is_some() && !*quoted {
            return Ok(Some(start + end));
        }
        start += end + usize::from(newline.is_some());
        cancellation.check()?;
    }
    Ok(None)
}

struct Record {
    bytes: Vec<u8>,
    credit: MemoryLease,
}
impl Record {
    // Keep only the initial allocation across adjacent rows. Never pin a
    // spike, or keep a reservation alive across independently owned batches.
    fn reset(&mut self) -> Result<()> {
        if self.bytes.capacity() > 4096 {
            self.bytes = Vec::new();
            self.credit.resize(0)?;
        } else {
            self.bytes.clear();
        }
        Ok(())
    }

    fn extend(&mut self, bytes: &[u8]) -> Result<()> {
        let required = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .ok_or_else(|| failed("text record size overflow"))?;
        if required > self.bytes.capacity() {
            self.grow(required)?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn grow(&mut self, required: usize) -> Result<()> {
        let target = self
            .bytes
            .capacity()
            .saturating_mul(2)
            .max(4096)
            .max(required);
        self.credit.resize(target as u64)?;
        self.bytes
            .try_reserve_exact(target - self.bytes.len())
            .map_err(failed)?;
        if self.bytes.capacity() > target {
            return Err(failed("text record allocation exceeded admission"));
        }
        Ok(())
    }

    fn value(&self) -> &[u8] {
        &self.bytes
    }
}

fn append(record: &mut Record, byte: u8) -> Result<()> {
    if record.bytes.len() == record.bytes.capacity() {
        record.grow(record.bytes.len().saturating_add(1))?;
    }
    record.bytes.push(byte);
    Ok(())
}

fn record_expansion(declared: Option<&Schema>) -> u64 {
    // In addition to the framed record and builders, a declared list can
    // hold up to one scalar per pair of input bytes during conversion.
    if declared.is_some_and(|schema| {
        schema
            .fields()
            .iter()
            .any(|f| matches!(f.data_type(), DataType::List(_)))
    }) {
        32 + std::mem::size_of::<ScalarValue>() as u64
    } else {
        32
    }
}

fn record_charge(bytes: usize, multiplier: u64) -> Result<u64> {
    (bytes as u64)
        .checked_mul(multiplier)
        .and_then(|n| n.checked_add(4096))
        .ok_or_else(|| failed("text record capacity overflow"))
}
fn enforce_rows(rows: usize, limit: Option<usize>) -> Result<()> {
    if let Some(limit) = limit
        && rows > limit
    {
        return Err(failed(format!(
            "local source runtime profile supports at most {limit} text data rows"
        )));
    }
    Ok(())
}

struct CreditedBuffer {
    buffer: Buffer,
    _credit: Arc<MemoryLease>,
}
impl AsRef<[u8]> for CreditedBuffer {
    fn as_ref(&self) -> &[u8] {
        self.buffer.as_slice()
    }
}

// Bytes::from_owner preserves the original aligned allocation safely. Each
// Arrow buffer retains the shared lease even after the reader/source is dropped.
#[allow(clippy::needless_pass_by_value)] // Consume the uncredited batch so no parallel buffer owner escapes this boundary.
pub(crate) fn credited_batch(batch: RecordBatch, lease: MemoryLease) -> Result<OwnedBatch> {
    let credit = Arc::new(lease);
    let batch = OwnedBatch::with_owner(batch, credit.clone());
    let arrays = batch
        .columns()
        .iter()
        .map(|array| credited_array(array, &credit))
        .collect::<Result<Vec<_>>>()?;
    let output = RecordBatch::try_new_with_options(
        batch.schema(),
        arrays,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(failed)?;
    Ok(OwnedBatch::with_owner(output, credit))
}
fn credited_array(array: &ArrayRef, credit: &Arc<MemoryLease>) -> Result<ArrayRef> {
    let data = array.to_data();
    let wrap = |buffer: &Buffer| {
        Buffer::from(bytes::Bytes::from_owner(CreditedBuffer {
            buffer: buffer.clone(),
            _credit: Arc::clone(credit),
        }))
    };
    let nulls = data.nulls().map(|nulls| {
        NullBuffer::new(BooleanBuffer::new(
            wrap(nulls.buffer()),
            nulls.offset(),
            nulls.len(),
        ))
    });
    let buffers = data.buffers().iter().map(wrap).collect();
    let children = data
        .child_data()
        .iter()
        .map(|child| {
            credited_array(&make_array(child.clone()), credit).map(|array| array.to_data())
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(make_array(
        data.into_builder()
            .buffers(buffers)
            .nulls(nulls)
            .child_data(children)
            .build()
            .map_err(failed)?,
    ))
}

fn failed(error: impl std::fmt::Display) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "streaming text source: {error}; no fallback execution was attempted"
    ))
}

#[cfg(test)]
mod tests;

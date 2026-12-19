//! Feature-gated local compatibility-format I/O for runtime promotion.
//!
//! These helpers are compatibility input adapters, not fallback execution
//! engines. Scoped smoke paths may decode admitted local file formats into
//! `ShardLoom` scalar rows, while product ingest paths preserve typed Arrow
//! `RecordBatch` streams for Vortex writes whenever the source adapter can
//! expose them. Compatibility sinks still encode admitted scalar rows with
//! explicit materialization/write evidence and fail closed for unsupported Arrow
//! types.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::File,
    io::{BufReader, Write},
    path::Path,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

#[cfg(any(test, not(feature = "vortex-write")))]
use std::{
    sync::{
        Mutex,
        mpsc::{self, Receiver, SyncSender},
    },
    thread::{self, JoinHandle},
};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Decimal128Array, DictionaryArray,
    FixedSizeBinaryArray, FixedSizeListArray, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeListArray, LargeStringArray, ListArray,
    PrimitiveArray, RecordBatch, RecordBatchReader, StringArray, StringViewArray, StructArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    builder::{
        ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
        Float64Builder, Int32Builder, Int64Builder, ListBuilder, StringBuilder, StructBuilder,
        TimestampMicrosecondBuilder, UInt8Builder, UInt32Builder, UInt64Builder, make_builder,
    },
    types::{
        ArrowDictionaryKeyType, ArrowPrimitiveType, Int8Type, Int16Type, Int32Type, Int64Type,
        UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use shardloom_core::{LogicalDType, Result, ScalarValue, ShardLoomError};
use shardloom_exec::compute_pool::CancellationToken;

pub use crate::source_identity::SourceIdentity;

#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
mod metadata;
#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
pub use metadata::inspect_local_columnar_schema;
#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
pub mod demanded;

pub mod first_batch_profile;
pub mod text_stream;
mod work_sizing;

#[cfg(test)]
mod avro_batch_tests;
#[cfg(test)]
mod derived_contract_tests;
#[cfg(test)]
mod ipc_variant_tests;
#[cfg(test)]
mod provider_batch_tests;

#[cfg(all(feature = "vortex-write", unix))]
pub(crate) mod local_dataset;

mod orc_translation;
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) use orc_translation::schema as translate_orc_schema;
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) use orc_translation::wire_schema_matches as orc_wire_schema_matches;

mod budgeted_projection;
pub use budgeted_projection::{
    ColumnarSourceVisit, visit_budgeted_avro_source_with_projection,
    visit_budgeted_parquet_source_with_projection,
};

const SCOPED_COMPAT_RECORD_BATCH_ROWS: usize = 8_192;
pub const PRODUCT_COLUMNAR_STREAM_RECORD_BATCH_ROWS: usize = 65_536;
pub const PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS: usize = 262_144;
const PRODUCT_COLUMNAR_LARGE_STREAM_ROW_THRESHOLD: usize = 10_000_000;
const PARQUET_PARALLEL_ROW_GROUPS_PER_TASK: usize = 16;
const PARQUET_PARALLEL_MAX_ROW_GROUPS_PER_TASK: usize = 64;
const PARQUET_PARALLEL_TARGET_TASK_BATCH_MULTIPLE: usize = 4;
const PARQUET_ROW_GROUP_RESULT_QUEUE_BATCHES_PER_WORKER: usize = 2;
const PARQUET_EXTENT_PLAN_SAMPLE_LIMIT: usize = 8;
const PRODUCT_COLUMNAR_STREAM_POLICY: &str = "product_columnar_stream_batch_size_65536_rows";
const PRODUCT_COLUMNAR_LARGE_STREAM_POLICY: &str = "product_columnar_stream_batch_size_262144_rows";

#[derive(Debug, Clone, PartialEq, Eq)]
struct FlatColumnarStreamSourcePlan {
    record_batch_count_hint: Option<usize>,
    source_unit_count_hint: Option<usize>,
    source_unit_row_ranges: Option<Vec<(usize, usize)>>,
    source_unit_hint_kind: &'static str,
    stream_batch_size: usize,
    stream_policy: &'static str,
    dictionary_preservation_status: &'static str,
}

impl FlatColumnarStreamSourcePlan {
    fn source_defined_batches(record_batch_count_hint: Option<usize>) -> Self {
        Self {
            record_batch_count_hint,
            source_unit_count_hint: record_batch_count_hint,
            source_unit_row_ranges: None,
            source_unit_hint_kind: if record_batch_count_hint.is_some() {
                "source_defined_record_batch_count"
            } else {
                "ipc_stream_record_batch_count_unknown_before_read"
            },
            stream_batch_size: 0,
            stream_policy: "source_defined_record_batches",
            dictionary_preservation_status: "source_arrow_batches_preserve_dictionary_arrays_when_present",
        }
    }

    fn product_batches(
        max_rows: usize,
        source_unit_count_hint: Option<usize>,
        source_unit_hint_kind: &'static str,
        dictionary_preservation_status: &'static str,
    ) -> Self {
        let stream_batch_size = product_columnar_stream_record_batch_rows(max_rows);
        Self {
            record_batch_count_hint: None,
            source_unit_count_hint,
            source_unit_row_ranges: None,
            source_unit_hint_kind,
            stream_batch_size,
            stream_policy: product_columnar_stream_policy(stream_batch_size),
            dictionary_preservation_status,
        }
    }
}

fn product_columnar_stream_record_batch_rows(max_rows: usize) -> usize {
    if max_rows == 0 {
        1
    } else if max_rows < PRODUCT_COLUMNAR_STREAM_RECORD_BATCH_ROWS {
        max_rows
    } else if max_rows >= PRODUCT_COLUMNAR_LARGE_STREAM_ROW_THRESHOLD {
        PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS
    } else {
        PRODUCT_COLUMNAR_STREAM_RECORD_BATCH_ROWS
    }
}

#[must_use]
pub const fn product_columnar_stream_policy(stream_batch_size: usize) -> &'static str {
    if stream_batch_size == PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS {
        PRODUCT_COLUMNAR_LARGE_STREAM_POLICY
    } else {
        PRODUCT_COLUMNAR_STREAM_POLICY
    }
}

const fn typed_text_record_batch_stream_policy(stream_batch_size: usize) -> &'static str {
    if stream_batch_size == PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS {
        "typed_text_record_batch_stream_batch_size_262144_rows"
    } else {
        "typed_text_record_batch_stream_batch_size_65536_rows"
    }
}
/// Materialized scalar rows produced by a scoped local compatibility adapter.
#[derive(Debug, Clone, PartialEq)]
pub struct FlatLocalSourceTable {
    /// Column order from the source schema.
    pub header: Vec<String>,
    /// Source-schema dtype hints aligned with `header` for scoped compatibility
    /// output preservation.
    pub column_dtypes: Vec<Option<LogicalDType>>,
    /// Source-schema Arrow dtype hints aligned with `header` for scoped typed
    /// nested output preservation. These hints are canonicalized to the
    /// `ShardLoom` scalar materialization families rather than claimed as exact
    /// source layout preservation.
    pub column_arrow_dtypes: Vec<Option<DataType>>,
    /// Column order requested from the underlying local reader.
    pub reader_projection_columns: Vec<String>,
    /// Source rows converted to `ShardLoom` scalar values. Projection-capable
    /// readers may omit non-materialized columns while preserving the full
    /// source schema in `header`.
    pub rows: Vec<BTreeMap<String, ScalarValue>>,
}

/// Columnar local compatibility source produced by a scoped local adapter.
#[derive(Debug, Clone, PartialEq)]
pub struct FlatLocalColumnarSource {
    /// Column order from the source schema.
    pub header: Vec<String>,
    /// Source-schema dtype hints aligned with `header` for scoped compatibility
    /// output preservation.
    pub column_dtypes: Vec<Option<LogicalDType>>,
    /// Source-schema Arrow dtype hints aligned with `header` for scoped typed
    /// nested output preservation. These hints are canonicalized to the
    /// `ShardLoom` scalar materialization families rather than claimed as exact
    /// source layout preservation.
    pub column_arrow_dtypes: Vec<Option<DataType>>,
    /// Column order materialized for the caller.
    pub materialized_columns: Vec<String>,
    /// Column order requested from the underlying local reader.
    pub reader_projection_columns: Vec<String>,
    /// Arrow record batches preserved before scalar-row materialization.
    pub batches: Vec<RecordBatch>,
    /// Total row count across `batches`.
    pub row_count: usize,
}

/// Streaming columnar local compatibility source produced by a scoped local adapter.
///
/// This is the product-ingest shape for columnar compatibility inputs: schema
/// metadata is available up front, while Arrow `RecordBatch` chunks are pulled
/// by the Vortex writer without first accumulating the whole source in memory.
pub struct FlatLocalColumnarStreamSource {
    /// Column order from the source schema.
    pub header: Vec<String>,
    /// Source-schema dtype hints aligned with `header` for scoped compatibility
    /// output preservation.
    pub column_dtypes: Vec<Option<LogicalDType>>,
    /// Source-schema Arrow dtype hints aligned with `header` for scoped typed
    /// nested output preservation.
    pub column_arrow_dtypes: Vec<Option<DataType>>,
    /// Column order materialized for the caller.
    pub materialized_columns: Vec<String>,
    /// Column order requested from the underlying local reader.
    pub reader_projection_columns: Vec<String>,
    /// Source row count when the file format exposes it without scanning.
    pub row_count_hint: Option<usize>,
    /// Reader batch count when the file format exposes it without scanning.
    pub record_batch_count_hint: Option<usize>,
    /// Product stream batch size requested from the source adapter. A value of
    /// zero means the source format owns batch boundaries, such as Arrow IPC.
    pub source_stream_batch_size: usize,
    /// Source-native work-unit count when known before streaming.
    pub source_stream_unit_count_hint: Option<usize>,
    /// Exact source-native work-unit row ranges when known before streaming.
    pub source_stream_unit_row_ranges: Option<Vec<(usize, usize)>>,
    /// Meaning of `source_stream_unit_count_hint`.
    pub source_stream_unit_hint_kind: String,
    /// Stream shaping policy applied before the Vortex writer consumes batches.
    pub source_stream_policy: String,
    /// Whether source dictionaries/typed columnar layouts can survive to the
    /// Vortex provider boundary.
    pub source_dictionary_preservation_status: String,
    /// Source-to-writer executor status for product ingest evidence.
    pub ingest_executor_status: String,
    /// Source-to-writer executor kind for product ingest evidence.
    pub ingest_executor_kind: String,
    /// Publicly requested source-to-writer parallelism.
    pub ingest_executor_requested_parallelism: usize,
    /// Parallelism actually applied by the admitted source adapter.
    pub ingest_executor_applied_parallelism: usize,
    /// Unit count when known before streaming.
    pub ingest_executor_unit_count_hint: Option<usize>,
    /// Microseconds spent building embedded derived metadata while streaming.
    pub embedded_derived_build_micros: Arc<AtomicU64>,
    /// Held file generations to validate through final output publication.
    /// In-memory sources leave this empty; partition adapters retain every
    /// contributing identity. Unix Parquet adapters populate it automatically.
    pub source_identities: Vec<Arc<SourceIdentity>>,
    /// Shared native source/conversion/writer CPU executor. Custom readers may
    /// leave this absent; the writer then admits their declared source owners.
    #[cfg(feature = "vortex-write")]
    pub ingest_runtime: Option<crate::universal_format_io::IngestRuntime>,
    /// Content-driven profile computed from the first batch or metadata before
    /// derived-column planning.
    pub first_batch_profile: Option<first_batch_profile::FirstBatchProfile>,
    /// Streaming Arrow batch reader consumed by the Vortex writer.
    pub reader: Box<dyn RecordBatchReader + Send>,
}

#[cfg(feature = "vortex-write")]
mod ingest_source;
pub(crate) mod owned_batch;
#[cfg(feature = "vortex-write")]
pub use ingest_source::IngestColumnarStreamSource;

#[cfg(feature = "vortex-write")]
pub use crate::ingest_runtime::IngestRuntime;

#[cfg(any(test, not(feature = "vortex-write")))]
struct CapillaryPrefetchRecordBatchReader {
    schema: SchemaRef,
    receiver: Option<Receiver<std::result::Result<RecordBatch, ArrowError>>>,
    worker: Option<JoinHandle<()>>,
}

struct GenerationCheckedRecordBatchReader {
    inner: Box<dyn RecordBatchReader + Send>,
    identity: Arc<SourceIdentity>,
    finished: bool,
}

impl Iterator for GenerationCheckedRecordBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        let result = self.identity.validate().map_err(generation_arrow_error);
        if let Err(error) = result {
            self.finished = true;
            return Some(Err(error));
        }
        let result = self.inner.next();
        // Preserve a provider's primary failure; otherwise reject even EOF if
        // the source changed while a read or queued handoff was in progress.
        if !matches!(result, Some(Err(_)))
            && let Err(error) = self.identity.validate()
        {
            self.finished = true;
            return Some(Err(generation_arrow_error(error)));
        }
        self.finished = result.is_none() || matches!(result, Some(Err(_)));
        result
    }
}

impl RecordBatchReader for GenerationCheckedRecordBatchReader {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

fn generation_arrow_error(error: ShardLoomError) -> ArrowError {
    ArrowError::ExternalError(Box::new(error))
}

fn generation_checked_parquet_source(
    mut source: FlatLocalColumnarStreamSource,
    identity: Option<Arc<SourceIdentity>>,
) -> FlatLocalColumnarStreamSource {
    if let Some(identity) = identity {
        source.source_identities.push(Arc::clone(&identity));
        source.reader = Box::new(GenerationCheckedRecordBatchReader {
            inner: source.reader,
            identity,
            finished: false,
        });
        source.source_stream_policy.push_str(
            ";source_generation_guard=held_descriptor_and_path_unix_identity_before_after_pull_and_before_publication",
        );
    } else {
        source
            .source_stream_policy
            .push_str(";source_generation_guard=unavailable_non_unix");
    }
    source
}

fn open_parquet_generation_file(path: &Path, identity: Option<&SourceIdentity>) -> Result<File> {
    identity.map_or_else(
        || open_local_source_file(path, "Parquet"),
        SourceIdentity::open_checked,
    )
}

#[cfg(any(test, not(feature = "vortex-write")))]
impl CapillaryPrefetchRecordBatchReader {
    fn new(inner: Box<dyn RecordBatchReader + Send>, max_in_flight_batches: usize) -> Self {
        let schema = inner.schema();
        let (sender, receiver) = mpsc::sync_channel(max_in_flight_batches.max(1));
        let worker = thread::spawn(move || {
            for batch in inner {
                let failed = batch.is_err();
                if sender.send(batch).is_err() || failed {
                    break;
                }
            }
        });
        Self {
            schema,
            receiver: Some(receiver),
            worker: Some(worker),
        }
    }

    fn close_and_join(&mut self) {
        // Unblock a full output channel before joining. An in-progress provider
        // read still has to return; this does not interrupt blocking source I/O.
        self.receiver.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(any(test, not(feature = "vortex-write")))]
impl Iterator for CapillaryPrefetchRecordBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.receiver.as_ref()?.recv() {
            Ok(Ok(batch)) => Some(Ok(batch)),
            Ok(Err(error)) => {
                self.close_and_join();
                Some(Err(error))
            }
            Err(_) => {
                self.close_and_join();
                None
            }
        }
    }
}

#[cfg(any(test, not(feature = "vortex-write")))]
impl RecordBatchReader for CapillaryPrefetchRecordBatchReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(any(test, not(feature = "vortex-write")))]
impl Drop for CapillaryPrefetchRecordBatchReader {
    fn drop(&mut self) {
        self.close_and_join();
    }
}

struct VecRecordBatchReader {
    schema: SchemaRef,
    batches: VecDeque<RecordBatch>,
}

impl VecRecordBatchReader {
    fn new(schema: SchemaRef, batches: VecDeque<RecordBatch>) -> Self {
        Self { schema, batches }
    }
}

impl Iterator for VecRecordBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.batches.pop_front().map(Ok)
    }
}

impl RecordBatchReader for VecRecordBatchReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EmbeddedDerivedColumnKind {
    Utf8Length,
    UrlDomain,
    ExtractMinute,
    DateTruncMinute,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EmbeddedDerivedColumnMode {
    FullAdapter,
    SourceNativeOnly,
    SourceNativeLeanRuntime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EmbeddedDerivedColumnSpec {
    source_index: usize,
    source_column: String,
    output_column: String,
    kind: EmbeddedDerivedColumnKind,
    output_data_type: DataType,
}

struct EmbeddedDerivedColumnRecordBatchReader {
    schema: SchemaRef,
    inner: Box<dyn RecordBatchReader + Send>,
    specs: Vec<EmbeddedDerivedColumnSpec>,
    embedded_derived_build_micros: Arc<AtomicU64>,
}

impl Iterator for EmbeddedDerivedColumnRecordBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|batch| {
            batch.and_then(|batch| {
                let start = Instant::now();
                let result =
                    append_embedded_derived_columns_to_batch(&batch, &self.schema, &self.specs);
                self.embedded_derived_build_micros
                    .fetch_add(duration_micros_u64(start.elapsed()), Ordering::Relaxed);
                result.map_err(|error| ArrowError::ExternalError(Box::new(error)))
            })
        })
    }
}

impl RecordBatchReader for EmbeddedDerivedColumnRecordBatchReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[must_use]
pub fn new_embedded_derived_build_micros_counter() -> Arc<AtomicU64> {
    Arc::new(AtomicU64::new(0))
}

fn duration_micros_u64(elapsed: std::time::Duration) -> u64 {
    let micros = elapsed.as_micros();
    if micros == 0 && elapsed.as_nanos() > 0 {
        1
    } else {
        u64::try_from(micros).unwrap_or(u64::MAX)
    }
}

struct TextRowsRecordBatchReader {
    schema: SchemaRef,
    header: Vec<String>,
    rows: Vec<Vec<(String, ScalarValue)>>,
    next_row: usize,
    batch_size: usize,
    context: String,
}

impl TextRowsRecordBatchReader {
    fn new(
        schema: SchemaRef,
        header: Vec<String>,
        rows: Vec<Vec<(String, ScalarValue)>>,
        batch_size: usize,
        context: String,
    ) -> Self {
        Self {
            schema,
            header,
            rows,
            next_row: 0,
            batch_size: batch_size.max(1),
            context,
        }
    }
}

impl Iterator for TextRowsRecordBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next_row >= self.rows.len() {
            return None;
        }
        let start = self.next_row;
        let end = start.saturating_add(self.batch_size).min(self.rows.len());
        self.next_row = end;
        Some(
            flat_rows_to_record_batch_with_schema(
                Arc::clone(&self.schema),
                &self.header,
                &self.rows[start..end],
                &self.context,
            )
            .map_err(|error| ArrowError::ComputeError(error.to_string())),
        )
    }
}

impl RecordBatchReader for TextRowsRecordBatchReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[derive(Debug)]
struct ParquetRowGroupReadTask {
    task_index: usize,
    row_groups: Vec<usize>,
}

#[cfg(any(test, not(feature = "vortex-write")))]
enum ParquetRowGroupReadResult {
    Batch(std::result::Result<RecordBatch, ArrowError>),
    TaskComplete,
    TaskError(ArrowError),
}

#[cfg(any(test, not(feature = "vortex-write")))]
struct ParquetRowGroupReadJob {
    task: ParquetRowGroupReadTask,
    sender: SyncSender<ParquetRowGroupReadResult>,
}

#[cfg(any(test, not(feature = "vortex-write")))]
struct ParquetRowGroupParallelRecordBatchReader {
    schema: SchemaRef,
    task_sender: Option<SyncSender<ParquetRowGroupReadJob>>,
    tasks: VecDeque<ParquetRowGroupReadTask>,
    receivers: VecDeque<(usize, Receiver<ParquetRowGroupReadResult>)>,
    workers: Vec<JoinHandle<()>>,
    task_window: usize,
}

#[cfg(any(test, not(feature = "vortex-write")))]
impl ParquetRowGroupParallelRecordBatchReader {
    fn new(
        path: &Path,
        source_identity: Option<Arc<SourceIdentity>>,
        schema: SchemaRef,
        tasks: Vec<ParquetRowGroupReadTask>,
        batch_size: usize,
        applied_parallelism: usize,
        reader_metadata: &parquet::arrow::arrow_reader::ArrowReaderMetadata,
    ) -> std::result::Result<Self, ArrowError> {
        let path = path.to_path_buf();
        let reader_metadata = reader_metadata.clone();
        Self::with_task_runner(schema, tasks, applied_parallelism, move |task, sender| {
            stream_parquet_row_group_batches(
                &path,
                source_identity.as_deref(),
                task.row_groups,
                batch_size,
                &reader_metadata,
                sender,
            )
        })
    }

    fn with_task_runner<F>(
        schema: SchemaRef,
        tasks: Vec<ParquetRowGroupReadTask>,
        applied_parallelism: usize,
        run: F,
    ) -> std::result::Result<Self, ArrowError>
    where
        F: Fn(
                ParquetRowGroupReadTask,
                &SyncSender<ParquetRowGroupReadResult>,
            ) -> std::result::Result<(), ArrowError>
            + Send
            + Sync
            + 'static,
    {
        Self::with_task_runner_and_spawner(
            schema,
            tasks,
            applied_parallelism,
            run,
            |index, worker| {
                thread::Builder::new()
                    .name(format!("shardloom-parquet-source-{index}"))
                    .spawn(worker)
            },
        )
    }

    fn with_task_runner_and_spawner<F>(
        schema: SchemaRef,
        tasks: Vec<ParquetRowGroupReadTask>,
        applied_parallelism: usize,
        run: F,
        mut spawn: impl FnMut(usize, Box<dyn FnOnce() + Send>) -> std::io::Result<JoinHandle<()>>,
    ) -> std::result::Result<Self, ArrowError>
    where
        F: Fn(
                ParquetRowGroupReadTask,
                &SyncSender<ParquetRowGroupReadResult>,
            ) -> std::result::Result<(), ArrowError>
            + Send
            + Sync
            + 'static,
    {
        let worker_count = applied_parallelism.max(1).min(tasks.len());
        let (task_sender, task_receiver) =
            mpsc::sync_channel::<ParquetRowGroupReadJob>(worker_count.max(1));
        let task_receiver = Arc::new(Mutex::new(task_receiver));
        let run = Arc::new(run);
        // Own the dispatcher and every handle before starting workers. Failed
        // startup (including unwinding) then closes the queue and joins all
        // already started workers through the same Drop path as a live reader.
        let mut reader = Self {
            schema,
            task_sender: Some(task_sender),
            tasks: tasks.into(),
            receivers: VecDeque::with_capacity(worker_count),
            workers: Vec::with_capacity(worker_count),
            task_window: worker_count,
        };
        for index in 0..worker_count {
            let worker_tasks = Arc::clone(&task_receiver);
            let run = Arc::clone(&run);
            reader.workers.push(
                spawn(
                    index,
                    Box::new(move || {
                        loop {
                            let job = {
                                let Ok(receiver) = worker_tasks.lock() else {
                                    break;
                                };
                                receiver.recv()
                            };
                            let Ok(job) = job else {
                                break;
                            };
                            let completion = match run(job.task, &job.sender) {
                                Ok(()) => ParquetRowGroupReadResult::TaskComplete,
                                Err(error) => ParquetRowGroupReadResult::TaskError(error),
                            };
                            if job.sender.send(completion).is_err() {
                                break;
                            }
                        }
                    }),
                )
                .map_err(|error| {
                    ArrowError::ComputeError(format!(
                        "Parquet row-group worker {index} could not start: {error}"
                    ))
                })?,
            );
        }
        reader.fill_task_window()?;
        Ok(reader)
    }

    fn fill_task_window(&mut self) -> std::result::Result<(), ArrowError> {
        // Keep both the task window and each task's output bounded. Draining a
        // shared channel into a reorder map defeats channel backpressure: later
        // tasks can otherwise buffer the entire source behind a slow first task.
        // Here, at most task_window * (queue_capacity + 1) decoded batches are
        // retained, including each worker's batch blocked in send. Parquet page
        // buffers and variable-width batch bytes are not covered by this bound.
        while self.receivers.len() < self.task_window {
            let Some(task) = self.tasks.pop_front() else {
                break;
            };
            let (sender, receiver) =
                mpsc::sync_channel(PARQUET_ROW_GROUP_RESULT_QUEUE_BATCHES_PER_WORKER);
            let task_index = task.task_index;
            self.task_sender
                .as_ref()
                .ok_or_else(|| {
                    ArrowError::ComputeError("Parquet task dispatcher is closed".to_string())
                })?
                .send(ParquetRowGroupReadJob { task, sender })
                .map_err(|_| {
                    ArrowError::ComputeError(
                        "Parquet row-group workers stopped before task dispatch".to_string(),
                    )
                })?;
            self.receivers.push_back((task_index, receiver));
        }
        Ok(())
    }

    fn close_and_join(&mut self) {
        // Disconnect every result sender before joining: any worker may be
        // blocked on a later task's full channel when an early task fails.
        self.receivers.clear();
        self.task_sender.take();
        self.tasks.clear();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

#[cfg(any(test, not(feature = "vortex-write")))]
impl Iterator for ParquetRowGroupParallelRecordBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let Some((task_index, receiver)) = self.receivers.front() else {
                self.close_and_join();
                return None;
            };
            match receiver.recv() {
                Ok(ParquetRowGroupReadResult::Batch(Ok(batch))) => return Some(Ok(batch)),
                Ok(
                    ParquetRowGroupReadResult::Batch(Err(error))
                    | ParquetRowGroupReadResult::TaskError(error),
                ) => {
                    self.close_and_join();
                    return Some(Err(error));
                }
                Ok(ParquetRowGroupReadResult::TaskComplete) => {
                    self.receivers.pop_front();
                    if let Err(error) = self.fill_task_window() {
                        self.close_and_join();
                        return Some(Err(error));
                    }
                }
                Err(_) => {
                    let task_index = *task_index;
                    self.close_and_join();
                    return Some(Err(ArrowError::ComputeError(format!(
                        "Parquet row-group parallel reader stopped before task {task_index} completed"
                    ))));
                }
            }
        }
    }
}

#[cfg(any(test, not(feature = "vortex-write")))]
impl RecordBatchReader for ParquetRowGroupParallelRecordBatchReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(any(test, not(feature = "vortex-write")))]
impl Drop for ParquetRowGroupParallelRecordBatchReader {
    fn drop(&mut self) {
        self.close_and_join();
    }
}

#[cfg(test)]
#[path = "universal_format_io_parquet_queue_tests.rs"]
mod parquet_queue_tests;

#[cfg(test)]
#[path = "universal_format_io_parquet_startup_tests.rs"]
mod parquet_startup_tests;

fn parquet_row_group_read_tasks(
    row_group_count: usize,
    row_group_rows: Option<&[usize]>,
    stream_batch_size: usize,
) -> Vec<ParquetRowGroupReadTask> {
    let Some(row_group_rows) = row_group_rows else {
        return fixed_parquet_row_group_read_tasks(row_group_count);
    };
    if row_group_rows.len() != row_group_count {
        return fixed_parquet_row_group_read_tasks(row_group_count);
    }
    let target_task_rows = stream_batch_size
        .max(PRODUCT_COLUMNAR_STREAM_RECORD_BATCH_ROWS)
        .saturating_mul(PARQUET_PARALLEL_TARGET_TASK_BATCH_MULTIPLE)
        .max(1);
    let mut tasks = Vec::new();
    let mut start = 0usize;
    while start < row_group_count {
        let mut end = start;
        let mut rows = 0usize;
        while end < row_group_count {
            let group_rows = row_group_rows[end].max(1);
            let group_count = end - start;
            if group_count > 0
                && (rows >= target_task_rows
                    || group_count >= PARQUET_PARALLEL_MAX_ROW_GROUPS_PER_TASK)
            {
                break;
            }
            rows = rows.saturating_add(group_rows);
            end += 1;
            if rows >= target_task_rows {
                break;
            }
        }
        if end == start {
            end += 1;
        }
        tasks.push(ParquetRowGroupReadTask {
            task_index: tasks.len(),
            row_groups: (start..end).collect(),
        });
        start = end;
    }
    tasks
}

fn fixed_parquet_row_group_read_tasks(row_group_count: usize) -> Vec<ParquetRowGroupReadTask> {
    let chunk_size = PARQUET_PARALLEL_ROW_GROUPS_PER_TASK.max(1);
    let task_count = row_group_count.div_ceil(chunk_size);
    let mut tasks = Vec::with_capacity(task_count);
    (0..row_group_count)
        .step_by(chunk_size)
        .enumerate()
        .for_each(|(task_index, start)| {
            let end = (start + chunk_size).min(row_group_count);
            tasks.push(ParquetRowGroupReadTask {
                task_index,
                row_groups: (start..end).collect(),
            });
        });
    tasks
}

fn parquet_row_group_task_row_ranges(
    tasks: &[ParquetRowGroupReadTask],
    row_group_ranges: Option<&[(usize, usize)]>,
) -> Option<Vec<(usize, usize)>> {
    let row_group_ranges = row_group_ranges?;
    tasks
        .iter()
        .map(|task| {
            let first = *task.row_groups.first()?;
            let last = *task.row_groups.last()?;
            let start = row_group_ranges.get(first)?.0;
            let end = row_group_ranges.get(last)?.1;
            Some((start, end))
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParquetRowGroupStreamMetadata {
    total_hint: Option<usize>,
    group_count: usize,
    group_rows: Option<Vec<usize>>,
    ranges: Option<Vec<(usize, usize)>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParquetRowGroupExtent {
    row_group_index: usize,
    row_count: Option<usize>,
    column_chunk_count: usize,
    compressed_bytes: u64,
    uncompressed_bytes: u64,
    byte_start: Option<u64>,
    byte_length: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParquetExtentPlan {
    row_groups: Vec<ParquetRowGroupExtent>,
    column_chunk_count: usize,
    column_chunk_byte_range_count: usize,
    dictionary_page_count: usize,
    statistics_count: usize,
    compressed_bytes: u64,
    uncompressed_bytes: u64,
    codec_counts: BTreeMap<String, usize>,
    column_chunk_sample: Vec<String>,
}

impl ParquetExtentPlan {
    fn memory_admitted_batch_rows(
        &self,
        field_count: usize,
        usual_rows: usize,
        batch_budget_bytes: u64,
    ) -> usize {
        let metadata_bytes_per_row = self
            .row_groups
            .iter()
            .filter_map(|group| {
                let rows = u64::try_from(group.row_count?).ok()?;
                (rows > 0).then(|| group.uncompressed_bytes.div_ceil(rows))
            })
            .max()
            .unwrap_or(0);
        let width_floor = u64::try_from(field_count)
            .unwrap_or(u64::MAX)
            .saturating_mul(8);
        // Parquet uncompressed sizes are encoded-page sizes, not decoded Arrow
        // capacity. Leave expansion headroom; actual post-decode admission still
        // guards skew and large values. This estimate is not an allocator limit.
        let estimated_bytes_per_row = metadata_bytes_per_row
            .max(width_floor)
            .max(1)
            .saturating_mul(4);
        let admitted = usize::try_from(batch_budget_bytes / estimated_bytes_per_row)
            .unwrap_or(usize::MAX)
            .max(1);
        if admitted >= usual_rows {
            usual_rows
        } else {
            1_usize << (usize::BITS - admitted.leading_zeros() - 1)
        }
    }

    fn from_metadata(metadata: &parquet::file::metadata::ParquetMetaData) -> Self {
        let mut row_groups = Vec::with_capacity(metadata.num_row_groups());
        let mut column_chunk_count = 0usize;
        let mut column_chunk_byte_range_count = 0usize;
        let mut dictionary_page_count = 0usize;
        let mut statistics_count = 0usize;
        let mut compressed_bytes = 0u64;
        let mut uncompressed_bytes = 0u64;
        let mut codec_counts = BTreeMap::new();
        let mut column_chunk_sample = Vec::new();

        for row_group_index in 0..metadata.num_row_groups() {
            let row_group = metadata.row_group(row_group_index);
            let row_count = usize::try_from(row_group.num_rows()).ok();
            let mut row_group_compressed_bytes = 0u64;
            let mut row_group_uncompressed_bytes = 0u64;
            let mut row_group_start: Option<u64> = None;
            let mut row_group_end: Option<u64> = None;

            for column_index in 0..row_group.num_columns() {
                let column = row_group.column(column_index);
                column_chunk_count = column_chunk_count.saturating_add(1);
                let column_compressed =
                    non_negative_i64_to_u64(column.compressed_size()).unwrap_or_default();
                let column_uncompressed =
                    non_negative_i64_to_u64(column.uncompressed_size()).unwrap_or_default();
                compressed_bytes = compressed_bytes.saturating_add(column_compressed);
                uncompressed_bytes = uncompressed_bytes.saturating_add(column_uncompressed);
                row_group_compressed_bytes =
                    row_group_compressed_bytes.saturating_add(column_compressed);
                row_group_uncompressed_bytes =
                    row_group_uncompressed_bytes.saturating_add(column_uncompressed);

                let codec = format!("{:?}", column.compression());
                *codec_counts.entry(codec.clone()).or_insert(0) += 1;
                if column.dictionary_page_offset().is_some() {
                    dictionary_page_count = dictionary_page_count.saturating_add(1);
                }
                if column.statistics().is_some() {
                    statistics_count = statistics_count.saturating_add(1);
                }
                if let Some((byte_start, byte_length)) = parquet_column_chunk_byte_range(column) {
                    column_chunk_byte_range_count = column_chunk_byte_range_count.saturating_add(1);
                    let byte_end = byte_start.saturating_add(byte_length);
                    row_group_start =
                        Some(row_group_start.map_or(byte_start, |start| start.min(byte_start)));
                    row_group_end = Some(row_group_end.map_or(byte_end, |end| end.max(byte_end)));
                    if column_chunk_sample.len() < PARQUET_EXTENT_PLAN_SAMPLE_LIMIT {
                        column_chunk_sample.push(format!(
                            "rg={row_group_index},col={column_index},path={},start={byte_start},len={byte_length},codec={codec}",
                            column.column_path().string()
                        ));
                    }
                }
            }

            row_groups.push(ParquetRowGroupExtent {
                row_group_index,
                row_count,
                column_chunk_count: row_group.num_columns(),
                compressed_bytes: row_group_compressed_bytes,
                uncompressed_bytes: row_group_uncompressed_bytes,
                byte_start: row_group_start,
                byte_length: row_group_start
                    .and_then(|start| row_group_end.map(|end| end.saturating_sub(start))),
            });
        }

        Self {
            row_groups,
            column_chunk_count,
            column_chunk_byte_range_count,
            dictionary_page_count,
            statistics_count,
            compressed_bytes,
            uncompressed_bytes,
            codec_counts,
            column_chunk_sample,
        }
    }

    fn stream_policy_fragment(&self, source_unit_byte_ranges: Option<&[(u64, u64)]>) -> String {
        format!(
            "parquet_extent_plan=footer_column_chunk_extents;parquet_extent_row_groups={};parquet_extent_row_groups_with_byte_ranges={};parquet_extent_column_chunks={};parquet_extent_column_chunks_with_byte_ranges={};parquet_extent_compressed_bytes={};parquet_extent_uncompressed_bytes={};parquet_extent_codec_summary={};parquet_extent_sample={};{}",
            self.row_groups.len(),
            self.row_group_byte_range_count(),
            self.column_chunk_count,
            self.column_chunk_byte_range_count,
            self.compressed_bytes,
            self.uncompressed_bytes,
            self.codec_summary(),
            self.column_chunk_sample_summary(),
            Self::source_unit_physical_fragment(source_unit_byte_ranges)
        )
    }

    fn dictionary_status_fragment(&self) -> String {
        format!(
            "parquet_extent_dictionary_pages={};parquet_extent_statistics={};parquet_extent_row_group_summary={}",
            self.dictionary_page_count,
            self.statistics_count,
            self.row_group_summary()
        )
    }

    fn row_group_byte_range_count(&self) -> usize {
        self.row_groups
            .iter()
            .filter(|row_group| row_group.byte_start.is_some() && row_group.byte_length.is_some())
            .count()
    }

    fn row_group_summary(&self) -> String {
        let mut parts = self
            .row_groups
            .iter()
            .take(PARQUET_EXTENT_PLAN_SAMPLE_LIMIT)
            .map(|row_group| {
                format!(
                    "rg={},rows={},chunks={},compressed_bytes={},uncompressed_bytes={},start={},len={}",
                    row_group.row_group_index,
                    row_group
                        .row_count
                        .map_or_else(|| "unknown".to_string(), |rows| rows.to_string()),
                    row_group.column_chunk_count,
                    row_group.compressed_bytes,
                    row_group.uncompressed_bytes,
                    row_group
                        .byte_start
                        .map_or_else(|| "unknown".to_string(), |start| start.to_string()),
                    row_group
                        .byte_length
                        .map_or_else(|| "unknown".to_string(), |length| length.to_string())
                )
            })
            .collect::<Vec<_>>();
        if self.row_groups.len() > PARQUET_EXTENT_PLAN_SAMPLE_LIMIT {
            parts.push(format!(
                "more={}",
                self.row_groups.len() - PARQUET_EXTENT_PLAN_SAMPLE_LIMIT
            ));
        }
        if parts.is_empty() {
            "none".to_string()
        } else {
            parts.join("|")
        }
    }

    fn row_group_byte_ranges(&self) -> Option<Vec<(u64, u64)>> {
        self.row_groups
            .iter()
            .map(|row_group| {
                Some((
                    row_group.byte_start?,
                    row_group.byte_start?.saturating_add(row_group.byte_length?),
                ))
            })
            .collect()
    }

    fn task_byte_ranges(&self, tasks: &[ParquetRowGroupReadTask]) -> Option<Vec<(u64, u64)>> {
        let row_group_ranges = self.row_group_byte_ranges()?;
        tasks
            .iter()
            .map(|task| {
                let mut start: Option<u64> = None;
                let mut end: Option<u64> = None;
                for row_group_index in &task.row_groups {
                    let (row_group_start, row_group_end) =
                        *row_group_ranges.get(*row_group_index)?;
                    start = Some(start.map_or(row_group_start, |value| value.min(row_group_start)));
                    end = Some(end.map_or(row_group_end, |value| value.max(row_group_end)));
                }
                Some((start?, end?))
            })
            .collect()
    }

    fn source_unit_physical_fragment(source_unit_byte_ranges: Option<&[(u64, u64)]>) -> String {
        let ranges = source_unit_byte_ranges.unwrap_or(&[]);
        let physical_bytes = ranges.iter().fold(0u64, |total, (start, end)| {
            total.saturating_add(end.saturating_sub(*start))
        });
        format!(
            "source_unit_interface=capillary_source_extents;source_unit_byte_range_count={};source_unit_physical_bytes={};source_unit_byte_range_sample={};source_unit_physical_source=file_local_range_read_eligible;source_unit_scheduler_wait_status=bounded_ordered_delivery;source_unit_decode_wait_status=measured_in_stream_source_pull_micros;source_unit_writer_starvation_status=surfaced_as_prepare_writer_backpressure_or_timer_overlap;source_unit_physical_bandwidth_status=derivable_from_source_bytes_and_prepare_source_hydration_millis",
            ranges.len(),
            physical_bytes,
            summarize_u64_ranges(ranges)
        )
    }

    fn codec_summary(&self) -> String {
        if self.codec_counts.is_empty() {
            return "none".to_string();
        }
        self.codec_counts
            .iter()
            .map(|(codec, count)| format!("{codec}:{count}"))
            .collect::<Vec<_>>()
            .join("|")
    }

    fn column_chunk_sample_summary(&self) -> String {
        if self.column_chunk_sample.is_empty() {
            "none".to_string()
        } else {
            self.column_chunk_sample.join("|")
        }
    }
}

fn non_negative_i64_to_u64(value: i64) -> Option<u64> {
    u64::try_from(value).ok()
}

fn parquet_column_chunk_byte_range(
    column: &parquet::file::metadata::ColumnChunkMetaData,
) -> Option<(u64, u64)> {
    let start = column
        .dictionary_page_offset()
        .unwrap_or_else(|| column.data_page_offset());
    let start = non_negative_i64_to_u64(start)?;
    let length = non_negative_i64_to_u64(column.compressed_size())?;
    Some((start, length))
}

fn summarize_u64_ranges(ranges: &[(u64, u64)]) -> String {
    if ranges.is_empty() {
        return "none".to_string();
    }
    let mut parts = ranges
        .iter()
        .take(PARQUET_EXTENT_PLAN_SAMPLE_LIMIT)
        .map(|(start, end)| format!("{start}..{end}"))
        .collect::<Vec<_>>();
    if ranges.len() > PARQUET_EXTENT_PLAN_SAMPLE_LIMIT {
        parts.push(format!(
            "more={}",
            ranges.len() - PARQUET_EXTENT_PLAN_SAMPLE_LIMIT
        ));
    }
    parts.join("|")
}

fn parquet_row_group_stream_metadata(
    metadata: &parquet::file::metadata::ParquetMetaData,
) -> ParquetRowGroupStreamMetadata {
    let row_count_hint = usize::try_from(metadata.file_metadata().num_rows()).ok();
    let row_group_count = metadata.num_row_groups();
    let mut row_group_offset = 0usize;
    let mut row_group_row_ranges = Vec::with_capacity(row_group_count);
    let mut row_group_rows = Vec::with_capacity(row_group_count);
    let mut row_group_ranges_exact = true;
    for row_group_index in 0..row_group_count {
        let Ok(row_group_row_count) =
            usize::try_from(metadata.row_group(row_group_index).num_rows())
        else {
            row_group_ranges_exact = false;
            break;
        };
        let Some(row_group_end) = row_group_offset.checked_add(row_group_row_count) else {
            row_group_ranges_exact = false;
            break;
        };
        row_group_row_ranges.push((row_group_offset, row_group_end));
        row_group_rows.push(row_group_row_count);
        row_group_offset = row_group_end;
    }
    ParquetRowGroupStreamMetadata {
        total_hint: row_count_hint,
        group_count: row_group_count,
        group_rows: row_group_ranges_exact.then_some(row_group_rows),
        ranges: row_group_ranges_exact.then_some(row_group_row_ranges),
    }
}

fn annotate_parquet_extent_plan_source(
    mut source: FlatLocalColumnarStreamSource,
    extent_plan: &ParquetExtentPlan,
    source_unit_byte_ranges: Option<&[(u64, u64)]>,
) -> FlatLocalColumnarStreamSource {
    source.source_stream_policy = format!(
        "{};{}",
        source.source_stream_policy,
        extent_plan.stream_policy_fragment(source_unit_byte_ranges)
    );
    source.source_dictionary_preservation_status = format!(
        "{};{}",
        source.source_dictionary_preservation_status,
        extent_plan.dictionary_status_fragment()
    );
    source
}

#[cfg(not(feature = "vortex-write"))]
fn parquet_row_group_source_parallelism_budget(requested_max_parallelism: usize) -> usize {
    crate::ingest_cpu_lanes::IngestCpuLanes::pipeline(requested_max_parallelism, usize::MAX)
        .source_workers()
}

#[cfg(any(test, not(feature = "vortex-write")))]
fn stream_parquet_row_group_batches(
    path: &Path,
    source_identity: Option<&SourceIdentity>,
    row_groups: Vec<usize>,
    batch_size: usize,
    reader_metadata: &parquet::arrow::arrow_reader::ArrowReaderMetadata,
    sender: &SyncSender<ParquetRowGroupReadResult>,
) -> std::result::Result<(), ArrowError> {
    let file =
        open_parquet_generation_file(path, source_identity).map_err(generation_arrow_error)?;
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::new_with_metadata(
        file,
        reader_metadata.clone(),
    );
    let reader = builder
        .with_batch_size(batch_size.max(1))
        .with_row_groups(row_groups)
        .build()
        .map_err(|error| ArrowError::ParquetError(error.to_string()))?;
    for batch in reader {
        let failed = batch.is_err();
        if sender
            .send(ParquetRowGroupReadResult::Batch(batch))
            .is_err()
            || failed
        {
            break;
        }
    }
    Ok(())
}

struct RowLimitRecordBatchReader<R> {
    inner: R,
    schema: SchemaRef,
    max_rows: usize,
    row_count: usize,
    path: String,
    source_label: &'static str,
    failed: bool,
}

impl<R> RowLimitRecordBatchReader<R>
where
    R: RecordBatchReader,
{
    fn new(inner: R, max_rows: usize, path: String, source_label: &'static str) -> Self {
        let schema = inner.schema();
        Self {
            inner,
            schema,
            max_rows,
            row_count: 0,
            path,
            source_label,
            failed: false,
        }
    }
}

impl<R> Iterator for RowLimitRecordBatchReader<R>
where
    R: RecordBatchReader,
{
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let batch = self.inner.next()?;
        match batch {
            Ok(batch) => {
                self.row_count =
                    if let Some(row_count) = self.row_count.checked_add(batch.num_rows()) {
                        row_count
                    } else {
                        self.failed = true;
                        return Some(Err(ArrowError::InvalidArgumentError(format!(
                            "local {} source '{}' row count overflowed usize",
                            self.source_label, self.path
                        ))));
                    };
                if self.row_count > self.max_rows {
                    self.failed = true;
                    return Some(Err(ArrowError::InvalidArgumentError(format!(
                        "local {} source '{}' exceeds the configured local source row budget of {}",
                        self.source_label, self.path, self.max_rows
                    ))));
                }
                Some(Ok(batch))
            }
            Err(error) => Some(Err(error)),
        }
    }
}

impl<R> RecordBatchReader for RowLimitRecordBatchReader<R>
where
    R: RecordBatchReader,
{
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

fn validate_known_stream_row_count(
    path: &Path,
    source_label: &str,
    row_count_hint: Option<usize>,
    max_rows: usize,
) -> Result<()> {
    if let Some(row_count) = row_count_hint
        && row_count > max_rows
    {
        return Err(ShardLoomError::InvalidOperation(format!(
            "local {source_label} source '{}' exceeds the configured local source row budget of {max_rows}",
            path.display()
        )));
    }
    Ok(())
}

fn contiguous_batch_row_ranges(row_count: usize, batch_size: usize) -> Vec<(usize, usize)> {
    if row_count == 0 {
        return Vec::new();
    }
    let batch_size = batch_size.max(1);
    (0..row_count)
        .step_by(batch_size)
        .map(|start| {
            let end = (start + batch_size).min(row_count);
            (start, end)
        })
        .collect()
}

fn flat_columnar_stream_source_from_reader(
    schema: &Schema,
    header: Vec<String>,
    materialized_columns: Vec<String>,
    reader_projection_columns: Vec<String>,
    row_count_hint: Option<usize>,
    stream_plan: &FlatColumnarStreamSourcePlan,
    reader: Box<dyn RecordBatchReader + Send>,
) -> FlatLocalColumnarStreamSource {
    let mut source = FlatLocalColumnarStreamSource {
        column_dtypes: source_schema_column_dtypes(schema),
        column_arrow_dtypes: source_schema_column_arrow_dtypes(schema),
        header,
        materialized_columns,
        reader_projection_columns,
        row_count_hint,
        record_batch_count_hint: stream_plan.record_batch_count_hint,
        source_stream_batch_size: stream_plan.stream_batch_size,
        source_stream_unit_count_hint: stream_plan.source_unit_count_hint,
        source_stream_unit_row_ranges: stream_plan.source_unit_row_ranges.clone(),
        source_stream_unit_hint_kind: stream_plan.source_unit_hint_kind.to_string(),
        source_stream_policy: stream_plan.stream_policy.to_string(),
        source_dictionary_preservation_status: stream_plan
            .dictionary_preservation_status
            .to_string(),
        ingest_executor_status: "serial_pull_reader".to_string(),
        ingest_executor_kind: "single_source_record_batch_reader".to_string(),
        ingest_executor_requested_parallelism: 1,
        ingest_executor_applied_parallelism: 1,
        ingest_executor_unit_count_hint: stream_plan
            .source_unit_count_hint
            .or(stream_plan.record_batch_count_hint),
        source_identities: Vec::new(),
        #[cfg(feature = "vortex-write")]
        ingest_runtime: None,
        embedded_derived_build_micros: new_embedded_derived_build_micros_counter(),
        first_batch_profile: None,
        reader,
    };
    source.source_dictionary_preservation_status = format!(
        "{};embedded_derived_columns=not_synthesized_source_native_columnar_adapter",
        source.source_dictionary_preservation_status
    );
    source
}

struct ParquetDictionarySchemaPlan {
    stream_schema: SchemaRef,
    schema_hint: Option<SchemaRef>,
    dictionary_preservation_status: &'static str,
}

#[cfg(test)]
fn parquet_dictionary_schema_plan(
    schema: &SchemaRef,
    row_count_hint: Option<usize>,
) -> ParquetDictionarySchemaPlan {
    parquet_dictionary_schema_plan_with_metadata(schema, row_count_hint, None)
}

fn parquet_dictionary_schema_plan_with_metadata(
    schema: &SchemaRef,
    row_count_hint: Option<usize>,
    metadata: Option<&parquet::file::metadata::ParquetMetaData>,
) -> ParquetDictionarySchemaPlan {
    if row_count_hint.is_some_and(|rows| rows >= PRODUCT_COLUMNAR_LARGE_STREAM_ROW_THRESHOLD) {
        let schema_hint = parquet_string_view_schema_hint(schema.as_ref());
        return ParquetDictionarySchemaPlan {
            stream_schema: schema_hint
                .as_ref()
                .map_or_else(|| Arc::clone(schema), Arc::clone),
            schema_hint,
            dictionary_preservation_status: "parquet_arrow_reader_uses_utf8_view_for_large_olap_text_zstd_artifact_size_guard",
        };
    }
    let schema_hint =
        parquet_dictionary_preserving_schema_hint_from_metadata(schema.as_ref(), metadata);
    let stream_schema = schema_hint
        .as_ref()
        .map_or_else(|| Arc::clone(schema), Arc::clone);
    let dictionary_preservation_status = if schema_hint.is_some() {
        "parquet_arrow_reader_requested_dictionary_preservation_for_string_derived_columns"
    } else {
        "parquet_arrow_reader_preserves_physical_columnar_values_when_provider_surfaces_dictionary"
    };
    ParquetDictionarySchemaPlan {
        stream_schema,
        schema_hint,
        dictionary_preservation_status,
    }
}

fn parquet_string_view_schema_hint(schema: &Schema) -> Option<SchemaRef> {
    let mut changed = false;
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            if matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8) {
                changed = true;
                // Preserve the logical string, nullability and field metadata.
                // Vortex imports these views directly into VarBinView arrays;
                // intake still copies and charges every referenced Arrow buffer.
                Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8View))
            } else {
                Arc::clone(field)
            }
        })
        .collect::<Vec<_>>();
    changed.then(|| Arc::new(Schema::new(fields).with_metadata(schema.metadata().clone())))
}

#[cfg(test)]
#[path = "universal_format_io_parquet_view_tests.rs"]
mod parquet_view_tests;

fn parquet_dictionary_preserving_schema_hint_from_metadata(
    schema: &Schema,
    metadata: Option<&parquet::file::metadata::ParquetMetaData>,
) -> Option<SchemaRef> {
    let metadata = metadata?;
    let profile =
        first_batch_profile::FirstBatchProfile::from_parquet_metadata(schema, Some(metadata));
    let mut changed = false;
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let source_column = field.name();
            let should_request_dictionary = is_utf8_arrow_dtype(field.data_type())
                && profile
                    .column(source_column)
                    .is_some_and(|col| col.parquet_dictionary_encoded && col.looks_like_url);
            if should_request_dictionary {
                changed = true;
                let value_type = parquet_dictionary_hint_utf8_value_type(field.data_type());
                Arc::new(
                    Field::new(
                        source_column,
                        DataType::Dictionary(Box::new(DataType::Int32), Box::new(value_type)),
                        field.is_nullable(),
                    )
                    .with_metadata(field.metadata().clone()),
                )
            } else {
                Arc::clone(field)
            }
        })
        .collect::<Vec<_>>();
    changed.then(|| Arc::new(Schema::new(fields).with_metadata(schema.metadata().clone())))
}

fn parquet_dictionary_hint_utf8_value_type(source_data_type: &DataType) -> DataType {
    if matches!(source_data_type, DataType::LargeUtf8) {
        DataType::LargeUtf8
    } else {
        DataType::Utf8
    }
}

/// Requests `Dictionary(Int32, Utf8 | LargeUtf8)` decoding for demanded Parquet
/// scans when every non-empty row group of a root string column uses
/// dictionary encoding, while leaving the logical source schema as `Utf8`.
#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
pub(crate) fn demanded_parquet_dictionary_schema_hint(
    schema: &Schema,
    metadata: &parquet::file::metadata::ParquetMetaData,
) -> Option<SchemaRef> {
    if metadata.num_row_groups() == 0 {
        return None;
    }
    let parquet_schema = metadata.file_metadata().schema_descr();
    let mut changed = false;
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            if !field.metadata().is_empty() || !is_utf8_arrow_dtype(field.data_type()) {
                return Arc::clone(field);
            }
            let leaves: Vec<usize> = (0..parquet_schema.num_columns())
                .filter(|&leaf| {
                    let column_desc = parquet_schema.column(leaf);
                    let parts = column_desc.path().parts();
                    parts.len() == 1 && parts[0] == *field.name()
                })
                .collect();
            if leaves.len() != 1 {
                return Arc::clone(field);
            }
            let leaf = leaves[0];
            let all_dict = metadata.row_groups().iter().all(|rg| {
                rg.num_rows() == 0 || {
                    let chunk = rg.column(leaf);
                    chunk.dictionary_page_offset().is_some()
                        || chunk.encodings().any(|encoding| {
                            matches!(
                                encoding,
                                parquet::basic::Encoding::PLAIN_DICTIONARY
                                    | parquet::basic::Encoding::RLE_DICTIONARY
                            )
                        })
                }
            });
            if all_dict {
                changed = true;
                let value_type = parquet_dictionary_hint_utf8_value_type(field.data_type());
                Arc::new(
                    Field::new(
                        field.name(),
                        DataType::Dictionary(Box::new(DataType::Int32), Box::new(value_type)),
                        field.is_nullable(),
                    )
                    .with_metadata(field.metadata().clone()),
                )
            } else {
                Arc::clone(field)
            }
        })
        .collect::<Vec<_>>();
    changed.then(|| Arc::new(Schema::new(fields).with_metadata(schema.metadata().clone())))
}

#[must_use]
pub fn with_embedded_derived_columns_columnar_stream_source(
    source: FlatLocalColumnarStreamSource,
) -> FlatLocalColumnarStreamSource {
    attach_embedded_derived_columns_to_stream_source(source, EmbeddedDerivedColumnMode::FullAdapter)
}

#[must_use]
pub fn with_source_native_embedded_derived_columns_columnar_stream_source(
    source: FlatLocalColumnarStreamSource,
) -> FlatLocalColumnarStreamSource {
    attach_embedded_derived_columns_to_stream_source(
        source,
        EmbeddedDerivedColumnMode::SourceNativeOnly,
    )
}

#[must_use]
pub fn with_source_native_lean_runtime_embedded_derived_columns_columnar_stream_source(
    source: FlatLocalColumnarStreamSource,
) -> FlatLocalColumnarStreamSource {
    attach_embedded_derived_columns_to_stream_source(
        source,
        EmbeddedDerivedColumnMode::SourceNativeLeanRuntime,
    )
}

fn attach_embedded_derived_columns_to_stream_source(
    mut source: FlatLocalColumnarStreamSource,
    mode: EmbeddedDerivedColumnMode,
) -> FlatLocalColumnarStreamSource {
    if let Some((output_schema, specs)) = prepare_embedded_derived_columns(&mut source, mode) {
        source.reader = Box::new(EmbeddedDerivedColumnRecordBatchReader {
            schema: output_schema,
            inner: source.reader,
            specs,
            embedded_derived_build_micros: Arc::clone(&source.embedded_derived_build_micros),
        });
    }
    source
}

fn prepare_embedded_derived_columns(
    source: &mut FlatLocalColumnarStreamSource,
    mode: EmbeddedDerivedColumnMode,
) -> Option<(SchemaRef, Vec<EmbeddedDerivedColumnSpec>)> {
    let input_schema = source.reader.schema();
    let specs = embedded_derived_column_specs_with_profile(
        input_schema.as_ref(),
        source.first_batch_profile.as_ref(),
        mode,
    );
    if specs.is_empty() {
        if matches!(mode, EmbeddedDerivedColumnMode::SourceNativeOnly) {
            source.source_dictionary_preservation_status = format!(
                "{};source_native_embedded_derived_columns=not_available_for_current_arrow_layout",
                source.source_dictionary_preservation_status
            );
        }
        return None;
    }
    let output_schema = embedded_derived_column_schema(input_schema.as_ref(), &specs);
    let output_schema = Arc::new(output_schema);
    for spec in &specs {
        source.header.push(spec.output_column.clone());
        source.materialized_columns.push(spec.output_column.clone());
        source
            .reader_projection_columns
            .push(spec.output_column.clone());
    }
    source.column_dtypes = source_schema_column_dtypes(output_schema.as_ref());
    source.column_arrow_dtypes = source_schema_column_arrow_dtypes(output_schema.as_ref());
    let base_dictionary_preservation_status =
        embedded_derived_status_without_not_synthesized_marker(
            &source.source_dictionary_preservation_status,
        );
    source.source_dictionary_preservation_status = format!(
        "{};embedded_derived_columns={};embedded_derived_column_mode={}",
        base_dictionary_preservation_status,
        specs
            .iter()
            .map(|spec| spec.output_column.as_str())
            .collect::<Vec<_>>()
            .join("|"),
        match mode {
            EmbeddedDerivedColumnMode::FullAdapter => "full_adapter",
            EmbeddedDerivedColumnMode::SourceNativeOnly => {
                "source_native_dictionary_or_typed_time_only"
            }
            EmbeddedDerivedColumnMode::SourceNativeLeanRuntime => {
                "source_native_lean_runtime_dictionary_or_typed_time_only"
            }
        }
    );
    Some((output_schema, specs))
}

fn embedded_derived_status_without_not_synthesized_marker(status: &str) -> String {
    let retained = status
        .split(';')
        .filter(|part| {
            *part != "embedded_derived_columns=not_synthesized_source_native_columnar_adapter"
        })
        .collect::<Vec<_>>();
    retained.join(";")
}

fn embedded_derived_column_schema(
    input_schema: &Schema,
    specs: &[EmbeddedDerivedColumnSpec],
) -> Schema {
    let mut fields = input_schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    for spec in specs {
        let source = input_schema.field(spec.source_index);
        // Direct typed minute builders propagate input nulls and either return
        // a value or fail. Row-code nullability does not prove dictionary-value
        // nullability; text parsing and other helpers keep their prior contract.
        let typed_null_preserving = matches!(
            spec.kind,
            EmbeddedDerivedColumnKind::ExtractMinute | EmbeddedDerivedColumnKind::DateTruncMinute
        ) && is_source_native_extract_minute_arrow_dtype(
            source.data_type(),
        );
        fields.push(Field::new(
            &spec.output_column,
            spec.output_data_type.clone(),
            source.is_nullable() || !typed_null_preserving,
        ));
    }
    Schema::new(fields)
}

#[cfg(test)]
fn embedded_derived_column_specs(
    schema: &Schema,
    mode: EmbeddedDerivedColumnMode,
) -> Vec<EmbeddedDerivedColumnSpec> {
    embedded_derived_column_specs_with_profile(schema, None, mode)
}

fn embedded_derived_column_specs_with_profile(
    schema: &Schema,
    profile: Option<&first_batch_profile::FirstBatchProfile>,
    mode: EmbeddedDerivedColumnMode,
) -> Vec<EmbeddedDerivedColumnSpec> {
    let mut specs = Vec::new();
    visit_embedded_derived_columns_with_profile(
        schema,
        profile,
        mode,
        |source_index, field, kind| {
            let source_column = field.name();
            let (output_column, output_data_type) = match kind {
                EmbeddedDerivedColumnKind::Utf8Length => (
                    shardloom_utf8_length_derived_column(source_column),
                    embedded_utf8_length_data_type(field.data_type()),
                ),
                EmbeddedDerivedColumnKind::UrlDomain => (
                    shardloom_url_domain_derived_column(source_column),
                    embedded_url_domain_data_type(field.data_type()),
                ),
                EmbeddedDerivedColumnKind::ExtractMinute => (
                    shardloom_extract_minute_derived_column(source_column),
                    DataType::UInt8,
                ),
                EmbeddedDerivedColumnKind::DateTruncMinute => (
                    shardloom_date_trunc_minute_derived_column(source_column),
                    DataType::Int64,
                ),
            };
            specs.push(EmbeddedDerivedColumnSpec {
                source_index,
                source_column: source_column.clone(),
                output_column,
                kind,
                output_data_type,
            });
        },
    );
    specs
}

// Allocation-free planning lets the admitted owner reserve before creating
// specs, output names, cloned fields or lookup structures. Preserve field/kind
// order and the existing escaped-name collision behavior.
fn visit_embedded_derived_columns_with_profile(
    schema: &Schema,
    profile: Option<&first_batch_profile::FirstBatchProfile>,
    mode: EmbeddedDerivedColumnMode,
    mut visit: impl FnMut(usize, &Field, EmbeddedDerivedColumnKind),
) {
    let has_existing_derived = schema
        .fields()
        .iter()
        .any(|field| is_shardloom_hidden_derived_column(field.name()));
    for (source_index, field) in schema.fields().iter().enumerate() {
        let source_column = field.name();
        if is_shardloom_hidden_derived_column(source_column) {
            continue;
        }
        let col_profile = profile.and_then(|p| p.column(source_column));
        let is_full_utf8_source = matches!(mode, EmbeddedDerivedColumnMode::FullAdapter)
            && is_utf8_arrow_dtype(field.data_type());
        let is_lean_runtime_utf8_source =
            matches!(mode, EmbeddedDerivedColumnMode::SourceNativeLeanRuntime)
                && is_utf8_arrow_dtype(field.data_type());
        let is_source_native_utf8_dictionary = is_dictionary_utf8_arrow_dtype(field.data_type());
        let utf8 =
            is_full_utf8_source || is_lean_runtime_utf8_source || is_source_native_utf8_dictionary;
        let (enable_utf8_len, enable_url_domain, enable_minute, enable_trunc) =
            if let Some(col) = col_profile {
                let time_candidate = col.is_native_timestamp
                    || col.looks_like_epoch_seconds
                    || (matches!(
                        mode,
                        EmbeddedDerivedColumnMode::FullAdapter
                            | EmbeddedDerivedColumnMode::SourceNativeLeanRuntime
                    ) && col.looks_like_timestamp_text);
                let minute = time_candidate
                    && is_extract_minute_arrow_dtype(field.data_type())
                    && (matches!(
                        mode,
                        EmbeddedDerivedColumnMode::FullAdapter
                            | EmbeddedDerivedColumnMode::SourceNativeLeanRuntime
                    ) || is_source_native_extract_minute_arrow_dtype(field.data_type()));
                let trunc = time_candidate
                    && is_date_trunc_minute_arrow_dtype(field.data_type())
                    && !is_utf8_arrow_dtype(field.data_type());
                (
                    utf8 && col.has_varied_or_long_utf8,
                    utf8 && col.looks_like_url,
                    minute,
                    trunc,
                )
            } else {
                let native_ts = matches!(field.data_type(), DataType::Timestamp(_, _));
                (
                    (matches!(mode, EmbeddedDerivedColumnMode::FullAdapter)
                        && is_utf8_arrow_dtype(field.data_type()))
                        || is_source_native_utf8_dictionary,
                    false,
                    native_ts,
                    native_ts,
                )
            };
        for (kind, enabled, prefix) in [
            (
                EmbeddedDerivedColumnKind::Utf8Length,
                enable_utf8_len,
                "__shardloom_derived_utf8_len_",
            ),
            (
                EmbeddedDerivedColumnKind::UrlDomain,
                enable_url_domain,
                "__shardloom_derived_url_domain_",
            ),
            (
                EmbeddedDerivedColumnKind::ExtractMinute,
                enable_minute,
                "__shardloom_derived_extract_minute_",
            ),
            (
                EmbeddedDerivedColumnKind::DateTruncMinute,
                enable_trunc,
                "__shardloom_derived_date_trunc_minute_",
            ),
        ] {
            if enabled
                && (!has_existing_derived
                    || !schema.fields().iter().any(|existing| {
                        existing.name().strip_prefix(prefix).is_some_and(|token| {
                            if source_column.is_empty() {
                                token == "column"
                            } else {
                                token.chars().eq(source_column.chars().map(|ch| {
                                    if ch.is_ascii_alphanumeric() || ch == '_' {
                                        ch
                                    } else {
                                        '_'
                                    }
                                }))
                            }
                        })
                    }))
            {
                visit(source_index, field, kind);
            }
        }
    }
}

fn append_embedded_derived_columns_to_batch(
    batch: &RecordBatch,
    schema: &SchemaRef,
    specs: &[EmbeddedDerivedColumnSpec],
) -> Result<RecordBatch> {
    let mut columns = batch.columns().to_vec();
    let mut spec_index = 0;
    while spec_index < specs.len() {
        let spec = &specs[spec_index];
        if let Some(next_spec) = specs.get(spec_index + 1)
            && spec.source_index == next_spec.source_index
            && spec.kind == EmbeddedDerivedColumnKind::Utf8Length
            && next_spec.kind == EmbeddedDerivedColumnKind::UrlDomain
        {
            let source = batch.column(spec.source_index);
            let (lengths, domains) = embedded_utf8_length_and_url_domain_arrays(source)?;
            columns.push(lengths);
            columns.push(domains);
            spec_index += 2;
            continue;
        }
        if let Some(next_spec) = specs.get(spec_index + 1)
            && spec.source_index == next_spec.source_index
            && spec.kind == EmbeddedDerivedColumnKind::ExtractMinute
            && next_spec.kind == EmbeddedDerivedColumnKind::DateTruncMinute
        {
            let source = batch.column(spec.source_index);
            let (minutes, minute_buckets) = embedded_extract_and_date_trunc_minute_arrays(source)?;
            columns.push(minutes);
            columns.push(minute_buckets);
            spec_index += 2;
            continue;
        }
        let source = batch.column(spec.source_index);
        let derived = embedded_derived_column_array(source, spec)?;
        columns.push(derived);
        spec_index += 1;
    }
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to append embedded derived column RecordBatch fields: {error}; no fallback execution was attempted"
        ))
    })
}

fn embedded_derived_column_array(
    source: &ArrayRef,
    spec: &EmbeddedDerivedColumnSpec,
) -> Result<ArrayRef> {
    match spec.kind {
        EmbeddedDerivedColumnKind::Utf8Length => {
            if let Some(values) = embedded_utf8_length_array_from_dictionary(source)? {
                return Ok(values);
            }
            embedded_utf8_length_array_from_utf8_rows(source)
        }
        EmbeddedDerivedColumnKind::UrlDomain => {
            if let Some(domains) = embedded_url_domain_array_from_dictionary(source)? {
                return Ok(domains);
            }
            embedded_url_domain_array_from_utf8_rows(source)
        }
        EmbeddedDerivedColumnKind::ExtractMinute => {
            let mut minutes = UInt8Builder::with_capacity(source.len());
            for row_index in 0..source.len() {
                match extract_minute_array_value(source, row_index)? {
                    Some(minute) => minutes.append_value(minute),
                    None => minutes.append_null(),
                }
            }
            Ok(Arc::new(minutes.finish()) as ArrayRef)
        }
        EmbeddedDerivedColumnKind::DateTruncMinute => {
            let mut minute_buckets = Int64Builder::with_capacity(source.len());
            for row_index in 0..source.len() {
                match date_trunc_minute_array_value(source, row_index)? {
                    Some(minute_bucket) => minute_buckets.append_value(minute_bucket),
                    None => minute_buckets.append_null(),
                }
            }
            Ok(Arc::new(minute_buckets.finish()) as ArrayRef)
        }
    }
}

fn embedded_utf8_length_and_url_domain_arrays(source: &ArrayRef) -> Result<(ArrayRef, ArrayRef)> {
    if let Some(derived) = embedded_utf8_length_and_url_domain_arrays_from_dictionary(source)? {
        return Ok(derived);
    }
    let mut lengths = EmbeddedUtf8LengthInt32Builder::with_source_len(source.len());
    let mut domains = EmbeddedUrlDomainInt32Builder::with_source_len(source.len());
    for row_index in 0..source.len() {
        if let Some(value) = utf8_array_value(source, row_index)? {
            lengths.append_length(usize_to_u32(value.len())?)?;
            domains.append_domain(crate::url_domain::shardloom_url_domain(value))?;
        } else {
            lengths.append_null();
            domains.append_null();
        }
    }
    Ok((lengths.finish()?, domains.finish()?))
}

fn embedded_utf8_length_array_from_utf8_rows(source: &ArrayRef) -> Result<ArrayRef> {
    let mut lengths = EmbeddedUtf8LengthInt32Builder::with_source_len(source.len());
    for row_index in 0..source.len() {
        if let Some(value) = utf8_array_value(source, row_index)? {
            lengths.append_length(usize_to_u32(value.len())?)?;
        } else {
            lengths.append_null();
        }
    }
    lengths.finish()
}

fn embedded_url_domain_array_from_utf8_rows(source: &ArrayRef) -> Result<ArrayRef> {
    let mut domains = EmbeddedUrlDomainInt32Builder::with_source_len(source.len());
    for row_index in 0..source.len() {
        if let Some(value) = utf8_array_value(source, row_index)? {
            domains.append_domain(crate::url_domain::shardloom_url_domain(value))?;
        } else {
            domains.append_null();
        }
    }
    domains.finish()
}

struct EmbeddedUtf8LengthInt32Builder {
    keys: Int32Builder,
    code_by_length: rustc_hash::FxHashMap<u32, i32>,
    lengths_by_code: UInt32Builder,
}

impl EmbeddedUtf8LengthInt32Builder {
    fn with_source_len(source_len: usize) -> Self {
        let mut code_by_length = rustc_hash::FxHashMap::<u32, i32>::default();
        code_by_length.reserve(embedded_utf8_length_code_capacity(source_len));
        Self {
            keys: Int32Builder::with_capacity(source_len),
            code_by_length,
            lengths_by_code: UInt32Builder::with_capacity(embedded_utf8_length_code_capacity(
                source_len,
            )),
        }
    }

    fn append_length(&mut self, length: u32) -> Result<()> {
        let length_code = if let Some(length_code) = self.code_by_length.get(&length) {
            *length_code
        } else {
            let length_code = i32::try_from(self.code_by_length.len()).map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "embedded UTF-8 length dictionary exceeded Int32 key width: {error}; no fallback execution was attempted"
                ))
            })?;
            self.lengths_by_code.append_value(length);
            self.code_by_length.insert(length, length_code);
            length_code
        };
        self.keys.append_value(length_code);
        Ok(())
    }

    fn append_null(&mut self) {
        self.keys.append_null();
    }

    fn finish(mut self) -> Result<ArrayRef> {
        let keys = self.keys.finish();
        let length_values = Arc::new(self.lengths_by_code.finish()) as ArrayRef;
        let lengths = DictionaryArray::<Int32Type>::try_new(keys, length_values)
            .map_err(|error| embedded_derived_column_arrow_error(&error))?;
        Ok(Arc::new(lengths) as ArrayRef)
    }
}

struct EmbeddedUrlDomainInt32Builder<'a> {
    keys: Int32Builder,
    domain_code_by_domain: rustc_hash::FxHashMap<&'a str, i32>,
    domains_by_code: StringBuilder,
}

impl<'a> EmbeddedUrlDomainInt32Builder<'a> {
    fn with_source_len(source_len: usize) -> Self {
        let mut domain_code_by_domain = rustc_hash::FxHashMap::<&'a str, i32>::default();
        domain_code_by_domain.reserve(embedded_url_domain_code_capacity(source_len));
        Self {
            keys: Int32Builder::with_capacity(source_len),
            domain_code_by_domain,
            domains_by_code: StringBuilder::with_capacity(
                source_len.min(4096),
                embedded_url_domain_bytes_capacity(source_len),
            ),
        }
    }

    fn append_domain(&mut self, domain: &'a str) -> Result<()> {
        let domain_code = if let Some(domain_code) = self.domain_code_by_domain.get(domain) {
            *domain_code
        } else {
            let domain_code = i32::try_from(self.domain_code_by_domain.len()).map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "embedded URL-domain row dictionary exceeded Int32 key width: {error}; no fallback execution was attempted"
                ))
            })?;
            self.domains_by_code.append_value(domain);
            self.domain_code_by_domain.insert(domain, domain_code);
            domain_code
        };
        self.keys.append_value(domain_code);
        Ok(())
    }

    fn append_null(&mut self) {
        self.keys.append_null();
    }

    fn finish(mut self) -> Result<ArrayRef> {
        let keys = self.keys.finish();
        let domain_values = Arc::new(self.domains_by_code.finish()) as ArrayRef;
        let domains = DictionaryArray::<Int32Type>::try_new(keys, domain_values)
            .map_err(|error| embedded_derived_column_arrow_error(&error))?;
        Ok(Arc::new(domains) as ArrayRef)
    }
}

fn embedded_extract_and_date_trunc_minute_arrays(
    source: &ArrayRef,
) -> Result<(ArrayRef, ArrayRef)> {
    if let Some(values) = source.as_any().downcast_ref::<Int8Array>() {
        return build_embedded_minute_arrays(
            values,
            |value| integer_second_minute_i64(i64::from(value)),
            |value| integer_second_date_trunc_minute_i64(i64::from(value)),
        );
    }
    if let Some(values) = source.as_any().downcast_ref::<Int16Array>() {
        return build_embedded_minute_arrays(
            values,
            |value| integer_second_minute_i64(i64::from(value)),
            |value| integer_second_date_trunc_minute_i64(i64::from(value)),
        );
    }
    if let Some(values) = source.as_any().downcast_ref::<Int32Array>() {
        return build_embedded_minute_arrays(
            values,
            |value| integer_second_minute_i64(i64::from(value)),
            |value| integer_second_date_trunc_minute_i64(i64::from(value)),
        );
    }
    if let Some(values) = source.as_any().downcast_ref::<Int64Array>() {
        return build_embedded_minute_arrays(
            values,
            integer_second_minute_i64,
            integer_second_date_trunc_minute_i64,
        );
    }
    if let Some(values) = source.as_any().downcast_ref::<UInt8Array>() {
        return build_embedded_minute_arrays(
            values,
            |value| integer_second_minute_u64(u64::from(value)),
            |value| integer_second_date_trunc_minute_u64(u64::from(value)),
        );
    }
    if let Some(values) = source.as_any().downcast_ref::<UInt16Array>() {
        return build_embedded_minute_arrays(
            values,
            |value| integer_second_minute_u64(u64::from(value)),
            |value| integer_second_date_trunc_minute_u64(u64::from(value)),
        );
    }
    if let Some(values) = source.as_any().downcast_ref::<UInt32Array>() {
        return build_embedded_minute_arrays(
            values,
            |value| integer_second_minute_u64(u64::from(value)),
            |value| integer_second_date_trunc_minute_u64(u64::from(value)),
        );
    }
    if let Some(values) = source.as_any().downcast_ref::<UInt64Array>() {
        return build_embedded_minute_arrays(
            values,
            integer_second_minute_u64,
            integer_second_date_trunc_minute_u64,
        );
    }
    if let Some(values) = source.as_any().downcast_ref::<TimestampSecondArray>() {
        return build_embedded_minute_arrays(
            values,
            integer_second_minute_i64,
            integer_second_date_trunc_minute_i64,
        );
    }
    if let Some(values) = source.as_any().downcast_ref::<TimestampMillisecondArray>() {
        return build_embedded_minute_arrays(values, timestamp_millis_minute, |value| {
            Ok(timestamp_millis_date_trunc_minute(value))
        });
    }
    if let Some(values) = source.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        return build_embedded_minute_arrays(values, timestamp_micros_minute, |value| {
            Ok(timestamp_micros_date_trunc_minute(value))
        });
    }
    if let Some(values) = source.as_any().downcast_ref::<TimestampNanosecondArray>() {
        return build_embedded_minute_arrays(values, timestamp_nanos_minute, |value| {
            Ok(timestamp_nanos_date_trunc_minute(value))
        });
    }
    Err(ShardLoomError::InvalidOperation(format!(
        "embedded minute-pair derived columns require a typed time-like Arrow array, got {:?}; no fallback execution was attempted",
        source.data_type()
    )))
}

fn build_embedded_minute_arrays<T, MinuteFn, BucketFn>(
    values: &PrimitiveArray<T>,
    minute: MinuteFn,
    minute_bucket: BucketFn,
) -> Result<(ArrayRef, ArrayRef)>
where
    T: ArrowPrimitiveType,
    MinuteFn: Fn(T::Native) -> u8,
    BucketFn: Fn(T::Native) -> Result<i64>,
{
    let mut minutes = UInt8Builder::with_capacity(values.len());
    let mut minute_buckets = Int64Builder::with_capacity(values.len());
    for row_index in 0..values.len() {
        if values.is_null(row_index) {
            minutes.append_null();
            minute_buckets.append_null();
        } else {
            let value = values.value(row_index);
            minutes.append_value(minute(value));
            minute_buckets.append_value(minute_bucket(value)?);
        }
    }
    Ok(finish_embedded_minute_arrays(minutes, minute_buckets))
}

fn finish_embedded_minute_arrays(
    mut minutes: UInt8Builder,
    mut minute_buckets: Int64Builder,
) -> (ArrayRef, ArrayRef) {
    (
        Arc::new(minutes.finish()) as ArrayRef,
        Arc::new(minute_buckets.finish()) as ArrayRef,
    )
}

fn embedded_derived_column_arrow_error(error: &ArrowError) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "embedded derived column dictionary build failed: {error}; no fallback execution was attempted"
    ))
}

fn embedded_utf8_length_and_url_domain_arrays_from_dictionary(
    source: &ArrayRef,
) -> Result<Option<(ArrayRef, ArrayRef)>> {
    macro_rules! try_dictionary_key_type {
        ($key_type:ty) => {
            if let Some(dictionary) = source.as_any().downcast_ref::<DictionaryArray<$key_type>>() {
                return embedded_utf8_length_and_url_domain_arrays_from_typed_dictionary(
                    dictionary,
                )
                .map(Some);
            }
        };
    }
    try_dictionary_key_type!(Int8Type);
    try_dictionary_key_type!(Int16Type);
    try_dictionary_key_type!(Int32Type);
    try_dictionary_key_type!(Int64Type);
    try_dictionary_key_type!(UInt8Type);
    try_dictionary_key_type!(UInt16Type);
    try_dictionary_key_type!(UInt32Type);
    try_dictionary_key_type!(UInt64Type);
    Ok(None)
}

fn embedded_utf8_length_and_url_domain_arrays_from_typed_dictionary<K>(
    dictionary: &DictionaryArray<K>,
) -> Result<(ArrayRef, ArrayRef)>
where
    K: ArrowDictionaryKeyType,
    K::Native: DictionaryKeyIndex,
{
    let values = dictionary.values();
    if !is_utf8_arrow_dtype(values.data_type()) {
        return Err(ShardLoomError::InvalidOperation(format!(
            "embedded URL metadata dictionary requires UTF-8 dictionary values, got {:?}; no fallback execution was attempted",
            values.data_type()
        )));
    }
    let values_have_nulls = values.null_count() > 0;
    let mut null_value_by_code = if values_have_nulls {
        Vec::with_capacity(values.len())
    } else {
        Vec::new()
    };
    let mut lengths_by_code = UInt32Builder::with_capacity(values.len());
    let mut domain_code_by_value_code = Vec::with_capacity(values.len());
    let mut domain_code_by_domain = rustc_hash::FxHashMap::<&str, K::Native>::default();
    domain_code_by_domain.reserve(embedded_url_domain_code_capacity(values.len()));
    let mut domains_by_code = StringBuilder::with_capacity(
        values.len().min(4096),
        embedded_url_domain_bytes_capacity(values.len()),
    );
    for value_index in 0..values.len() {
        if let Some(value) = utf8_array_value(values, value_index)? {
            if values_have_nulls {
                null_value_by_code.push(false);
            }
            lengths_by_code.append_value(usize_to_u32(value.len())?);
            let domain = crate::url_domain::shardloom_url_domain(value);
            let domain_code = if let Some(domain_code) = domain_code_by_domain.get(domain) {
                *domain_code
            } else {
                let domain_code =
                    K::Native::from_dictionary_key_index(domain_code_by_domain.len())?;
                domains_by_code.append_value(domain);
                domain_code_by_domain.insert(domain, domain_code);
                domain_code
            };
            domain_code_by_value_code.push(Some(domain_code));
        } else {
            null_value_by_code.push(true);
            lengths_by_code.append_value(0);
            domain_code_by_value_code.push(None);
        }
    }
    let length_values = Arc::new(lengths_by_code.finish()) as ArrayRef;
    let domain_values = Arc::new(domains_by_code.finish()) as ArrayRef;
    let length_keys = if values_have_nulls {
        dictionary_keys_with_null_value_codes_rewritten_to_null(
            dictionary,
            &null_value_by_code,
            "embedded URL metadata dictionary",
        )?
    } else {
        dictionary.keys().clone()
    };
    let lengths = DictionaryArray::<K>::try_new(length_keys, length_values)
        .map_err(|error| embedded_derived_column_arrow_error(&error))?;
    let domain_keys = dictionary_keys_remapped_to_derived_codes(
        dictionary,
        &domain_code_by_value_code,
        "embedded URL metadata compact domain dictionary",
    )?;
    let domains = DictionaryArray::<K>::try_new(domain_keys, domain_values)
        .map_err(|error| embedded_derived_column_arrow_error(&error))?;
    Ok((Arc::new(lengths) as ArrayRef, Arc::new(domains) as ArrayRef))
}

fn embedded_utf8_length_array_from_dictionary(source: &ArrayRef) -> Result<Option<ArrayRef>> {
    macro_rules! try_dictionary_key_type {
        ($key_type:ty) => {
            if let Some(dictionary) = source.as_any().downcast_ref::<DictionaryArray<$key_type>>() {
                return embedded_utf8_length_array_from_typed_dictionary(dictionary).map(Some);
            }
        };
    }
    try_dictionary_key_type!(Int8Type);
    try_dictionary_key_type!(Int16Type);
    try_dictionary_key_type!(Int32Type);
    try_dictionary_key_type!(Int64Type);
    try_dictionary_key_type!(UInt8Type);
    try_dictionary_key_type!(UInt16Type);
    try_dictionary_key_type!(UInt32Type);
    try_dictionary_key_type!(UInt64Type);
    Ok(None)
}

fn embedded_utf8_length_array_from_typed_dictionary<K>(
    dictionary: &DictionaryArray<K>,
) -> Result<ArrayRef>
where
    K: ArrowDictionaryKeyType,
    K::Native: DictionaryKeyIndex,
{
    let values = dictionary.values();
    if !is_utf8_arrow_dtype(values.data_type()) {
        return Err(ShardLoomError::InvalidOperation(format!(
            "embedded derived dictionary length requires UTF-8 dictionary values, got {:?}; no fallback execution was attempted",
            values.data_type()
        )));
    }
    let values_have_nulls = values.null_count() > 0;
    let mut null_value_by_code = if values_have_nulls {
        Vec::with_capacity(values.len())
    } else {
        Vec::new()
    };
    let mut lengths_by_code = UInt32Builder::with_capacity(values.len());
    for value_index in 0..values.len() {
        if let Some(value) = utf8_array_value(values, value_index)? {
            if values_have_nulls {
                null_value_by_code.push(false);
            }
            lengths_by_code.append_value(usize_to_u32(value.len())?);
        } else {
            null_value_by_code.push(true);
            lengths_by_code.append_value(0);
        }
    }
    let length_values = Arc::new(lengths_by_code.finish()) as ArrayRef;
    let length_keys = if values_have_nulls {
        dictionary_keys_with_null_value_codes_rewritten_to_null(
            dictionary,
            &null_value_by_code,
            "embedded derived dictionary length",
        )?
    } else {
        dictionary.keys().clone()
    };
    let derived = DictionaryArray::<K>::try_new(length_keys, length_values)
        .map_err(|error| embedded_derived_column_arrow_error(&error))?;
    Ok(Arc::new(derived) as ArrayRef)
}

fn dictionary_keys_with_null_value_codes_rewritten_to_null<K>(
    dictionary: &DictionaryArray<K>,
    null_value_by_code: &[bool],
    context: &str,
) -> Result<PrimitiveArray<K>>
where
    K: ArrowDictionaryKeyType,
    K::Native: DictionaryKeyIndex,
{
    let mut rewritten_keys = Vec::with_capacity(dictionary.len());
    for row_index in 0..dictionary.len() {
        if dictionary.is_null(row_index) {
            rewritten_keys.push(None);
            continue;
        }
        let code = dictionary_code_index(dictionary, row_index)?;
        if code >= null_value_by_code.len() {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} code {code} exceeded dictionary value count {}; no fallback execution was attempted",
                null_value_by_code.len()
            )));
        }
        if null_value_by_code[code] {
            rewritten_keys.push(None);
        } else {
            rewritten_keys.push(Some(dictionary.keys().value(row_index)));
        }
    }
    Ok(PrimitiveArray::<K>::from_iter(rewritten_keys))
}

fn embedded_url_domain_array_from_dictionary(source: &ArrayRef) -> Result<Option<ArrayRef>> {
    macro_rules! try_dictionary_key_type {
        ($key_type:ty) => {
            if let Some(dictionary) = source.as_any().downcast_ref::<DictionaryArray<$key_type>>() {
                return embedded_url_domain_array_from_typed_dictionary(dictionary).map(Some);
            }
        };
    }
    try_dictionary_key_type!(Int8Type);
    try_dictionary_key_type!(Int16Type);
    try_dictionary_key_type!(Int32Type);
    try_dictionary_key_type!(Int64Type);
    try_dictionary_key_type!(UInt8Type);
    try_dictionary_key_type!(UInt16Type);
    try_dictionary_key_type!(UInt32Type);
    try_dictionary_key_type!(UInt64Type);
    Ok(None)
}

fn embedded_url_domain_array_from_typed_dictionary<K>(
    dictionary: &DictionaryArray<K>,
) -> Result<ArrayRef>
where
    K: ArrowDictionaryKeyType,
    K::Native: DictionaryKeyIndex,
{
    let values = dictionary.values();
    if !is_utf8_arrow_dtype(values.data_type()) {
        return Err(ShardLoomError::InvalidOperation(format!(
            "embedded URL-domain dictionary requires UTF-8 dictionary values, got {:?}; no fallback execution was attempted",
            values.data_type()
        )));
    }
    let mut domain_code_by_value_code = Vec::with_capacity(values.len());
    let mut domain_code_by_domain = rustc_hash::FxHashMap::<&str, K::Native>::default();
    domain_code_by_domain.reserve(embedded_url_domain_code_capacity(values.len()));
    let mut domains = StringBuilder::with_capacity(
        values.len().min(4096),
        embedded_url_domain_bytes_capacity(values.len()),
    );
    for value_index in 0..values.len() {
        if let Some(value) = utf8_array_value(values, value_index)? {
            let domain = crate::url_domain::shardloom_url_domain(value);
            let domain_code = if let Some(domain_code) = domain_code_by_domain.get(domain) {
                *domain_code
            } else {
                let domain_code =
                    K::Native::from_dictionary_key_index(domain_code_by_domain.len())?;
                domains.append_value(domain);
                domain_code_by_domain.insert(domain, domain_code);
                domain_code
            };
            domain_code_by_value_code.push(Some(domain_code));
        } else {
            domain_code_by_value_code.push(None);
        }
    }
    let domain_values = Arc::new(domains.finish()) as ArrayRef;
    let domain_keys = dictionary_keys_remapped_to_derived_codes(
        dictionary,
        &domain_code_by_value_code,
        "embedded URL-domain compact dictionary",
    )?;
    let derived = DictionaryArray::<K>::try_new(domain_keys, domain_values)
        .map_err(|error| embedded_derived_column_arrow_error(&error))?;
    Ok(Arc::new(derived) as ArrayRef)
}

fn embedded_utf8_length_code_capacity(source_len: usize) -> usize {
    source_len.min(1024)
}

fn embedded_url_domain_code_capacity(source_dictionary_values: usize) -> usize {
    source_dictionary_values.min(4096)
}

fn embedded_url_domain_bytes_capacity(source_dictionary_values: usize) -> usize {
    embedded_url_domain_code_capacity(source_dictionary_values).saturating_mul(16)
}

fn dictionary_keys_remapped_to_derived_codes<K>(
    dictionary: &DictionaryArray<K>,
    derived_code_by_source_code: &[Option<K::Native>],
    context: &str,
) -> Result<PrimitiveArray<K>>
where
    K: ArrowDictionaryKeyType,
    K::Native: DictionaryKeyIndex,
{
    let mut remapped_keys = Vec::with_capacity(dictionary.len());
    for row_index in 0..dictionary.len() {
        if dictionary.is_null(row_index) {
            remapped_keys.push(None);
            continue;
        }
        let code = dictionary_code_index(dictionary, row_index)?;
        let derived_code = derived_code_by_source_code.get(code).ok_or_else(|| {
            ShardLoomError::InvalidOperation(format!(
                "{context} source code {code} exceeded dictionary value count {}; no fallback execution was attempted",
                derived_code_by_source_code.len()
            ))
        })?;
        remapped_keys.push(*derived_code);
    }
    Ok(PrimitiveArray::<K>::from_iter(remapped_keys))
}

trait DictionaryKeyIndex: Copy {
    fn dictionary_key_index(self) -> Result<usize>;
    fn from_dictionary_key_index(index: usize) -> Result<Self>;
}

macro_rules! impl_signed_dictionary_key_index {
    ($($key_type:ty),+ $(,)?) => {
        $(
            impl DictionaryKeyIndex for $key_type {
                fn dictionary_key_index(self) -> Result<usize> {
                    usize::try_from(self).map_err(|error| {
                        ShardLoomError::InvalidOperation(format!(
                            "embedded derived column dictionary code was negative or exceeded usize: {error}; no fallback execution was attempted"
                        ))
                    })
                }

                fn from_dictionary_key_index(index: usize) -> Result<Self> {
                    <$key_type>::try_from(index).map_err(|error| {
                        ShardLoomError::InvalidOperation(format!(
                            "embedded derived column dictionary domain code exceeded key width: {error}; no fallback execution was attempted"
                        ))
                    })
                }
            }
        )+
    };
}

macro_rules! impl_unsigned_dictionary_key_index {
    ($($key_type:ty),+ $(,)?) => {
        $(
            impl DictionaryKeyIndex for $key_type {
                fn dictionary_key_index(self) -> Result<usize> {
                    usize::try_from(self).map_err(|error| {
                        ShardLoomError::InvalidOperation(format!(
                            "embedded derived column dictionary code exceeded usize: {error}; no fallback execution was attempted"
                        ))
                    })
                }

                fn from_dictionary_key_index(index: usize) -> Result<Self> {
                    <$key_type>::try_from(index).map_err(|error| {
                        ShardLoomError::InvalidOperation(format!(
                            "embedded derived column dictionary domain code exceeded key width: {error}; no fallback execution was attempted"
                        ))
                    })
                }
            }
        )+
    };
}

impl_signed_dictionary_key_index!(i8, i16, i32, i64);
impl_unsigned_dictionary_key_index!(u8, u16, u32, u64);

fn dictionary_code_index<K>(dictionary: &DictionaryArray<K>, row_index: usize) -> Result<usize>
where
    K: ArrowDictionaryKeyType,
    K::Native: DictionaryKeyIndex,
{
    let code = dictionary.keys().value(row_index);
    code.dictionary_key_index()
}

fn utf8_array_value(array: &ArrayRef, row_index: usize) -> Result<Option<&str>> {
    if array.is_null(row_index) {
        return Ok(None);
    }
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        return Ok(Some(values.value(row_index)));
    }
    if let Some(values) = array.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(Some(values.value(row_index)));
    }
    if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        return Ok(Some(values.value(row_index)));
    }
    Err(ShardLoomError::InvalidOperation(format!(
        "embedded derived column requires a UTF-8 Arrow array, got {:?}; no fallback execution was attempted",
        array.data_type()
    )))
}

fn is_utf8_arrow_dtype(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_dictionary_utf8_arrow_dtype(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Dictionary(key, value)
            if is_arrow_dictionary_key_dtype(key.as_ref()) && is_utf8_arrow_dtype(value.as_ref())
    )
}

fn is_arrow_dictionary_key_dtype(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn embedded_url_domain_data_type(source_data_type: &DataType) -> DataType {
    if let DataType::Dictionary(key, value) = source_data_type
        && is_arrow_dictionary_key_dtype(key.as_ref())
        && is_utf8_arrow_dtype(value.as_ref())
    {
        return DataType::Dictionary(key.clone(), Box::new(DataType::Utf8));
    }
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
}

fn embedded_utf8_length_data_type(source_data_type: &DataType) -> DataType {
    if let DataType::Dictionary(key, value) = source_data_type
        && is_arrow_dictionary_key_dtype(key.as_ref())
        && is_utf8_arrow_dtype(value.as_ref())
    {
        return DataType::Dictionary(key.clone(), Box::new(DataType::UInt32));
    }
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::UInt32))
}

fn is_extract_minute_arrow_dtype(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Timestamp(_, _)
    )
}

fn is_source_native_extract_minute_arrow_dtype(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Timestamp(_, _)
    )
}

fn is_date_trunc_minute_arrow_dtype(data_type: &DataType) -> bool {
    is_source_native_extract_minute_arrow_dtype(data_type)
}

fn is_shardloom_hidden_derived_column(column: &str) -> bool {
    column.starts_with("__shardloom_derived_")
}

fn shardloom_utf8_length_derived_column(column: &str) -> String {
    format!(
        "__shardloom_derived_utf8_len_{}",
        shardloom_derived_column_token(column)
    )
}

fn shardloom_url_domain_derived_column(column: &str) -> String {
    format!(
        "__shardloom_derived_url_domain_{}",
        shardloom_derived_column_token(column)
    )
}

fn shardloom_extract_minute_derived_column(column: &str) -> String {
    format!(
        "__shardloom_derived_extract_minute_{}",
        shardloom_derived_column_token(column)
    )
}

fn shardloom_date_trunc_minute_derived_column(column: &str) -> String {
    format!(
        "__shardloom_derived_date_trunc_minute_{}",
        shardloom_derived_column_token(column)
    )
}

fn shardloom_derived_column_token(column: &str) -> String {
    let token = column
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect::<String>();
    if token.is_empty() {
        "column".to_string()
    } else {
        token
    }
}

fn usize_to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| {
        ShardLoomError::InvalidOperation(
            "embedded derived column byte length exceeded u32; no fallback execution was attempted"
                .to_string(),
        )
    })
}

fn extract_minute_array_value(array: &ArrayRef, row_index: usize) -> Result<Option<u8>> {
    if array.is_null(row_index) {
        return Ok(None);
    }
    if let Some(values) = array.as_any().downcast_ref::<Int8Array>() {
        return Ok(Some(integer_second_minute_i64(i64::from(
            values.value(row_index),
        ))));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int16Array>() {
        return Ok(Some(integer_second_minute_i64(i64::from(
            values.value(row_index),
        ))));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
        return Ok(Some(integer_second_minute_i64(i64::from(
            values.value(row_index),
        ))));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        return Ok(Some(integer_second_minute_i64(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt8Array>() {
        return Ok(Some(integer_second_minute_u64(u64::from(
            values.value(row_index),
        ))));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt16Array>() {
        return Ok(Some(integer_second_minute_u64(u64::from(
            values.value(row_index),
        ))));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt32Array>() {
        return Ok(Some(integer_second_minute_u64(u64::from(
            values.value(row_index),
        ))));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt64Array>() {
        return Ok(Some(integer_second_minute_u64(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<TimestampSecondArray>() {
        return Ok(Some(integer_second_minute_i64(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<TimestampMillisecondArray>() {
        return Ok(Some(timestamp_millis_minute(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        return Ok(Some(timestamp_micros_minute(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<TimestampNanosecondArray>() {
        return Ok(Some(timestamp_nanos_minute(values.value(row_index))));
    }
    if let Some(value) = utf8_array_value(array, row_index)? {
        return parse_timestamp_minute(value).map(Some).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "embedded extract-minute derived column requires parseable timestamp text; no fallback execution was attempted"
                    .to_string(),
            )
        });
    }
    Err(ShardLoomError::InvalidOperation(format!(
        "embedded extract-minute derived column requires a time-like Arrow array, got {:?}; no fallback execution was attempted",
        array.data_type()
    )))
}

fn date_trunc_minute_array_value(array: &ArrayRef, row_index: usize) -> Result<Option<i64>> {
    if array.is_null(row_index) {
        return Ok(None);
    }
    if let Some(values) = array.as_any().downcast_ref::<Int8Array>() {
        return Ok(Some(integer_second_date_trunc_minute_i64(i64::from(
            values.value(row_index),
        ))?));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int16Array>() {
        return Ok(Some(integer_second_date_trunc_minute_i64(i64::from(
            values.value(row_index),
        ))?));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
        return Ok(Some(integer_second_date_trunc_minute_i64(i64::from(
            values.value(row_index),
        ))?));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        return Ok(Some(integer_second_date_trunc_minute_i64(
            values.value(row_index),
        )?));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt8Array>() {
        return Ok(Some(integer_second_date_trunc_minute_u64(u64::from(
            values.value(row_index),
        ))?));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt16Array>() {
        return Ok(Some(integer_second_date_trunc_minute_u64(u64::from(
            values.value(row_index),
        ))?));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt32Array>() {
        return Ok(Some(integer_second_date_trunc_minute_u64(u64::from(
            values.value(row_index),
        ))?));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt64Array>() {
        return Ok(Some(integer_second_date_trunc_minute_u64(
            values.value(row_index),
        )?));
    }
    if let Some(values) = array.as_any().downcast_ref::<TimestampSecondArray>() {
        return Ok(Some(integer_second_date_trunc_minute_i64(
            values.value(row_index),
        )?));
    }
    if let Some(values) = array.as_any().downcast_ref::<TimestampMillisecondArray>() {
        return Ok(Some(timestamp_millis_date_trunc_minute(
            values.value(row_index),
        )));
    }
    if let Some(values) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        return Ok(Some(timestamp_micros_date_trunc_minute(
            values.value(row_index),
        )));
    }
    if let Some(values) = array.as_any().downcast_ref::<TimestampNanosecondArray>() {
        return Ok(Some(timestamp_nanos_date_trunc_minute(
            values.value(row_index),
        )));
    }
    Err(ShardLoomError::InvalidOperation(format!(
        "embedded date-trunc-minute derived column requires a typed time-like Arrow array, got {:?}; no fallback execution was attempted",
        array.data_type()
    )))
}

fn integer_second_minute_i64(value: i64) -> u8 {
    u8::try_from(value.rem_euclid(3600) / 60).expect("minute is in 0..60")
}

fn integer_second_minute_u64(value: u64) -> u8 {
    u8::try_from((value % 3600) / 60).expect("minute is in 0..60")
}

fn timestamp_micros_minute(value: i64) -> u8 {
    u8::try_from(value.div_euclid(60_000_000).rem_euclid(60)).expect("minute is in 0..60")
}

fn timestamp_millis_minute(value: i64) -> u8 {
    u8::try_from(value.div_euclid(60_000).rem_euclid(60)).expect("minute is in 0..60")
}

fn timestamp_nanos_minute(value: i64) -> u8 {
    u8::try_from(value.div_euclid(60_000_000_000).rem_euclid(60)).expect("minute is in 0..60")
}

fn integer_second_date_trunc_minute_i64(value: i64) -> Result<i64> {
    value.div_euclid(60).checked_mul(60).ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "embedded date-trunc-minute derived column exceeded int64 range; no fallback execution was attempted"
                .to_string(),
        )
    })
}

fn integer_second_date_trunc_minute_u64(value: u64) -> Result<i64> {
    let minute_bucket = (value / 60) * 60;
    i64::try_from(minute_bucket).map_err(|_| {
        ShardLoomError::InvalidOperation(
            "embedded date-trunc-minute derived column exceeded int64 range; no fallback execution was attempted"
                .to_string(),
        )
    })
}

fn timestamp_micros_date_trunc_minute(value: i64) -> i64 {
    value.div_euclid(60_000_000) * 60
}

fn timestamp_millis_date_trunc_minute(value: i64) -> i64 {
    value.div_euclid(60_000) * 60
}

fn timestamp_nanos_date_trunc_minute(value: i64) -> i64 {
    value.div_euclid(60_000_000_000) * 60
}

pub(super) fn parse_timestamp_minute(value: &str) -> Option<u8> {
    let time = value.split_once('T').map_or_else(
        || value.split_whitespace().nth(1),
        |(_date, time)| Some(time),
    )?;
    let minute = time.split(':').nth(1)?.parse::<u8>().ok()?;
    (minute < 60).then_some(minute)
}

/// Wrap a product columnar ingest source in a bounded Capillary prefetch
/// pipeline when safe.
///
/// This does not introduce a new execution engine. It only overlaps the
/// admitted source adapter's `RecordBatch` production with the Vortex writer's
/// consumption and preserves source order through a bounded channel.
/// # Errors
/// Rejects zero parallelism before pulling the source or starting its executor.
pub fn with_capillary_prefetch_columnar_stream_source(
    source: FlatLocalColumnarStreamSource,
    requested_max_parallelism: usize,
) -> Result<FlatLocalColumnarStreamSource> {
    with_capillary_prefetch_columnar_stream_source_controlled(
        source,
        requested_max_parallelism,
        &CancellationToken::default(),
    )
}

/// Apply the same prefetch policy with cooperative cancellation at each source
/// batch and in its shared native workers. Child teardown preserves the caller.
/// # Errors
/// Rejects zero parallelism or cancellation before source demand.
pub fn with_capillary_prefetch_columnar_stream_source_controlled(
    mut source: FlatLocalColumnarStreamSource,
    requested_max_parallelism: usize,
    cancellation: &CancellationToken,
) -> Result<FlatLocalColumnarStreamSource> {
    cancellation.check()?;
    if requested_max_parallelism == 0 {
        return Err(ShardLoomError::new("max_parallelism must be positive"));
    }
    source.reader = Box::new(ControlledColumnarReader {
        schema: source.reader.schema(),
        reader: Some(source.reader),
        cancellation: cancellation.clone(),
    });
    #[cfg(feature = "vortex-write")]
    if requested_max_parallelism > 1
        && source
            .ingest_runtime
            .as_ref()
            .is_some_and(|runtime| runtime.requested_parallelism() == 1)
    {
        // P1 is a direct pull reader with no queued source tasks or drivers.
        // The common adapter may safely admit this drained source at its final
        // public grant (including partition readers initially opened at P1).
        return with_shared_runtime_columnar_source(
            source,
            requested_max_parallelism,
            cancellation,
        );
    }
    if columnar_stream_source_already_has_capillary_executor(&source) {
        // Keep the existing owner, never wrap it in another source thread. A
        // stricter later request must still constrain conversion/writer lanes;
        // their admission rejects it if the existing source alone cannot fit.
        source.ingest_executor_requested_parallelism = source
            .ingest_executor_requested_parallelism
            .max(1)
            .min(requested_max_parallelism);
        return Ok(source);
    }
    #[cfg(feature = "vortex-write")]
    {
        with_shared_runtime_columnar_source(source, requested_max_parallelism, cancellation)
    }
    #[cfg(not(feature = "vortex-write"))]
    {
        Ok(with_dedicated_source_prefetch(
            source,
            requested_max_parallelism,
        ))
    }
}

struct ControlledColumnarReader {
    schema: SchemaRef,
    reader: Option<Box<dyn RecordBatchReader + Send>>,
    cancellation: CancellationToken,
}

impl Iterator for ControlledColumnarReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.reader.as_ref()?;
        if let Err(error) = self.cancellation.check() {
            self.reader.take();
            return Some(Err(ArrowError::ExternalError(Box::new(error))));
        }
        let result = self.reader.as_mut()?.next();
        if let Err(error) = self.cancellation.check() {
            self.reader.take();
            return Some(Err(ArrowError::ExternalError(Box::new(error))));
        }
        if result.as_ref().is_none_or(std::result::Result::is_err) {
            self.reader.take();
        }
        result
    }
}

impl RecordBatchReader for ControlledColumnarReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(not(feature = "vortex-write"))]
fn with_dedicated_source_prefetch(
    source: FlatLocalColumnarStreamSource,
    requested_max_parallelism: usize,
) -> FlatLocalColumnarStreamSource {
    let FlatLocalColumnarStreamSource {
        header,
        column_dtypes,
        column_arrow_dtypes,
        materialized_columns,
        reader_projection_columns,
        row_count_hint,
        record_batch_count_hint,
        source_stream_batch_size,
        source_stream_unit_count_hint,
        source_stream_unit_row_ranges,
        source_stream_unit_hint_kind,
        source_stream_policy,
        source_dictionary_preservation_status,
        ingest_executor_unit_count_hint,
        embedded_derived_build_micros,
        first_batch_profile,
        source_identities,
        reader,
        ..
    } = source;
    let source_parallelism_budget =
        columnar_prefetch_source_parallelism_budget(requested_max_parallelism);
    if source_parallelism_budget == 0 {
        return FlatLocalColumnarStreamSource {
            header,
            column_dtypes,
            column_arrow_dtypes,
            materialized_columns,
            reader_projection_columns,
            row_count_hint,
            record_batch_count_hint,
            source_stream_batch_size,
            source_stream_unit_count_hint,
            source_stream_unit_row_ranges,
            source_stream_unit_hint_kind,
            source_stream_policy,
            source_dictionary_preservation_status,
            ingest_executor_status: if requested_max_parallelism == 1 {
                "serial_pull_reader".to_string()
            } else {
                "serial_pull_reader_writer_slot_reserved".to_string()
            },
            ingest_executor_kind: if requested_max_parallelism == 1 {
                "single_source_record_batch_reader".to_string()
            } else {
                "single_source_record_batch_reader_with_writer_slot_reserved".to_string()
            },
            ingest_executor_requested_parallelism: requested_max_parallelism,
            ingest_executor_applied_parallelism: 1,
            ingest_executor_unit_count_hint,
            embedded_derived_build_micros,
            first_batch_profile,
            source_identities,
            reader,
        };
    }
    let unit_hint = ingest_executor_unit_count_hint.or(record_batch_count_hint);
    let applied_parallelism = unit_hint.map_or(source_parallelism_budget, |unit_count| {
        source_parallelism_budget.min(unit_count.max(1))
    });
    FlatLocalColumnarStreamSource {
        header,
        column_dtypes,
        column_arrow_dtypes,
        materialized_columns,
        reader_projection_columns,
        row_count_hint,
        record_batch_count_hint,
        source_stream_batch_size,
        source_stream_unit_count_hint,
        source_stream_unit_row_ranges,
        source_stream_unit_hint_kind,
        source_stream_policy,
        source_dictionary_preservation_status,
        ingest_executor_status: "bounded_capillary_prefetch_active".to_string(),
        ingest_executor_kind: "source_reader_to_vortex_writer_prefetch_pipeline".to_string(),
        ingest_executor_requested_parallelism: requested_max_parallelism,
        ingest_executor_applied_parallelism: applied_parallelism,
        ingest_executor_unit_count_hint: unit_hint,
        embedded_derived_build_micros,
        first_batch_profile,
        source_identities,
        reader: Box::new(CapillaryPrefetchRecordBatchReader::new(
            reader,
            applied_parallelism,
        )),
    }
}

#[cfg(feature = "vortex-write")]
fn with_shared_runtime_columnar_source(
    mut source: FlatLocalColumnarStreamSource,
    requested: usize,
    cancellation: &CancellationToken,
) -> Result<FlatLocalColumnarStreamSource> {
    let runtime = IngestRuntime::new(requested)?;
    if runtime.parallelism() > 1 {
        let schema = source.reader.schema();
        let reader = source.reader;
        source.reader = Box::new(crate::ingest_source::IngestSourceReader::new_controlled(
            schema,
            runtime.clone(),
            vec![Box::new(move || Ok(reader))],
            1,
            cancellation,
        ));
    }
    apply_shared_runtime_source_metadata(&mut source, runtime);
    Ok(source)
}

#[cfg(feature = "vortex-write")]
fn apply_shared_runtime_source_metadata(
    source: &mut FlatLocalColumnarStreamSource,
    runtime: IngestRuntime,
) {
    source.ingest_executor_status = "bounded_shared_runtime_source".to_string();
    source.ingest_executor_kind =
        "ordered_source_tasks_on_shared_native_ingest_runtime".to_string();
    source.ingest_executor_requested_parallelism = runtime.requested_parallelism();
    source.ingest_executor_applied_parallelism = 1;
    source.ingest_executor_unit_count_hint = source
        .ingest_executor_unit_count_hint
        .or(source.record_batch_count_hint);
    source.ingest_runtime = Some(runtime);
}

fn columnar_stream_source_already_has_capillary_executor(
    source: &FlatLocalColumnarStreamSource,
) -> bool {
    matches!(
        source.ingest_executor_status.as_str(),
        "bounded_capillary_prefetch_active"
            | "bounded_capillary_row_group_parallel_active"
            | "bounded_capillary_row_group_parallel_writer_budgeted"
            | "bounded_shared_runtime_source"
    )
}

#[cfg(not(feature = "vortex-write"))]
fn columnar_prefetch_source_parallelism_budget(requested_max_parallelism: usize) -> usize {
    // This adapter owns exactly one thread. Queue depth is not CPU parallelism.
    crate::ingest_cpu_lanes::IngestCpuLanes::pipeline(requested_max_parallelism, 1).source_workers()
}

/// Convert admitted local text scalar rows into a streaming Arrow source for
/// product Vortex ingest.
///
/// This is a Universal Ingest bridge, not a fallback engine: CSV/JSON/JSONL
/// adapters still own parsing and diagnostics, then the Vortex writer consumes
/// typed Arrow `RecordBatch` units through the same streaming path as columnar
/// source adapters.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the flat rows do not match
/// the declared schema or cannot be represented by the scoped Arrow/Vortex
/// provider boundary.
#[allow(clippy::too_many_arguments)]
pub fn stream_flat_text_rows_columnar_source(
    header: Vec<String>,
    column_dtypes: Vec<Option<LogicalDType>>,
    mut column_arrow_dtypes: Vec<Option<DataType>>,
    materialized_columns: Vec<String>,
    reader_projection_columns: Vec<String>,
    rows: Vec<Vec<(String, ScalarValue)>>,
    requested_batch_size: usize,
    source_format_label: &str,
) -> Result<FlatLocalColumnarStreamSource> {
    let batch_size = requested_batch_size.clamp(1, PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS);
    let stream_policy = typed_text_record_batch_stream_policy(batch_size);
    let row_count = rows.len();
    let context = format!("{source_format_label} Universal Ingest typed text RecordBatch");
    let schema = infer_flat_text_rows_record_batch_schema(
        &header,
        &column_dtypes,
        &column_arrow_dtypes,
        &rows,
        &context,
    )?;
    // Use the same inferred schema for empty streams, batches, and writer evidence.
    column_arrow_dtypes.clone_from(&source_schema_column_arrow_dtypes(schema.as_ref()));
    if rows.is_empty() {
        return Ok(attach_embedded_derived_columns_to_stream_source(
            FlatLocalColumnarStreamSource {
                header,
                column_dtypes,
                column_arrow_dtypes,
                materialized_columns,
                reader_projection_columns,
                row_count_hint: Some(0),
                record_batch_count_hint: Some(0),
                source_stream_batch_size: batch_size,
                source_stream_unit_count_hint: Some(0),
                source_stream_unit_row_ranges: Some(Vec::new()),
                source_stream_unit_hint_kind: "text_record_batch_count".to_string(),
                source_stream_policy: stream_policy.to_string(),
                source_dictionary_preservation_status:
                    "text_typed_column_builders_preserve_declared_types_no_source_dictionary"
                        .to_string(),
                ingest_executor_status: "serial_typed_text_record_batch_builder".to_string(),
                ingest_executor_kind: "text_rows_to_arrow_record_batch_reader".to_string(),
                ingest_executor_requested_parallelism: 1,
                ingest_executor_applied_parallelism: 1,
                ingest_executor_unit_count_hint: Some(0),
                source_identities: Vec::new(),
                #[cfg(feature = "vortex-write")]
                ingest_runtime: None,
                embedded_derived_build_micros: new_embedded_derived_build_micros_counter(),
                first_batch_profile: None,
                reader: Box::new(VecRecordBatchReader::new(schema, VecDeque::new())),
            },
            EmbeddedDerivedColumnMode::FullAdapter,
        ));
    }
    let first_batch_profile = Some(
        first_batch_profile::FirstBatchProfile::from_named_scalar_rows(schema.as_ref(), &rows),
    );
    let record_batch_count = row_count.div_ceil(batch_size);
    Ok(attach_embedded_derived_columns_to_stream_source(
        FlatLocalColumnarStreamSource {
            header: header.clone(),
            column_dtypes,
            column_arrow_dtypes,
            materialized_columns,
            reader_projection_columns,
            row_count_hint: Some(row_count),
            record_batch_count_hint: Some(record_batch_count),
            source_stream_batch_size: batch_size,
            source_stream_unit_count_hint: Some(record_batch_count),
            source_stream_unit_row_ranges: Some(contiguous_batch_row_ranges(row_count, batch_size)),
            source_stream_unit_hint_kind: "text_record_batch_count".to_string(),
            source_stream_policy: stream_policy.to_string(),
            source_dictionary_preservation_status:
                "text_typed_column_builders_preserve_declared_types_no_source_dictionary"
                    .to_string(),
            ingest_executor_status: "lazy_typed_text_record_batch_builder".to_string(),
            ingest_executor_kind: "lazy_text_rows_to_arrow_record_batch_reader".to_string(),
            ingest_executor_requested_parallelism: 1,
            ingest_executor_applied_parallelism: 1,
            ingest_executor_unit_count_hint: Some(record_batch_count),
            source_identities: Vec::new(),
            #[cfg(feature = "vortex-write")]
            ingest_runtime: None,
            embedded_derived_build_micros: new_embedded_derived_build_micros_counter(),
            first_batch_profile,
            reader: Box::new(TextRowsRecordBatchReader::new(
                schema, header, rows, batch_size, context,
            )),
        },
        EmbeddedDerivedColumnMode::FullAdapter,
    ))
}

/// Read a local Parquet file into flat scalar rows for scoped runtime smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Parquet reader cannot be constructed, a column has an unsupported nested
/// or decimal Arrow type, or the row count exceeds `max_rows`.
pub fn read_flat_parquet_source(path: &Path, max_rows: usize) -> Result<FlatLocalSourceTable> {
    let source = read_flat_parquet_columnar_source(path, max_rows)?;
    materialize_flat_columnar_source_to_scalar_table(&source, path, "Parquet")
}

/// Read a local Parquet file into columnar Arrow batches for scoped runtime smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Parquet reader cannot be constructed, or the row count exceeds
/// `max_rows`.
pub fn read_flat_parquet_columnar_source(
    path: &Path,
    max_rows: usize,
) -> Result<FlatLocalColumnarSource> {
    let file = open_local_source_file(path, "Parquet")?;
    let mut reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to create local Parquet source reader for '{}': {error}",
                path.display()
            ))
        })?
        .with_batch_size(max_rows.clamp(1, SCOPED_COMPAT_RECORD_BATCH_ROWS))
        .build()
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to build local Parquet source reader for '{}': {error}",
                path.display()
            ))
        })?;

    read_flat_record_batch_reader_columnar(&mut reader, path, "Parquet", max_rows)
}

/// Stream a local Parquet file as Arrow batches for product Vortex ingest.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Parquet reader cannot be constructed, or known file metadata exceeds
/// `max_rows`.
pub fn stream_flat_parquet_columnar_source(
    path: &Path,
    max_rows: usize,
) -> Result<FlatLocalColumnarStreamSource> {
    stream_flat_parquet_columnar_source_with_parallelism(path, max_rows, 1)
}

fn parquet_metadata_first_reader_options() -> parquet::arrow::arrow_reader::ArrowReaderOptions {
    // Embedded Arrow metadata carries duration, timezone and other logical
    // identities that Parquet's physical/logical columns cannot express alone.
    // Reading this footer metadata does not decode any row pages. The source
    // owner admits its bytes before parsing and validates the resulting schema.
    parquet::arrow::arrow_reader::ArrowReaderOptions::new()
}

fn parquet_reader_options_with_optional_schema_hint(
    schema_hint: Option<&SchemaRef>,
) -> parquet::arrow::arrow_reader::ArrowReaderOptions {
    let options = parquet_metadata_first_reader_options();
    if let Some(schema_hint) = schema_hint {
        options.with_schema(Arc::clone(schema_hint))
    } else {
        options
    }
}

fn parquet_stream_record_batch_reader(
    path: &Path,
    source_identity: Option<&SourceIdentity>,
    reader_metadata: &parquet::arrow::arrow_reader::ArrowReaderMetadata,
    batch_size: usize,
) -> Result<Box<dyn RecordBatchReader + Send>> {
    let file = open_parquet_generation_file(path, source_identity)?;
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::new_with_metadata(
        file,
        reader_metadata.clone(),
    );
    let reader = builder
        .with_batch_size(batch_size)
        .build()
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to build streaming local Parquet source reader for '{}': {error}",
                path.display()
            ))
        })?;
    Ok(Box::new(reader))
}

/// Stream a local Parquet file as Arrow batches using source-native row-group
/// work units when product ingest requests parallelism.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Parquet reader cannot be constructed, or known file metadata exceeds
/// `max_rows`.
#[allow(clippy::too_many_lines)]
pub fn stream_flat_parquet_columnar_source_with_parallelism(
    path: &Path,
    max_rows: usize,
    requested_max_parallelism: usize,
) -> Result<FlatLocalColumnarStreamSource> {
    stream_flat_parquet_columnar_source_with_batch_budget(
        path,
        max_rows,
        requested_max_parallelism,
        None,
    )
}

/// Size decoded Parquet batches before allocation using a metadata-based byte
/// estimate. `max_rows` remains a complete-source admission limit, not a batch
/// limit. Actual decoded/derived batch admission must still check owned bytes;
/// skew, dictionary expansion, and upstream allocations are not bounded by an estimate.
///
/// # Errors
/// Rejects zero batch budgets, invalid sources, and sources exceeding `max_rows`.
pub fn stream_flat_parquet_columnar_source_with_batch_budget(
    path: &Path,
    max_rows: usize,
    requested_max_parallelism: usize,
    batch_budget_bytes: Option<u64>,
) -> Result<FlatLocalColumnarStreamSource> {
    stream_flat_parquet_columnar_source_with_batch_budget_controlled(
        path,
        max_rows,
        requested_max_parallelism,
        batch_budget_bytes,
        &CancellationToken::default(),
    )
}

/// Open the same Parquet source under an existing cancellation owner.
/// # Errors
/// Returns source/admission errors or cancellation before opening or demanding data.
#[allow(clippy::too_many_lines)]
pub fn stream_flat_parquet_columnar_source_with_batch_budget_controlled(
    path: &Path,
    max_rows: usize,
    requested_max_parallelism: usize,
    batch_budget_bytes: Option<u64>,
    cancellation: &CancellationToken,
) -> Result<FlatLocalColumnarStreamSource> {
    cancellation.check()?;
    if requested_max_parallelism == 0 {
        return Err(ShardLoomError::new("max_parallelism must be positive"));
    }
    if batch_budget_bytes == Some(0) {
        return Err(ShardLoomError::InvalidOperation(
            "Parquet batch byte budget must be positive; no fallback execution was attempted"
                .to_string(),
        ));
    }
    #[cfg(unix)]
    let source_identity = Some(Arc::new(SourceIdentity::capture(path)?));
    // Preserve the existing compatibility-input route on platforms where the
    // resident generation contract cannot yet establish strong file identity.
    #[cfg(not(unix))]
    let source_identity: Option<Arc<SourceIdentity>> = None;
    let file = open_parquet_generation_file(path, source_identity.as_deref())?;
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new_with_options(
        file,
        parquet_metadata_first_reader_options(),
    )
    .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to create metadata-first streaming local Parquet source reader for '{}': {error}",
                path.display()
            ))
        })?;
    let schema = Arc::clone(builder.schema());
    cancellation.check()?;
    let header = source_schema_header(path, "Parquet", schema.as_ref())?;
    let row_group_metadata = parquet_row_group_stream_metadata(builder.metadata());
    let extent_plan = ParquetExtentPlan::from_metadata(builder.metadata());
    let schema_plan = parquet_dictionary_schema_plan_with_metadata(
        &schema,
        row_group_metadata.total_hint,
        Some(builder.metadata()),
    );
    let reader_metadata = parquet::arrow::arrow_reader::ArrowReaderMetadata::try_new(
        Arc::clone(builder.metadata()),
        parquet_reader_options_with_optional_schema_hint(schema_plan.schema_hint.as_ref()),
    )
    .map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to create metadata-reused local Parquet source reader state for '{}': {error}",
            path.display()
        ))
    })?;
    let row_count_hint = row_group_metadata.total_hint;
    if let Some(identity) = &source_identity {
        identity.validate()?;
    }
    validate_known_stream_row_count(path, "Parquet", row_count_hint, max_rows)?;
    let row_group_count = row_group_metadata.group_count;
    let mut stream_plan = FlatColumnarStreamSourcePlan::product_batches(
        max_rows,
        Some(row_group_count),
        "parquet_row_group_count",
        schema_plan.dictionary_preservation_status,
    );
    if let Some(bytes) = batch_budget_bytes {
        let rows = extent_plan.memory_admitted_batch_rows(
            schema.fields().len(),
            stream_plan.stream_batch_size,
            bytes,
        );
        if rows != stream_plan.stream_batch_size {
            stream_plan.stream_batch_size = rows;
            stream_plan.stream_policy = "product_columnar_metadata_budgeted_batches";
        }
    }
    stream_plan
        .source_unit_row_ranges
        .clone_from(&row_group_metadata.ranges);
    #[cfg(not(feature = "vortex-write"))]
    let source_parallelism_budget =
        parquet_row_group_source_parallelism_budget(requested_max_parallelism);
    #[cfg(feature = "vortex-write")]
    let runtime = IngestRuntime::new(requested_max_parallelism)?;
    #[cfg(feature = "vortex-write")]
    let source_parallelism_budget = runtime.parallelism();
    if requested_max_parallelism > 1 && row_group_count > 1 && source_parallelism_budget > 0 {
        let stream_batch_size = stream_plan.stream_batch_size;
        let tasks = parquet_row_group_read_tasks(
            row_group_count,
            row_group_metadata.group_rows.as_deref(),
            stream_batch_size,
        );
        let task_count = tasks.len();
        let applied_parallelism = source_parallelism_budget.min(task_count.max(1));
        stream_plan.source_unit_count_hint = Some(task_count);
        stream_plan.source_unit_hint_kind = "parquet_adaptive_row_group_task_count";
        stream_plan.source_unit_row_ranges =
            parquet_row_group_task_row_ranges(&tasks, row_group_metadata.ranges.as_deref());
        let task_byte_ranges = extent_plan.task_byte_ranges(&tasks);
        #[cfg(feature = "vortex-write")]
        let reader = {
            let factories = tasks
                .into_iter()
                .map(|task| {
                    let path = path.to_path_buf();
                    let identity = source_identity.clone();
                    let metadata = reader_metadata.clone();
                    let task_index = task.task_index;
                    Box::new(move || {
                        let file = open_parquet_generation_file(&path, identity.as_deref())
                            .map_err(generation_arrow_error)?;
                        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata)
                            .with_batch_size(stream_batch_size.max(1))
                            .with_row_groups(task.row_groups)
                            .build()
                            .map_err(|error| ArrowError::ParquetError(format!("Parquet source task {task_index}: {error}")))?;
                        Ok(Box::new(reader) as Box<dyn RecordBatchReader + Send>)
                    }) as crate::ingest_source::ReaderFactory
                })
                .collect();
            Box::new(crate::ingest_source::IngestSourceReader::new_controlled(
                Arc::clone(&schema_plan.stream_schema),
                runtime.clone(),
                factories,
                applied_parallelism,
                cancellation,
            )) as Box<dyn RecordBatchReader + Send>
        };
        #[cfg(not(feature = "vortex-write"))]
        let reader = Box::new(ParquetRowGroupParallelRecordBatchReader::new(
            path,
            source_identity.clone(),
            Arc::clone(&schema_plan.stream_schema),
            tasks,
            stream_batch_size,
            applied_parallelism,
            &reader_metadata,
        ).map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to start bounded Parquet source workers: {error}; no fallback execution was attempted"
            ))
        })?);
        let mut source = flat_columnar_stream_source_from_reader(
            schema_plan.stream_schema.as_ref(),
            header.clone(),
            header.clone(),
            header,
            row_count_hint,
            &stream_plan,
            reader,
        );
        source.source_stream_policy = format!(
            "{};parquet_ordered_task_window={applied_parallelism};parquet_result_queue_batches_per_task={PARQUET_ROW_GROUP_RESULT_QUEUE_BATCHES_PER_WORKER};parquet_max_retained_decoded_batches={};parquet_source_byte_bound=not_enforced_includes_unaccounted_provider_buffers",
            source.source_stream_policy,
            applied_parallelism
                .saturating_mul(PARQUET_ROW_GROUP_RESULT_QUEUE_BATCHES_PER_WORKER + 1),
        );
        source.ingest_executor_status =
            "bounded_capillary_row_group_parallel_writer_budgeted".to_string();
        source.ingest_executor_kind =
        "parquet_row_group_adaptive_coalesced_metadata_reused_reader_to_vortex_writer_with_writer_slot_reserved"
            .to_string();
        source.ingest_executor_requested_parallelism = requested_max_parallelism;
        source.ingest_executor_applied_parallelism = applied_parallelism;
        source.ingest_executor_unit_count_hint = Some(task_count);
        source.first_batch_profile = Some(
            first_batch_profile::FirstBatchProfile::from_parquet_metadata(
                schema_plan.stream_schema.as_ref(),
                Some(builder.metadata()),
            ),
        );
        #[cfg(feature = "vortex-write")]
        {
            source.ingest_runtime = Some(runtime);
            source.ingest_executor_status = "bounded_shared_runtime_source".to_string();
            source.ingest_executor_kind =
                "parquet_ordered_source_tasks_on_shared_native_ingest_runtime".to_string();
        }
        return Ok(generation_checked_parquet_source(
            annotate_parquet_extent_plan_source(source, &extent_plan, task_byte_ranges.as_deref()),
            source_identity,
        ));
    }
    let row_group_byte_ranges = extent_plan.row_group_byte_ranges();
    let reader = parquet_stream_record_batch_reader(
        path,
        source_identity.as_deref(),
        &reader_metadata,
        stream_plan.stream_batch_size,
    )?;
    let mut source = flat_columnar_stream_source_from_reader(
        schema_plan.stream_schema.as_ref(),
        header.clone(),
        header.clone(),
        header,
        row_count_hint,
        &stream_plan,
        reader,
    );
    source.first_batch_profile = Some(
        first_batch_profile::FirstBatchProfile::from_parquet_metadata(
            schema_plan.stream_schema.as_ref(),
            Some(builder.metadata()),
        ),
    );
    Ok(generation_checked_parquet_source(
        with_capillary_prefetch_columnar_stream_source_controlled(
            annotate_parquet_extent_plan_source(
                source,
                &extent_plan,
                row_group_byte_ranges.as_deref(),
            ),
            requested_max_parallelism,
            cancellation,
        )?,
        source_identity,
    ))
}

/// Read selected root columns from a local Parquet file into flat scalar rows.
///
/// The returned [`FlatLocalSourceTable::header`] remains the full source schema
/// so callers can keep binding and `SourceState` evidence tied to the original
/// input. Row maps contain only columns requested in `required_columns`.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Parquet reader cannot be constructed, a requested projected column has an
/// unsupported nested or decimal Arrow type, or the row count exceeds `max_rows`.
pub fn read_flat_parquet_source_with_projection(
    path: &Path,
    max_rows: usize,
    required_columns: &[String],
) -> Result<FlatLocalSourceTable> {
    let source =
        read_flat_parquet_columnar_source_with_projection(path, max_rows, required_columns)?;
    materialize_flat_columnar_source_to_scalar_table(&source, path, "Parquet")
}

/// Read selected root columns from a local Parquet file into columnar Arrow
/// batches.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Parquet reader cannot be constructed, or the row count exceeds
/// `max_rows`.
pub fn read_flat_parquet_columnar_source_with_projection(
    path: &Path,
    max_rows: usize,
    required_columns: &[String],
) -> Result<FlatLocalColumnarSource> {
    let file = open_local_source_file(path, "Parquet")?;
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to create local Parquet source reader for '{}': {error}",
                path.display()
            ))
        })?;
    let schema = builder.schema();
    let header = source_schema_header(path, "Parquet", schema.as_ref())?;
    let column_dtypes = source_schema_column_dtypes(schema.as_ref());
    let column_arrow_dtypes = source_schema_column_arrow_dtypes(schema.as_ref());
    let projection_indices = projection_indices_for_header(&header, required_columns);
    let projected_header = projection_header(&header, &projection_indices);
    let projection = parquet::arrow::ProjectionMask::roots(
        builder.parquet_schema(),
        projection_indices.iter().copied(),
    );
    let mut reader = builder
        .with_batch_size(max_rows.clamp(1, SCOPED_COMPAT_RECORD_BATCH_ROWS))
        .with_projection(projection)
        .build()
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to build local Parquet source reader for '{}': {error}",
                path.display()
            ))
        })?;

    read_flat_record_batch_reader_columnar_with_header(
        &mut reader,
        path,
        "Parquet",
        max_rows,
        header,
        column_dtypes,
        column_arrow_dtypes,
        &projected_header,
    )
}

/// Read a local Arrow IPC file into flat scalar rows for scoped runtime smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Arrow IPC reader cannot be constructed, a column has an unsupported
/// nested, decimal, dictionary, or union Arrow type, or the row count exceeds
/// `max_rows`.
pub fn read_flat_arrow_ipc_source(path: &Path, max_rows: usize) -> Result<FlatLocalSourceTable> {
    let source = read_flat_arrow_ipc_columnar_source(path, max_rows)?;
    materialize_flat_columnar_source_to_scalar_table(&source, path, "Arrow IPC")
}

/// Read a local Arrow IPC file into columnar Arrow batches for scoped runtime
/// smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Arrow IPC reader cannot be constructed, or the row count exceeds
/// `max_rows`.
pub fn read_flat_arrow_ipc_columnar_source(
    path: &Path,
    max_rows: usize,
) -> Result<FlatLocalColumnarSource> {
    let (mut reader, _) = open_arrow_ipc_reader(path, None)?;

    read_flat_record_batch_reader_columnar(&mut reader, path, "Arrow IPC", max_rows)
}

struct PeekedFirstBatchReader {
    schema: SchemaRef,
    first: Option<std::result::Result<RecordBatch, ArrowError>>,
    inner: Box<dyn RecordBatchReader + Send>,
}

impl PeekedFirstBatchReader {
    fn new(
        mut inner: Box<dyn RecordBatchReader + Send>,
    ) -> (Self, Option<first_batch_profile::FirstBatchProfile>) {
        let schema = inner.schema();
        let first = inner.next();
        let profile = match &first {
            Some(Ok(batch)) => Some(first_batch_profile::FirstBatchProfile::from_record_batch(
                batch,
            )),
            _ => None,
        };
        (
            Self {
                schema,
                first,
                inner,
            },
            profile,
        )
    }
}

impl Iterator for PeekedFirstBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.first.take().or_else(|| self.inner.next())
    }
}

impl RecordBatchReader for PeekedFirstBatchReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// Stream a local Arrow IPC file as Arrow batches for product Vortex ingest.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened
/// or the Arrow IPC reader cannot be constructed.
pub fn stream_flat_arrow_ipc_columnar_source(
    path: &Path,
    max_rows: usize,
) -> Result<FlatLocalColumnarStreamSource> {
    let (reader, batch_hint) = open_arrow_ipc_reader(path, None)?;
    let schema = reader.schema();
    let header = source_schema_header(path, "Arrow IPC", schema.as_ref())?;
    let stream_plan = FlatColumnarStreamSourcePlan::source_defined_batches(batch_hint);
    let limited: Box<dyn RecordBatchReader + Send> = Box::new(RowLimitRecordBatchReader::new(
        reader,
        max_rows,
        path.display().to_string(),
        "Arrow IPC",
    ));
    let (peeked_reader, first_batch_profile) = PeekedFirstBatchReader::new(limited);
    let mut source = flat_columnar_stream_source_from_reader(
        schema.as_ref(),
        header.clone(),
        header.clone(),
        header,
        None,
        &stream_plan,
        Box::new(peeked_reader),
    );
    source.first_batch_profile = first_batch_profile;
    Ok(source)
}

/// Read selected columns from a local Arrow IPC file into flat scalar rows.
///
/// The returned [`FlatLocalSourceTable::header`] remains the full source schema
/// while row maps contain only columns requested in `required_columns`.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Arrow IPC reader cannot be constructed, a requested projected column has
/// an unsupported nested, decimal, dictionary, or union Arrow type, or the row
/// count exceeds `max_rows`.
pub fn read_flat_arrow_ipc_source_with_projection(
    path: &Path,
    max_rows: usize,
    required_columns: &[String],
) -> Result<FlatLocalSourceTable> {
    let source =
        read_flat_arrow_ipc_columnar_source_with_projection(path, max_rows, required_columns)?;
    materialize_flat_columnar_source_to_scalar_table(&source, path, "Arrow IPC")
}

/// Read selected columns from a local Arrow IPC file into columnar Arrow
/// batches.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Arrow IPC reader cannot be constructed, or the row count exceeds
/// `max_rows`.
pub fn read_flat_arrow_ipc_columnar_source_with_projection(
    path: &Path,
    max_rows: usize,
    required_columns: &[String],
) -> Result<FlatLocalColumnarSource> {
    let (full_reader, _) = open_arrow_ipc_reader(path, None)?;
    let schema = full_reader.schema();
    let header = source_schema_header(path, "Arrow IPC", schema.as_ref())?;
    let column_dtypes = source_schema_column_dtypes(schema.as_ref());
    let column_arrow_dtypes = source_schema_column_arrow_dtypes(schema.as_ref());
    let projection_indices = projection_indices_for_header(&header, required_columns);
    let projected_header = projection_header(&header, &projection_indices);
    drop(full_reader);

    let (mut reader, _) = open_arrow_ipc_reader(path, Some(projection_indices))?;

    read_flat_record_batch_reader_columnar_with_header(
        &mut reader,
        path,
        "Arrow IPC",
        max_rows,
        header,
        column_dtypes,
        column_arrow_dtypes,
        &projected_header,
    )
}

// File and stream framing are variants of the same explicit codec boundary.
// A stream has no footer batch count; do not manufacture one from a sample.
#[allow(clippy::type_complexity)]
fn open_arrow_ipc_reader(
    path: &Path,
    projection: Option<Vec<usize>>,
) -> Result<(Box<dyn RecordBatchReader + Send>, Option<usize>)> {
    use std::io::{Read as _, Seek as _};
    let mut file = open_local_source_file(path, "Arrow IPC")?;
    let mut magic = [0_u8; 6];
    file.read_exact(&mut magic).map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "local Arrow IPC source '{}' has no framing header: {error}",
            path.display()
        ))
    })?;
    file.rewind().map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "local Arrow IPC source '{}' cannot rewind its framing header: {error}",
            path.display()
        ))
    })?;
    let failed = |error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to create local Arrow IPC source reader for '{}': {error}",
            path.display()
        ))
    };
    if magic == *b"ARROW1" {
        let reader = arrow_ipc::reader::FileReader::try_new(file, projection).map_err(failed)?;
        let batches = reader.num_batches();
        Ok((Box::new(reader), Some(batches)))
    } else {
        let reader = arrow_ipc::reader::StreamReader::try_new(file, projection).map_err(failed)?;
        Ok((Box::new(reader), None))
    }
}

/// Read a local Avro file into flat scalar rows for scoped runtime smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Avro reader cannot be constructed, a column has an unsupported nested,
/// logical, decimal, dictionary, or union Arrow type, or the row count exceeds
/// `max_rows`.
pub fn read_flat_avro_source(path: &Path, max_rows: usize) -> Result<FlatLocalSourceTable> {
    let source = read_flat_avro_columnar_source(path, max_rows)?;
    materialize_flat_columnar_source_to_scalar_table(&source, path, "Avro")
}

/// Read a local Avro file into columnar Arrow batches for scoped runtime
/// smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Avro reader cannot be constructed, or the row count exceeds `max_rows`.
pub fn read_flat_avro_columnar_source(
    path: &Path,
    max_rows: usize,
) -> Result<FlatLocalColumnarSource> {
    let file = open_local_source_file(path, "Avro")?;
    let mut reader = arrow_avro::reader::ReaderBuilder::new()
        .with_batch_size(max_rows.clamp(1, SCOPED_COMPAT_RECORD_BATCH_ROWS))
        .build(BufReader::new(file))
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to create local Avro source reader for '{}': {error}",
                path.display()
            ))
        })?;

    read_flat_record_batch_reader_columnar(&mut reader, path, "Avro", max_rows)
}

/// Stream a local Avro file as Arrow batches for product Vortex ingest.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened
/// or the Avro reader cannot be constructed.
pub fn stream_flat_avro_columnar_source(
    path: &Path,
    max_rows: usize,
) -> Result<FlatLocalColumnarStreamSource> {
    let file = open_local_source_file(path, "Avro")?;
    let stream_plan = FlatColumnarStreamSourcePlan::product_batches(
        max_rows,
        None,
        "avro_stream_record_batches_unknown_before_read",
        "avro_arrow_reader_typed_batches_preserved_dictionary_contract_not_declared",
    );
    let reader = arrow_avro::reader::ReaderBuilder::new()
        .with_batch_size(stream_plan.stream_batch_size)
        .build(BufReader::new(file))
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to create streaming local Avro source reader for '{}': {error}",
                path.display()
            ))
        })?;
    let schema = reader.schema();
    let header = source_schema_header(path, "Avro", schema.as_ref())?;
    Ok(flat_columnar_stream_source_from_reader(
        schema.as_ref(),
        header.clone(),
        header.clone(),
        header,
        None,
        &stream_plan,
        Box::new(RowLimitRecordBatchReader::new(
            reader,
            max_rows,
            path.display().to_string(),
            "Avro",
        )),
    ))
}

/// Read selected columns from a local Avro file into flat scalar rows.
///
/// The returned [`FlatLocalSourceTable::header`] remains the full source schema
/// while row maps contain only columns requested in `required_columns`.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Avro reader cannot be constructed, a requested projected column has an
/// unsupported nested, logical, decimal, dictionary, or union Arrow type, or the
/// row count exceeds `max_rows`.
pub fn read_flat_avro_source_with_projection(
    path: &Path,
    max_rows: usize,
    required_columns: &[String],
) -> Result<FlatLocalSourceTable> {
    let source = read_flat_avro_columnar_source_with_projection(path, max_rows, required_columns)?;
    materialize_flat_columnar_source_to_scalar_table(&source, path, "Avro")
}

/// Read selected columns from a local Avro file into columnar Arrow batches.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the Avro reader cannot be constructed, or the row count exceeds `max_rows`.
pub fn read_flat_avro_columnar_source_with_projection(
    path: &Path,
    max_rows: usize,
    required_columns: &[String],
) -> Result<FlatLocalColumnarSource> {
    let full_file = open_local_source_file(path, "Avro")?;
    let full_reader = arrow_avro::reader::ReaderBuilder::new()
        .with_batch_size(max_rows.clamp(1, SCOPED_COMPAT_RECORD_BATCH_ROWS))
        .build(BufReader::new(full_file))
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to create local Avro source reader for '{}': {error}",
                path.display()
            ))
        })?;
    let schema = full_reader.schema();
    let header = source_schema_header(path, "Avro", schema.as_ref())?;
    let column_dtypes = source_schema_column_dtypes(schema.as_ref());
    let column_arrow_dtypes = source_schema_column_arrow_dtypes(schema.as_ref());
    let projection_indices = projection_indices_for_header(&header, required_columns);
    let projected_header = projection_header(&header, &projection_indices);
    let (reader_projection_indices, reader_projection_columns) = if projection_indices.is_empty() {
        (vec![0], projection_header(&header, &[0]))
    } else {
        (projection_indices, projected_header.clone())
    };
    drop(full_reader);

    let file = open_local_source_file(path, "Avro")?;
    let mut reader = arrow_avro::reader::ReaderBuilder::new()
        .with_batch_size(max_rows.clamp(1, SCOPED_COMPAT_RECORD_BATCH_ROWS))
        .with_projection(reader_projection_indices)
        .build(BufReader::new(file))
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to create projected local Avro source reader for '{}': {error}",
                path.display()
            ))
        })?;

    read_flat_record_batch_reader_columnar_with_reader_projection(
        &mut reader,
        path,
        "Avro",
        max_rows,
        FlatColumnarReadSchema {
            header,
            column_dtypes,
            column_arrow_dtypes,
            materialized_columns: projected_header,
            reader_projection_columns,
        },
    )
}

/// Read a local ORC file into flat scalar rows for scoped runtime smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the ORC reader cannot be constructed, a column has an unsupported nested,
/// decimal, dictionary, or union Arrow type, or the row count exceeds
/// `max_rows`.
pub fn read_flat_orc_source(path: &Path, max_rows: usize) -> Result<FlatLocalSourceTable> {
    let source = read_flat_orc_columnar_source(path, max_rows)?;
    materialize_flat_columnar_source_to_scalar_table(&source, path, "ORC")
}

/// Read a local ORC file into columnar Arrow batches for scoped runtime smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the ORC reader cannot be constructed, or the row count exceeds `max_rows`.
pub fn read_flat_orc_columnar_source(
    path: &Path,
    max_rows: usize,
) -> Result<FlatLocalColumnarSource> {
    let file = open_local_source_file(path, "ORC")?;
    let mut reader = orc_rust::ArrowReaderBuilder::try_new(file)
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to create local ORC source reader for '{}': {error}",
                path.display()
            ))
        })?
        .with_batch_size(max_rows.clamp(1, SCOPED_COMPAT_RECORD_BATCH_ROWS))
        .build();

    read_flat_record_batch_reader_columnar(&mut reader, path, "ORC", max_rows)
}

/// Stream a local ORC file as Arrow batches for product Vortex ingest.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened
/// or the ORC reader cannot be constructed.
pub fn stream_flat_orc_columnar_source(
    path: &Path,
    max_rows: usize,
) -> Result<FlatLocalColumnarStreamSource> {
    let file = open_local_source_file(path, "ORC")?;
    let builder = orc_rust::ArrowReaderBuilder::try_new(file).map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to create streaming local ORC source reader for '{}': {error}",
            path.display()
        ))
    })?;
    let schema = builder.schema();
    let header = source_schema_header(path, "ORC", schema.as_ref())?;
    let stream_plan = FlatColumnarStreamSourcePlan::product_batches(
        max_rows,
        None,
        "orc_stream_record_batches_unknown_before_read",
        "orc_arrow_reader_typed_batches_preserved_dictionary_contract_not_declared",
    );
    let reader = builder
        .with_batch_size(stream_plan.stream_batch_size)
        .build();
    Ok(flat_columnar_stream_source_from_reader(
        schema.as_ref(),
        header.clone(),
        header.clone(),
        header,
        None,
        &stream_plan,
        Box::new(RowLimitRecordBatchReader::new(
            reader,
            max_rows,
            path.display().to_string(),
            "ORC",
        )),
    ))
}

/// Read selected root columns from a local ORC file into flat scalar rows.
///
/// The returned [`FlatLocalSourceTable::header`] remains the full source schema
/// while row maps contain only columns requested in `required_columns`.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the ORC reader cannot be constructed, a requested projected column has an
/// unsupported nested, decimal, dictionary, or union Arrow type, or the row
/// count exceeds `max_rows`.
pub fn read_flat_orc_source_with_projection(
    path: &Path,
    max_rows: usize,
    required_columns: &[String],
) -> Result<FlatLocalSourceTable> {
    let source = read_flat_orc_columnar_source_with_projection(path, max_rows, required_columns)?;
    materialize_flat_columnar_source_to_scalar_table(&source, path, "ORC")
}

/// Read selected root columns from a local ORC file into columnar Arrow
/// batches.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the file cannot be opened,
/// the ORC reader cannot be constructed, or the row count exceeds `max_rows`.
pub fn read_flat_orc_columnar_source_with_projection(
    path: &Path,
    max_rows: usize,
    required_columns: &[String],
) -> Result<FlatLocalColumnarSource> {
    let file = open_local_source_file(path, "ORC")?;
    let builder = orc_rust::ArrowReaderBuilder::try_new(file).map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to create local ORC source reader for '{}': {error}",
            path.display()
        ))
    })?;
    let schema = builder.schema();
    let header = source_schema_header(path, "ORC", schema.as_ref())?;
    let column_dtypes = source_schema_column_dtypes(schema.as_ref());
    let column_arrow_dtypes = source_schema_column_arrow_dtypes(schema.as_ref());
    let projection_indices = projection_indices_for_header(&header, required_columns);
    let projected_header = projection_header(&header, &projection_indices);
    let projection = orc_rust::projection::ProjectionMask::named_roots(
        builder.file_metadata().root_data_type(),
        &projected_header,
    );
    let mut reader = builder
        .with_batch_size(max_rows.clamp(1, SCOPED_COMPAT_RECORD_BATCH_ROWS))
        .with_projection(projection)
        .build();

    read_flat_record_batch_reader_columnar_with_header(
        &mut reader,
        path,
        "ORC",
        max_rows,
        header,
        column_dtypes,
        column_arrow_dtypes,
        &projected_header,
    )
}

fn read_flat_record_batch_reader_columnar<R>(
    reader: &mut R,
    path: &Path,
    source_label: &str,
    max_rows: usize,
) -> Result<FlatLocalColumnarSource>
where
    R: RecordBatchReader,
{
    let schema = reader.schema();
    let header = source_schema_header(path, source_label, schema.as_ref())?;
    let column_dtypes = source_schema_column_dtypes(schema.as_ref());
    let column_arrow_dtypes = source_schema_column_arrow_dtypes(schema.as_ref());
    let projected_header = header.clone();
    read_flat_record_batch_reader_columnar_with_header(
        reader,
        path,
        source_label,
        max_rows,
        header,
        column_dtypes,
        column_arrow_dtypes,
        &projected_header,
    )
}

#[allow(clippy::too_many_arguments)]
fn read_flat_record_batch_reader_columnar_with_header<R>(
    reader: &mut R,
    path: &Path,
    source_label: &str,
    max_rows: usize,
    header: Vec<String>,
    column_dtypes: Vec<Option<LogicalDType>>,
    column_arrow_dtypes: Vec<Option<DataType>>,
    projected_header: &[String],
) -> Result<FlatLocalColumnarSource>
where
    R: RecordBatchReader,
{
    let schema = FlatColumnarReadSchema {
        header,
        column_dtypes,
        column_arrow_dtypes,
        materialized_columns: projected_header.to_owned(),
        reader_projection_columns: projected_header.to_owned(),
    };
    read_flat_record_batch_reader_columnar_with_reader_projection(
        reader,
        path,
        source_label,
        max_rows,
        schema,
    )
}

fn read_flat_record_batch_reader_columnar_with_reader_projection<R>(
    reader: &mut R,
    path: &Path,
    source_label: &str,
    max_rows: usize,
    schema: FlatColumnarReadSchema,
) -> Result<FlatLocalColumnarSource>
where
    R: RecordBatchReader,
{
    if schema.column_dtypes.len() != schema.header.len() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "local {source_label} source '{}' produced {} source dtype hints for {} schema columns",
            path.display(),
            schema.column_dtypes.len(),
            schema.header.len()
        )));
    }
    if schema.column_arrow_dtypes.len() != schema.header.len() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "local {source_label} source '{}' produced {} source Arrow dtype hints for {} schema columns",
            path.display(),
            schema.column_arrow_dtypes.len(),
            schema.header.len()
        )));
    }
    let reader_schema = reader.schema();
    let mut batches = Vec::new();
    let mut row_count = 0usize;
    for batch in reader {
        let batch = batch.map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to read local {source_label} source batch from '{}': {error}",
                path.display()
            ))
        })?;
        if batch.num_columns() != schema.reader_projection_columns.len() {
            return Err(ShardLoomError::InvalidOperation(format!(
                "local {source_label} source '{}' changed projected column count between schema and batch",
                path.display(),
            )));
        }
        row_count = row_count.checked_add(batch.num_rows()).ok_or_else(|| {
            ShardLoomError::InvalidOperation(format!(
                "local {source_label} source '{}' row count overflowed usize",
                path.display()
            ))
        })?;
        if row_count > max_rows {
            return Err(ShardLoomError::InvalidOperation(format!(
                "local {source_label} source '{}' exceeds the configured local source row budget of {max_rows}",
                path.display()
            )));
        }
        batches.push(batch);
    }

    // Schema hints omit the root Field's nullability and metadata. Nested and
    // Float16 types require the actual schema through the same Arrow-to-Vortex
    // provider used for populated batches, even when a reader emits no batch.
    if batches.is_empty()
        && reader_schema.fields().iter().any(|field| {
            matches!(
                field.data_type(),
                DataType::Float16
                    | DataType::List(_)
                    | DataType::LargeList(_)
                    | DataType::FixedSizeList(..)
                    | DataType::Struct(_)
            ) || matches!(field.data_type(), DataType::Dictionary(_, values) if values.as_ref() == &DataType::Float16)
        })
    {
        batches.push(RecordBatch::new_empty(reader_schema));
    }

    Ok(FlatLocalColumnarSource {
        header: schema.header,
        column_dtypes: schema.column_dtypes,
        column_arrow_dtypes: schema.column_arrow_dtypes,
        materialized_columns: schema.materialized_columns,
        reader_projection_columns: schema.reader_projection_columns,
        batches,
        row_count,
    })
}

/// Materialize a scoped flat columnar local source into `ShardLoom` scalar rows.
///
/// This is an explicit compatibility boundary for caller-owned direct runtime
/// paths. It preserves the original source schema and reader projection
/// metadata in the returned table, but the rows are decoded scalar values for
/// ShardLoom-native expression evaluation rather than Arrow execution.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when any projected Arrow array
/// contains an unsupported type for the scoped local runtime.
pub fn materialize_flat_columnar_source_to_scalar_table(
    source: &FlatLocalColumnarSource,
    path: &Path,
    source_label: &str,
) -> Result<FlatLocalSourceTable> {
    let output_columns = source
        .materialized_columns
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let mut rows = Vec::with_capacity(source.row_count);
    for batch in &source.batches {
        for row_index in 0..batch.num_rows() {
            let mut row = BTreeMap::new();
            for (column, array) in source.reader_projection_columns.iter().zip(batch.columns()) {
                if !output_columns.contains(column.as_str()) {
                    continue;
                }
                row.insert(
                    column.clone(),
                    arrow_scalar_to_shardloom(
                        array.as_ref(),
                        row_index,
                        column,
                        path,
                        source_label,
                    )?,
                );
            }
            rows.push(row);
        }
    }

    Ok(FlatLocalSourceTable {
        header: source.header.clone(),
        column_dtypes: source.column_dtypes.clone(),
        column_arrow_dtypes: source.column_arrow_dtypes.clone(),
        reader_projection_columns: source.reader_projection_columns.clone(),
        rows,
    })
}

fn open_local_source_file(path: &Path, source_label: &str) -> Result<File> {
    File::open(path).map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to open local {source_label} source '{}': {error}",
            path.display()
        ))
    })
}

fn schema_field_names(schema: &Schema) -> Vec<String> {
    schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

fn source_schema_header(path: &Path, source_label: &str, schema: &Schema) -> Result<Vec<String>> {
    let header = schema_field_names(schema);
    if header.is_empty() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "local {source_label} source '{}' must contain at least one column",
            path.display()
        )));
    }
    let mut seen_columns = BTreeSet::new();
    for column in &header {
        if column.trim().is_empty() {
            return Err(ShardLoomError::InvalidOperation(format!(
                "local {source_label} source '{}' contains an empty column name",
                path.display()
            )));
        }
        if is_shardloom_hidden_derived_column(column) {
            return Err(reserved_hidden_derived_column_error(
                column,
                &format!("local {source_label} source '{}'", path.display()),
            ));
        }
        if !seen_columns.insert(column) {
            return Err(ShardLoomError::InvalidOperation(format!(
                "local {source_label} source '{}' contains duplicate column '{column}'",
                path.display()
            )));
        }
    }
    Ok(header)
}

fn source_schema_column_dtypes(schema: &Schema) -> Vec<Option<LogicalDType>> {
    schema
        .fields()
        .iter()
        .map(|field| source_schema_dtype_hint(field.data_type()))
        .collect()
}

fn source_schema_column_arrow_dtypes(schema: &Schema) -> Vec<Option<DataType>> {
    schema
        .fields()
        .iter()
        .map(|field| source_schema_arrow_dtype_hint(field.data_type()))
        .collect()
}

fn source_schema_dtype_hint(data_type: &DataType) -> Option<LogicalDType> {
    if let Some(dtype) = crate::temporal_arrow::dtype(data_type) {
        return Some(dtype.logical());
    }
    match data_type {
        DataType::Binary
        | DataType::LargeBinary
        | DataType::FixedSizeBinary(_)
        | DataType::BinaryView => Some(LogicalDType::Binary),
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _) => {
            Some(LogicalDType::List)
        }
        DataType::Struct(_) => Some(LogicalDType::Struct),
        DataType::Decimal128(precision, scale) => {
            let scale = u8::try_from(*scale).ok()?;
            (scale <= *precision)
                .then(|| LogicalDType::Extension(format!("decimal128({precision},{scale})")))
        }
        _ => None,
    }
}

fn source_schema_arrow_dtype_hint(data_type: &DataType) -> Option<DataType> {
    if crate::temporal_arrow::dtype(data_type).is_some() {
        return Some(data_type.clone());
    }
    match data_type {
        DataType::Boolean => Some(DataType::Boolean),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            Some(DataType::Int64)
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            Some(DataType::UInt64)
        }
        // Binary16 is an exact physical declaration. Scalar/text reconstruction
        // must reject it until that boundary supports preserving its width.
        DataType::Float16 => Some(DataType::Float16),
        DataType::Dictionary(_, values) if values.as_ref() == &DataType::Float16 => {
            Some(data_type.clone())
        }
        DataType::Float32 | DataType::Float64 => Some(DataType::Float64),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Some(DataType::Utf8),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::FixedSizeBinary(_)
        | DataType::BinaryView => Some(DataType::Binary),
        DataType::Date32 => Some(DataType::Date32),
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            Some(DataType::Timestamp(TimeUnit::Microsecond, None))
        }
        DataType::Decimal128(precision, scale) => {
            let scale_u8 = u8::try_from(*scale).ok()?;
            (scale_u8 <= *precision).then_some(DataType::Decimal128(*precision, *scale))
        }
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            let child = source_schema_arrow_dtype_hint(field.data_type())?;
            Some(DataType::List(Arc::new(Field::new_list_field(child, true))))
        }
        DataType::Struct(fields) => fields
            .iter()
            .map(|field| {
                let dtype = source_schema_arrow_dtype_hint(field.data_type())?;
                Some(Field::new(field.name(), dtype, true))
            })
            .collect::<Option<Vec<_>>>()
            .map(|fields| DataType::Struct(Fields::from(fields))),
        _ => None,
    }
}

struct FlatColumnarReadSchema {
    header: Vec<String>,
    column_dtypes: Vec<Option<LogicalDType>>,
    column_arrow_dtypes: Vec<Option<DataType>>,
    materialized_columns: Vec<String>,
    reader_projection_columns: Vec<String>,
}

fn projection_indices_for_header(header: &[String], required_columns: &[String]) -> Vec<usize> {
    let required = required_columns
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    header
        .iter()
        .enumerate()
        .filter_map(|(index, column)| required.contains(column.as_str()).then_some(index))
        .collect()
}

fn projection_header(header: &[String], projection_indices: &[usize]) -> Vec<String> {
    projection_indices
        .iter()
        .filter_map(|index| header.get(*index).cloned())
        .collect()
}

/// Encode flat scalar rows into local Parquet bytes for scoped runtime smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when column names are invalid,
/// row shapes do not match the declared columns, a column contains mixed scalar
/// families, or a value cannot be represented by the scoped Parquet sink.
pub fn encode_flat_parquet_rows(
    columns: &[String],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let batch = flat_rows_to_record_batch(columns, rows, "local Parquet output")?;
    encode_parquet_record_batch(&batch)
}

/// Encode flat scalar rows into local Parquet bytes with optional logical dtype hints.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when hints do not match the
/// declared columns or an admitted typed sink cannot preserve the hinted dtype.
pub fn encode_flat_parquet_rows_with_dtypes(
    columns: &[String],
    column_dtypes: &[Option<LogicalDType>],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let column_arrow_dtypes = vec![None; columns.len()];
    encode_flat_parquet_rows_with_arrow_dtypes(columns, column_dtypes, &column_arrow_dtypes, rows)
}

/// Encode flat scalar rows into local Parquet bytes with optional logical and
/// Arrow dtype hints.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when hints do not match the
/// declared columns or an admitted typed sink cannot preserve the hinted dtype.
pub fn encode_flat_parquet_rows_with_arrow_dtypes(
    columns: &[String],
    column_dtypes: &[Option<LogicalDType>],
    column_arrow_dtypes: &[Option<DataType>],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let batch = flat_rows_to_record_batch_with_dtypes(
        columns,
        column_dtypes,
        column_arrow_dtypes,
        rows,
        "local Parquet output",
    )?;
    encode_parquet_record_batch(&batch)
}

fn encode_parquet_record_batch(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut writer = parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), None)
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to create local Parquet output writer: {error}"
            ))
        })?;
    writer.write(batch).map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to write local Parquet output batch: {error}"
        ))
    })?;
    writer.into_inner().map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to close local Parquet output writer: {error}"
        ))
    })
}

/// Encode flat scalar rows into local Arrow IPC bytes for scoped runtime smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when column names are invalid,
/// row shapes do not match the declared columns, a column contains mixed scalar
/// families, or a value cannot be represented by the scoped Arrow IPC sink.
pub fn encode_flat_arrow_ipc_rows(
    columns: &[String],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let batch = flat_rows_to_record_batch(columns, rows, "local Arrow IPC output")?;
    encode_arrow_ipc_record_batch(&batch)
}

/// Encode flat scalar rows into local Arrow IPC bytes with optional logical dtype hints.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when hints do not match the
/// declared columns or an admitted typed sink cannot preserve the hinted dtype.
pub fn encode_flat_arrow_ipc_rows_with_dtypes(
    columns: &[String],
    column_dtypes: &[Option<LogicalDType>],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let column_arrow_dtypes = vec![None; columns.len()];
    encode_flat_arrow_ipc_rows_with_arrow_dtypes(columns, column_dtypes, &column_arrow_dtypes, rows)
}

/// Encode flat scalar rows into local Arrow IPC bytes with optional logical and
/// Arrow dtype hints.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when hints do not match the
/// declared columns or an admitted typed sink cannot preserve the hinted dtype.
pub fn encode_flat_arrow_ipc_rows_with_arrow_dtypes(
    columns: &[String],
    column_dtypes: &[Option<LogicalDType>],
    column_arrow_dtypes: &[Option<DataType>],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let batch = flat_rows_to_record_batch_with_dtypes(
        columns,
        column_dtypes,
        column_arrow_dtypes,
        rows,
        "local Arrow IPC output",
    )?;
    encode_arrow_ipc_record_batch(&batch)
}

fn encode_arrow_ipc_record_batch(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut writer = arrow_ipc::writer::FileWriter::try_new(Vec::new(), batch.schema().as_ref())
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to create local Arrow IPC output writer: {error}"
            ))
        })?;
    writer.write(batch).map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to write local Arrow IPC output batch: {error}"
        ))
    })?;
    writer.into_inner().map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to close local Arrow IPC output writer: {error}"
        ))
    })
}

/// Encode flat scalar rows into local Avro bytes for scoped runtime smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when column names are invalid,
/// row shapes do not match the declared columns, a column contains mixed scalar
/// families, or a value cannot be represented by the scoped Avro sink.
pub fn encode_flat_avro_rows(
    columns: &[String],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let column_dtypes = vec![None; columns.len()];
    encode_flat_avro_rows_with_dtypes(columns, &column_dtypes, rows)
}

/// Encode flat scalar rows into local Avro bytes with optional logical dtype hints.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when hints do not match the
/// declared columns or an admitted typed sink cannot preserve the hinted dtype.
pub fn encode_flat_avro_rows_with_dtypes(
    columns: &[String],
    column_dtypes: &[Option<LogicalDType>],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let column_arrow_dtypes = vec![None; columns.len()];
    encode_flat_avro_rows_with_arrow_dtypes(columns, column_dtypes, &column_arrow_dtypes, rows)
}

/// Encode flat scalar rows into local Avro bytes with optional logical and Arrow
/// dtype hints.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when hints do not match the
/// declared columns or an admitted typed sink cannot preserve the hinted dtype.
pub fn encode_flat_avro_rows_with_arrow_dtypes(
    columns: &[String],
    column_dtypes: &[Option<LogicalDType>],
    column_arrow_dtypes: &[Option<DataType>],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let batch = flat_rows_to_record_batch_with_dtypes(
        columns,
        column_dtypes,
        column_arrow_dtypes,
        rows,
        "local Avro output",
    )?;
    let mut writer =
        arrow_avro::writer::AvroWriter::new(Vec::new(), batch.schema().as_ref().clone()).map_err(
            |error| {
                ShardLoomError::InvalidOperation(format!(
                    "failed to create local Avro output writer: {error}"
                ))
            },
        )?;
    writer.write(&batch).map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to write local Avro output batch: {error}"
        ))
    })?;
    writer.finish().map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to finish local Avro output writer: {error}"
        ))
    })?;
    Ok(writer.into_inner())
}

/// Encode flat scalar rows into local ORC bytes for scoped runtime smokes.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when column names are invalid,
/// row shapes do not match the declared columns, a column contains mixed scalar
/// families, or a value cannot be represented by the scoped ORC sink.
pub fn encode_flat_orc_rows(
    columns: &[String],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let column_dtypes = vec![None; columns.len()];
    encode_flat_orc_rows_with_dtypes(columns, &column_dtypes, rows)
}

/// Encode flat scalar rows into local ORC bytes with optional logical dtype hints.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when hints do not match the
/// declared columns or an admitted typed sink cannot preserve the hinted dtype.
pub fn encode_flat_orc_rows_with_dtypes(
    columns: &[String],
    column_dtypes: &[Option<LogicalDType>],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let column_arrow_dtypes = vec![None; columns.len()];
    encode_flat_orc_rows_with_arrow_dtypes(columns, column_dtypes, &column_arrow_dtypes, rows)
}

/// Encode flat scalar rows into local ORC bytes with optional logical and Arrow
/// dtype hints.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when hints do not match the
/// declared columns, an admitted typed sink cannot preserve the hinted dtype, or
/// the scoped ORC writer path has not admitted the hinted type.
pub fn encode_flat_orc_rows_with_arrow_dtypes(
    columns: &[String],
    column_dtypes: &[Option<LogicalDType>],
    column_arrow_dtypes: &[Option<DataType>],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    let batch = flat_rows_to_record_batch_with_dtypes(
        columns,
        column_dtypes,
        column_arrow_dtypes,
        rows,
        "local ORC output",
    )?;
    let batch = translate_orc_record_batch(&batch)?;
    let buffer = SharedBufferWriter::default();
    let retained_buffer = buffer.clone();
    let mut writer = orc_rust::ArrowWriterBuilder::new(buffer, batch.schema())
        .try_build()
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to create local ORC output writer: {error}"
            ))
        })?;
    writer.write(&batch).map_err(|error| {
        ShardLoomError::InvalidOperation(format!("failed to write local ORC output batch: {error}"))
    })?;
    writer.close().map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "failed to close local ORC output writer: {error}"
        ))
    })?;
    Ok(retained_buffer.into_bytes())
}

fn orc_conversion_error(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "local ORC output: {message}; no fallback execution was attempted"
    ))
}

#[cfg(test)]
mod orc_output_admission_tests {
    use super::*;

    #[test]
    fn unsigned_orc_values_are_checked_before_provider_conversion() {
        let columns = vec!["id".to_string()];
        for rows in [
            vec![],
            vec![vec![("id".into(), ScalarValue::Null)]],
            vec![vec![("id".into(), ScalarValue::UInt64(i64::MAX as u64))]],
        ] {
            let bytes =
                encode_flat_orc_rows_with_dtypes(&columns, &[Some(LogicalDType::UInt64)], &rows)
                    .unwrap();
            assert!(bytes.starts_with(b"ORC"));
        }
        let rows = vec![vec![("id".into(), ScalarValue::UInt64(u64::MAX))]];
        let error =
            encode_flat_orc_rows_with_dtypes(&columns, &[Some(LogicalDType::UInt64)], &rows)
                .unwrap_err();
        assert!(error.to_string().contains("above i64::MAX"));
        let batch = RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
            "duration",
            DataType::Duration(TimeUnit::Microsecond),
            true,
        )])));
        assert!(
            translate_orc_record_batch(&batch)
                .unwrap_err()
                .to_string()
                .contains("unsupported writer dtype")
        );
    }
}

pub(crate) fn translate_orc_record_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    orc_translation::batch(batch)
}

fn flat_rows_to_record_batch(
    columns: &[String],
    rows: &[Vec<(String, ScalarValue)>],
    context: &str,
) -> Result<RecordBatch> {
    let column_dtypes = vec![None; columns.len()];
    let column_arrow_dtypes = vec![None; columns.len()];
    flat_rows_to_record_batch_with_dtypes(
        columns,
        &column_dtypes,
        &column_arrow_dtypes,
        rows,
        context,
    )
}

/// Build an Arrow `RecordBatch` from ordered flat scalar rows and explicit dtype hints.
///
/// This is used by scoped Universal Ingest adapters that parse small streaming
/// batches themselves but still need `ShardLoom`'s canonical scalar-to-Arrow
/// conversion, nullability, and no-fallback diagnostics. Callers should pass a
/// bounded batch, not a whole large source.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when columns, dtype hints, or
/// scalar values cannot be represented by the admitted Arrow/Vortex boundary.
pub fn flat_rows_to_record_batch_with_dtypes(
    columns: &[String],
    column_dtypes: &[Option<LogicalDType>],
    column_arrow_dtypes: &[Option<DataType>],
    rows: &[Vec<(String, ScalarValue)>],
    context: &str,
) -> Result<RecordBatch> {
    validate_flat_columns(columns, context)?;
    if column_dtypes.len() != columns.len() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{context} declared {} column dtype hints for {} columns",
            column_dtypes.len(),
            columns.len()
        )));
    }
    if column_arrow_dtypes.len() != columns.len() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{context} declared {} column Arrow dtype hints for {} columns",
            column_arrow_dtypes.len(),
            columns.len()
        )));
    }
    let fields_and_arrays = columns
        .iter()
        .enumerate()
        .map(|(column_index, column)| {
            flat_output_column_array(
                column,
                column_index,
                column_dtypes[column_index].as_ref(),
                column_arrow_dtypes[column_index].as_ref(),
                rows,
                context,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let fields = fields_and_arrays
        .iter()
        .map(|(field, _array)| field.clone())
        .collect::<Vec<_>>();
    let arrays = fields_and_arrays
        .into_iter()
        .map(|(_field, array)| array)
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(Arc::clone(&schema), arrays).map_err(|error| {
        ShardLoomError::InvalidOperation(format!("failed to build {context} record batch: {error}"))
    })
}

fn infer_flat_text_rows_record_batch_schema(
    columns: &[String],
    column_dtypes: &[Option<LogicalDType>],
    column_arrow_dtypes: &[Option<DataType>],
    rows: &[Vec<(String, ScalarValue)>],
    context: &str,
) -> Result<SchemaRef> {
    validate_flat_columns(columns, context)?;
    if column_dtypes.len() != columns.len() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{context} declared {} column dtype hints for {} columns",
            column_dtypes.len(),
            columns.len()
        )));
    }
    if column_arrow_dtypes.len() != columns.len() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{context} declared {} column Arrow dtype hints for {} columns",
            column_arrow_dtypes.len(),
            columns.len()
        )));
    }
    let fields = columns
        .iter()
        .enumerate()
        .map(|(column_index, column)| {
            let values = rows
                .iter()
                .map(|row| {
                    let Some((name, value)) = row.get(column_index) else {
                        return Err(ShardLoomError::InvalidOperation(format!(
                            "{context} row is missing column '{column}' at index {column_index}"
                        )));
                    };
                    if name != column {
                        return Err(ShardLoomError::InvalidOperation(format!(
                            "{context} row column mismatch at index {column_index}: expected '{column}', found '{name}'"
                        )));
                    }
                    Ok(value)
                })
                .collect::<Result<Vec<_>>>()?;
            let nullable = values.iter().any(|value| matches!(value, ScalarValue::Null));
            let data_type = stable_arrow_dtype_for_flat_text_column(
                column,
                column_dtypes[column_index].as_ref(),
                column_arrow_dtypes[column_index].as_ref(),
                &values,
                context,
            )?;
            Ok(Field::new(column, data_type, nullable))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

fn stable_arrow_dtype_for_flat_text_column(
    column: &str,
    column_dtype: Option<&LogicalDType>,
    column_arrow_dtype: Option<&DataType>,
    values: &[&ScalarValue],
    context: &str,
) -> Result<DataType> {
    if let Some(data_type) = column_arrow_dtype {
        return Ok(data_type.clone());
    }
    if let Some(data_type) = logical_dtype_arrow_hint(column, column_dtype, values, context)? {
        return Ok(data_type);
    }
    let non_null_values = values
        .iter()
        .copied()
        .filter(|value| !matches!(value, ScalarValue::Null))
        .collect::<Vec<_>>();
    if non_null_values.is_empty() {
        return Ok(DataType::Utf8);
    }
    infer_arrow_dtype_from_scalar_values(column, &non_null_values, context)
}

fn logical_dtype_arrow_hint(
    column: &str,
    column_dtype: Option<&LogicalDType>,
    values: &[&ScalarValue],
    context: &str,
) -> Result<Option<DataType>> {
    let Some(column_dtype) = column_dtype else {
        return Ok(None);
    };
    Ok(match column_dtype {
        LogicalDType::Boolean => Some(DataType::Boolean),
        LogicalDType::Int64 => Some(DataType::Int64),
        LogicalDType::UInt64 => Some(DataType::UInt64),
        LogicalDType::Float64 => Some(DataType::Float64),
        LogicalDType::Utf8 => Some(DataType::Utf8),
        LogicalDType::Binary => Some(DataType::Binary),
        LogicalDType::Date32 => Some(DataType::Date32),
        LogicalDType::TimestampMicros => Some(DataType::Timestamp(TimeUnit::Microsecond, None)),
        LogicalDType::Temporal(dtype) => Some(crate::temporal_arrow::data_type(dtype)),
        LogicalDType::List | LogicalDType::Struct => {
            Some(infer_arrow_dtype_from_scalar_values(column, values, context)?)
        }
        LogicalDType::Unknown => None,
        LogicalDType::Extension(_) => decimal128_dtype_precision_scale(column_dtype, column, context)?
            .map(|(precision, scale)| {
                let scale = i8::try_from(scale).map_err(|_| {
                    ShardLoomError::InvalidOperation(format!(
                        "{context} column '{column}' cannot preserve decimal128({precision},{scale}): scale exceeds Arrow decimal128 range"
                    ))
                })?;
                Ok(DataType::Decimal128(precision, scale))
            })
            .transpose()?,
    })
}

/// Bounded column builders for schema-declared compatibility text input.
///
/// Rows contain only values in schema order. A failed append invalidates the
/// entire batch, including values appended before the failure.
pub struct TextRecordBatchBuilder {
    schema: SchemaRef,
    builders: Vec<Box<dyn ArrayBuilder>>,
    context: String,
    failed: bool,
}

/// One inferred primitive column for whole-document text input.
///
/// Leading/missing nulls do not choose a dtype. The first non-null scalar does;
/// later scalars must have the same dtype. A failed append invalidates the column.
pub struct InferredTextColumnBuilder {
    column: String,
    context: String,
    builder: Option<Box<dyn ArrayBuilder>>,
    data_type: Option<DataType>,
    rows: usize,
    nullable: bool,
    failed: bool,
    batch_size: usize,
    chunks: Vec<ArrayRef>,
}

impl InferredTextColumnBuilder {
    /// Start a column with nulls for rows preceding its first occurrence.
    ///
    /// # Errors
    /// Rejects names outside the flat text column contract.
    pub fn new(
        column: &str,
        preceding_rows: usize,
        batch_size: usize,
        context: &str,
    ) -> Result<Self> {
        validate_flat_columns(&[column.to_owned()], context)?;
        Ok(Self {
            column: column.to_owned(),
            context: context.to_owned(),
            builder: None,
            data_type: None,
            rows: preceding_rows,
            nullable: preceding_rows != 0,
            failed: false,
            batch_size: batch_size.clamp(1, PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS),
            chunks: Vec::new(),
        })
    }

    /// Append a scalar after duplicate fields have been resolved by the parser.
    ///
    /// # Errors
    /// Rejects unsupported or changing scalar types and invalidated columns.
    pub fn append(&mut self, value: &ScalarValue) -> Result<()> {
        if self.failed {
            return Err(self.invalidated_error());
        }
        self.failed = true;
        if matches!(value, ScalarValue::Null) {
            self.nullable = true;
        } else if self.builder.is_none() {
            let data_type = primitive_arrow_dtype(&self.column, value, &self.context)?;
            let mut builder = make_builder(&data_type, self.batch_size.min(1024));
            for _ in 0..self.rows / self.batch_size {
                self.chunks
                    .push(arrow_array::new_null_array(&data_type, self.batch_size));
            }
            for _ in 0..self.rows % self.batch_size {
                append_null_to_arrow_builder(
                    builder.as_mut(),
                    &data_type,
                    &self.column,
                    &self.context,
                )?;
            }
            self.builder = Some(builder);
            self.data_type = Some(data_type);
        }
        if let (Some(builder), Some(data_type)) = (&mut self.builder, &self.data_type) {
            append_scalar_to_arrow_builder(
                builder.as_mut(),
                data_type,
                value,
                &self.column,
                &self.context,
            )?;
        }
        self.rows = self.rows.checked_add(1).ok_or_else(|| {
            ShardLoomError::InvalidOperation(format!("{} row count overflow", self.context))
        })?;
        if self.rows.is_multiple_of(self.batch_size)
            && let Some(builder) = &mut self.builder
        {
            self.chunks.push(builder.finish());
            // Arrow finish resets byte-builder capacities to zero. Recreate
            // the same initial geometry so later chunks do not grow from the
            // first value's arbitrary byte length and inflate admission bytes.
            if let Some(data_type) = &self.data_type {
                *builder = make_builder(data_type, self.batch_size.min(1024));
            }
        }
        self.failed = false;
        Ok(())
    }

    /// Finish a typed column, using nullable UTF8 for an all-null column.
    ///
    /// # Errors
    /// Rejects any previous append failure.
    pub fn finish(mut self) -> Result<(Field, Vec<ArrayRef>)> {
        if self.failed {
            return Err(self.invalidated_error());
        }
        let data_type = self.data_type.unwrap_or(DataType::Utf8);
        if let Some(builder) = &mut self.builder {
            if !builder.is_empty() {
                self.chunks.push(builder.finish());
            }
        } else {
            for start in (0..self.rows).step_by(self.batch_size) {
                self.chunks.push(arrow_array::new_null_array(
                    &data_type,
                    self.batch_size.min(self.rows - start),
                ));
            }
        }
        Ok((
            Field::new(self.column, data_type, self.nullable),
            self.chunks,
        ))
    }

    fn invalidated_error(&self) -> ShardLoomError {
        ShardLoomError::InvalidOperation(format!(
            "{} text column '{}' is invalid after a failed append",
            self.context, self.column
        ))
    }
}

impl TextRecordBatchBuilder {
    /// Create builders for the primitive types admitted by text ingestion.
    ///
    /// # Errors
    /// Rejects invalid column names, schema order, or unsupported text dtypes.
    pub fn new(
        schema: SchemaRef,
        columns: &[String],
        capacity: usize,
        context: &str,
    ) -> Result<Self> {
        validate_flat_columns(columns, context)?;
        if schema.fields().len() != columns.len() {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} schema has {} fields for {} columns",
                schema.fields().len(),
                columns.len()
            )));
        }
        for (index, (field, column)) in schema.fields().iter().zip(columns).enumerate() {
            if field.name() != column {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} schema field mismatch at index {index}: expected '{column}', found '{}'",
                    field.name()
                )));
            }
            if !matches!(
                field.data_type(),
                DataType::Boolean
                    | DataType::Int64
                    | DataType::UInt64
                    | DataType::Float64
                    | DataType::Utf8
                    | DataType::Binary
                    | DataType::Date32
                    | DataType::Timestamp(TimeUnit::Microsecond, None)
            ) && crate::temporal_arrow::dtype(field.data_type()).is_none()
                && !matches!(field.data_type(), DataType::Decimal128(precision @ 1..=38, scale)
                    if *scale >= 0 && scale.cast_unsigned() <= *precision)
                && !matches!(field.data_type(), DataType::List(child)
                    if child.data_type() == &DataType::Int64 && child.is_nullable())
            {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} column '{column}' has unsupported text builder dtype {:?}",
                    field.data_type()
                )));
            }
        }
        let builders = schema
            .fields()
            .iter()
            .map(|field| make_builder(field.data_type(), capacity))
            .collect();
        Ok(Self {
            schema,
            builders,
            context: context.to_owned(),
            failed: false,
        })
    }

    /// Append one already-coerced row in schema order.
    ///
    /// # Errors
    /// Rejects an invalidated batch, wrong row width, or incompatible scalar.
    /// Any error permanently invalidates this builder.
    pub fn append_row(&mut self, values: &[ScalarValue]) -> Result<()> {
        if self.failed {
            return Err(self.invalidated_error());
        }
        self.failed = true;
        if values.len() != self.builders.len() {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{} text row has {} values for {} columns",
                self.context,
                values.len(),
                self.builders.len()
            )));
        }
        for ((builder, field), value) in self
            .builders
            .iter_mut()
            .zip(self.schema.fields())
            .zip(values)
        {
            append_scalar_to_arrow_builder(
                builder.as_mut(),
                field.data_type(),
                value,
                field.name(),
                &self.context,
            )?;
        }
        self.failed = false;
        Ok(())
    }

    /// Finish the batch, consuming the builders.
    ///
    /// # Errors
    /// Rejects a previous append failure or invalid Arrow batch shape.
    pub fn finish(mut self) -> Result<RecordBatch> {
        if self.failed {
            return Err(self.invalidated_error());
        }
        let arrays = self.builders.iter_mut().map(ArrayBuilder::finish).collect();
        RecordBatch::try_new(self.schema, arrays).map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to build {} record batch: {error}",
                self.context
            ))
        })
    }

    fn invalidated_error(&self) -> ShardLoomError {
        ShardLoomError::InvalidOperation(format!(
            "{} text record batch is invalid after a failed row append",
            self.context
        ))
    }
}

/// Build an Arrow `RecordBatch` from ordered flat scalar rows using an existing schema.
///
/// This keeps streaming adapters schema-stable across batches when later
/// batches contain nulls or values whose inferred dtype would otherwise drift.
///
/// # Errors
/// Returns [`ShardLoomError::InvalidOperation`] when the row shape does not
/// match `schema` or a scalar cannot be appended to the target Arrow dtype.
pub fn flat_rows_to_record_batch_with_schema(
    schema: SchemaRef,
    columns: &[String],
    rows: &[Vec<(String, ScalarValue)>],
    context: &str,
) -> Result<RecordBatch> {
    validate_flat_columns(columns, context)?;
    if schema.fields().len() != columns.len() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{context} schema has {} fields for {} columns",
            schema.fields().len(),
            columns.len()
        )));
    }
    let arrays = columns
        .iter()
        .enumerate()
        .map(|(column_index, column)| {
            let field = schema.field(column_index);
            if field.name() != column {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} schema field mismatch at index {column_index}: expected '{column}', found '{}'",
                    field.name()
                )));
            }
            let mut builder = make_builder(field.data_type(), rows.len());
            for row in rows {
                let Some((name, value)) = row.get(column_index) else {
                    return Err(ShardLoomError::InvalidOperation(format!(
                        "{context} row is missing column '{column}' at index {column_index}"
                    )));
                };
                if name != column {
                    return Err(ShardLoomError::InvalidOperation(format!(
                        "{context} row column mismatch at index {column_index}: expected '{column}', found '{name}'"
                    )));
                }
                append_scalar_to_arrow_builder(
                    builder.as_mut(),
                    field.data_type(),
                    value,
                    column,
                    context,
                )?;
            }
            Ok(builder.finish())
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(schema, arrays).map_err(|error| {
        ShardLoomError::InvalidOperation(format!("failed to build {context} record batch: {error}"))
    })
}

#[derive(Clone, Default)]
struct SharedBufferWriter {
    buffer: Rc<RefCell<Vec<u8>>>,
}

impl SharedBufferWriter {
    fn into_bytes(self) -> Vec<u8> {
        match Rc::try_unwrap(self.buffer) {
            Ok(buffer) => buffer.into_inner(),
            Err(buffer) => buffer.borrow().clone(),
        }
    }
}

impl Write for SharedBufferWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.buffer.borrow_mut().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn validate_flat_columns(columns: &[String], context: &str) -> Result<()> {
    if columns.is_empty() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{context} must contain at least one column"
        )));
    }
    let mut seen_columns = BTreeSet::new();
    for column in columns {
        if column.trim().is_empty() {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} contains an empty column name"
            )));
        }
        if is_shardloom_hidden_derived_column(column) {
            return Err(reserved_hidden_derived_column_error(column, context));
        }
        if !seen_columns.insert(column) {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} contains duplicate column '{column}'"
            )));
        }
    }
    Ok(())
}

fn reserved_hidden_derived_column_error(column: &str, context: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "{context} contains reserved ShardLoom hidden derived column '{column}'; \
         columns beginning with '__shardloom_derived_' are owned by Universal Ingest and \
         cannot be supplied by callers because native rewrite routes require verified \
         source-derived values; rename the input column and retry; no fallback execution was attempted"
    ))
}

#[allow(clippy::too_many_lines)]
fn flat_output_column_array(
    column: &str,
    column_index: usize,
    column_dtype: Option<&LogicalDType>,
    column_arrow_dtype: Option<&DataType>,
    rows: &[Vec<(String, ScalarValue)>],
    context: &str,
) -> Result<(Field, ArrayRef)> {
    let values = rows
        .iter()
        .map(|row| {
            let Some((name, value)) = row.get(column_index) else {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} row is missing column '{column}' at index {column_index}"
                )));
            };
            if name != column {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} row column mismatch at index {column_index}: expected '{column}', found '{name}'"
                )));
            }
            Ok(value)
        })
        .collect::<Result<Vec<_>>>()?;
    let declared_decimal = column_dtype
        .map(|dtype| decimal128_dtype_precision_scale(dtype, column, context))
        .transpose()?
        .flatten();
    let declared_binary = column_dtype.is_some_and(|dtype| matches!(dtype, LogicalDType::Binary));
    let declared_complex = column_dtype.and_then(|dtype| match dtype {
        LogicalDType::List => Some("list"),
        LogicalDType::Struct => Some("struct"),
        _ => None,
    });
    let declared_complex_arrow_dtype = column_arrow_dtype
        .and_then(|dtype| complex_arrow_dtype_kind(dtype).map(|kind| (kind, dtype)));
    let inferred_kind = values
        .iter()
        .filter(|value| !matches!(value, ScalarValue::Null))
        .map(|value| scalar_family(value))
        .try_fold(None, |current, candidate| match current {
            None => Ok(Some(candidate)),
            Some(existing) if existing == candidate => Ok(Some(existing)),
            Some(existing) => Err(ShardLoomError::InvalidOperation(format!(
                "{context} column '{column}' mixes scalar families {existing} and {candidate}; scoped compatibility output requires one non-null scalar family per column"
            ))),
        })?;
    let nullable = values
        .iter()
        .any(|value| matches!(value, ScalarValue::Null));
    let temporal = column_dtype
        .and_then(shardloom_core::temporal::TemporalDType::from_logical)
        .or_else(|| column_arrow_dtype.and_then(crate::temporal_arrow::dtype))
        .or_else(|| {
            values.iter().find_map(|value| match value {
                ScalarValue::Temporal(value) => Some(value.dtype().clone()),
                _ => None,
            })
        });
    if let Some(dtype) = temporal {
        return nested_arrow_column_with_data_type(
            column,
            &values,
            nullable,
            &crate::temporal_arrow::data_type(&dtype),
            context,
        );
    }
    if let Some(complex_kind) = declared_complex {
        if let Some((arrow_kind, arrow_dtype)) = declared_complex_arrow_dtype {
            if arrow_kind != complex_kind {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} column '{column}' is declared {complex_kind} but has Arrow child-schema hint {arrow_dtype:?}; scoped typed complex sinks require matching logical and Arrow complex families"
                )));
            }
            return nested_arrow_column_with_data_type(
                column,
                &values,
                nullable,
                arrow_dtype,
                context,
            );
        }
        match inferred_kind {
            Some(kind) if kind == complex_kind => {
                return nested_arrow_column(column, &values, nullable, context);
            }
            Some(kind) => {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} column '{column}' is declared {complex_kind} but contains non-null {kind} values; scoped typed complex sinks require {complex_kind} values or NULLs"
                )));
            }
            None => {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} column '{column}' has output_plan_conversion_blocker=nested_sink_schema_inference_required; all values are NULL and the logical dtype hint {complex_kind} does not carry nested child schema, so ShardLoom blocks before writer conversion instead of inventing a child type; no fallback execution was attempted and external_engine_invoked=false"
                )));
            }
        }
    }
    if matches!(inferred_kind, Some("list" | "struct")) {
        if let Some((arrow_kind, arrow_dtype)) = declared_complex_arrow_dtype {
            if Some(arrow_kind) != inferred_kind {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} column '{column}' inferred {inferred_kind:?} but has Arrow child-schema hint {arrow_dtype:?}; scoped typed complex sinks require matching logical and Arrow complex families"
                )));
            }
            return nested_arrow_column_with_data_type(
                column,
                &values,
                nullable,
                arrow_dtype,
                context,
            );
        }
        return nested_arrow_column(column, &values, nullable, context);
    }
    let kind = match (declared_decimal, declared_binary, inferred_kind) {
        (Some(_), _, Some("decimal128") | None) => "decimal128",
        (Some((precision, scale)), _, Some(other)) => {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} column '{column}' is declared decimal128({precision},{scale}) but contains non-null {other} values; scoped typed decimal sinks require Decimal128 values or NULLs"
            )));
        }
        (None, true, Some("binary") | None) => "binary",
        (None, true, Some(other)) => {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} column '{column}' is declared binary but contains non-null {other} values; scoped binary sinks require Binary values or NULLs"
            )));
        }
        (None, false, Some(kind)) => kind,
        // A filter/limit can leave only NULLs (or no rows) from a typed source.
        // Preserve its declared scalar family instead of inventing UTF8 from
        // the absence of a non-null value. Complex and decimal hints have their
        // own schema admission above.
        (None, false, None) => match column_dtype {
            Some(
                dtype @ (LogicalDType::Boolean
                | LogicalDType::Int64
                | LogicalDType::UInt64
                | LogicalDType::Float64
                | LogicalDType::Utf8
                | LogicalDType::Date32
                | LogicalDType::TimestampMicros),
            ) => dtype.as_str(),
            _ => "utf8",
        },
    };
    match kind {
        "boolean" => Ok(parquet_bool_column(column, &values, nullable, context)?),
        "int64" => Ok(parquet_int64_column(column, &values, nullable, context)?),
        "uint64" => Ok(parquet_uint64_column(column, &values, nullable, context)?),
        "float64" => Ok(parquet_float64_column(column, &values, nullable, context)?),
        "utf8" => Ok(parquet_utf8_column(column, &values, nullable, context)?),
        "binary" => Ok(parquet_binary_column(column, &values, nullable, context)?),
        "decimal128" => Ok(parquet_decimal128_column(
            column,
            &values,
            nullable,
            context,
            declared_decimal,
        )?),
        "date32" => Ok(parquet_date32_column(column, &values, nullable, context)?),
        "timestamp_micros" => Ok(parquet_timestamp_micros_column(
            column, &values, nullable, context,
        )?),
        other => Err(ShardLoomError::InvalidOperation(format!(
            "{context} column '{column}' has unsupported scalar family {other}"
        ))),
    }
}

fn parquet_bool_column(
    column: &str,
    values: &[&ScalarValue],
    nullable: bool,
    context: &str,
) -> Result<(Field, ArrayRef)> {
    let mut builder = BooleanBuilder::with_capacity(values.len());
    for value in values {
        match value {
            ScalarValue::Boolean(value) => builder.append_value(*value),
            ScalarValue::Null => builder.append_null(),
            other => return Err(unexpected_sink_value(context, column, "boolean", other)),
        }
    }
    Ok((
        Field::new(column, DataType::Boolean, nullable),
        Arc::new(builder.finish()),
    ))
}

fn parquet_int64_column(
    column: &str,
    values: &[&ScalarValue],
    nullable: bool,
    context: &str,
) -> Result<(Field, ArrayRef)> {
    let mut builder = Int64Builder::with_capacity(values.len());
    for value in values {
        match value {
            ScalarValue::Int64(value) => builder.append_value(*value),
            ScalarValue::Null => builder.append_null(),
            other => return Err(unexpected_sink_value(context, column, "int64", other)),
        }
    }
    Ok((
        Field::new(column, DataType::Int64, nullable),
        Arc::new(builder.finish()),
    ))
}

fn parquet_uint64_column(
    column: &str,
    values: &[&ScalarValue],
    nullable: bool,
    context: &str,
) -> Result<(Field, ArrayRef)> {
    let mut builder = UInt64Builder::with_capacity(values.len());
    for value in values {
        match value {
            ScalarValue::UInt64(value) => builder.append_value(*value),
            ScalarValue::Null => builder.append_null(),
            other => return Err(unexpected_sink_value(context, column, "uint64", other)),
        }
    }
    Ok((
        Field::new(column, DataType::UInt64, nullable),
        Arc::new(builder.finish()),
    ))
}

fn parquet_float64_column(
    column: &str,
    values: &[&ScalarValue],
    nullable: bool,
    context: &str,
) -> Result<(Field, ArrayRef)> {
    let mut builder = Float64Builder::with_capacity(values.len());
    for value in values {
        match value {
            ScalarValue::Float64(value) => builder.append_value(*value),
            ScalarValue::Null => builder.append_null(),
            other => return Err(unexpected_sink_value(context, column, "float64", other)),
        }
    }
    Ok((
        Field::new(column, DataType::Float64, nullable),
        Arc::new(builder.finish()),
    ))
}

fn parquet_utf8_column(
    column: &str,
    values: &[&ScalarValue],
    nullable: bool,
    context: &str,
) -> Result<(Field, ArrayRef)> {
    let mut builder = StringBuilder::with_capacity(values.len(), values.len() * 8);
    for value in values {
        match value {
            ScalarValue::Utf8(value) => builder.append_value(value),
            ScalarValue::Null => builder.append_null(),
            other => return Err(unexpected_sink_value(context, column, "utf8", other)),
        }
    }
    Ok((
        Field::new(column, DataType::Utf8, nullable),
        Arc::new(builder.finish()),
    ))
}

fn parquet_binary_column(
    column: &str,
    values: &[&ScalarValue],
    nullable: bool,
    context: &str,
) -> Result<(Field, ArrayRef)> {
    let total_bytes = values
        .iter()
        .filter_map(|value| match value {
            ScalarValue::Binary(value) => Some(value.len()),
            _ => None,
        })
        .sum();
    let mut builder = BinaryBuilder::with_capacity(values.len(), total_bytes);
    for value in values {
        match value {
            ScalarValue::Binary(value) => builder.append_value(value),
            ScalarValue::Null => builder.append_null(),
            other => return Err(unexpected_sink_value(context, column, "binary", other)),
        }
    }
    Ok((
        Field::new(column, DataType::Binary, nullable),
        Arc::new(builder.finish()),
    ))
}

fn parquet_decimal128_column(
    column: &str,
    values: &[&ScalarValue],
    nullable: bool,
    context: &str,
    declared_precision_scale: Option<(u8, u8)>,
) -> Result<(Field, ArrayRef)> {
    let (precision, scale) =
        decimal128_column_precision_scale(column, values, context, declared_precision_scale)?;
    let scale_i8 = i8::try_from(scale).map_err(|_| {
        ShardLoomError::InvalidOperation(format!(
            "{context} column '{column}' cannot preserve decimal128({precision},{scale}): scale exceeds Arrow decimal128 range"
        ))
    })?;
    let mut builder = Decimal128Builder::with_capacity(values.len())
        .with_precision_and_scale(precision, scale_i8)
        .map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "{context} column '{column}' cannot preserve decimal128({precision},{scale}): {error}"
            ))
        })?;
    for value in values {
        match value {
            ScalarValue::Decimal128 {
                value,
                precision: value_precision,
                scale: value_scale,
            } if *value_precision == precision && *value_scale == scale => {
                builder.append_value(*value);
            }
            ScalarValue::Decimal128 {
                precision: value_precision,
                scale: value_scale,
                ..
            } => {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} column '{column}' mixes decimal128 precision/scale decimal128({precision},{scale}) and decimal128({value_precision},{value_scale}); scoped typed decimal sinks require one decimal dtype per column"
                )));
            }
            ScalarValue::Null => builder.append_null(),
            other => return Err(unexpected_sink_value(context, column, "decimal128", other)),
        }
    }
    Ok((
        Field::new(column, DataType::Decimal128(precision, scale_i8), nullable),
        Arc::new(builder.finish()),
    ))
}

fn decimal128_column_precision_scale(
    column: &str,
    values: &[&ScalarValue],
    context: &str,
    declared_precision_scale: Option<(u8, u8)>,
) -> Result<(u8, u8)> {
    let mut precision_scale = declared_precision_scale;
    for value in values {
        if let ScalarValue::Decimal128 {
            precision, scale, ..
        } = value
        {
            match precision_scale {
                None => precision_scale = Some((*precision, *scale)),
                Some(existing) if existing == (*precision, *scale) => {}
                Some((existing_precision, existing_scale)) => {
                    return Err(ShardLoomError::InvalidOperation(format!(
                        "{context} column '{column}' mixes decimal128 precision/scale decimal128({existing_precision},{existing_scale}) and decimal128({precision},{scale}); scoped typed decimal sinks require one decimal dtype per column"
                    )));
                }
            }
        }
    }
    precision_scale.ok_or_else(|| {
        ShardLoomError::InvalidOperation(format!(
            "{context} column '{column}' did not contain a non-null decimal128 value or declared decimal128 dtype hint"
        ))
    })
}

fn decimal128_dtype_precision_scale(
    dtype: &LogicalDType,
    column: &str,
    context: &str,
) -> Result<Option<(u8, u8)>> {
    let LogicalDType::Extension(value) = dtype else {
        return Ok(None);
    };
    if !value.starts_with("decimal128") {
        return Ok(None);
    }
    let invalid_decimal_hint = || {
        ShardLoomError::InvalidOperation(format!(
            "{context} column '{column}' has invalid decimal128 dtype hint {value:?}; decimal hints must use decimal128(precision,scale) with 1 <= precision <= 38 and scale <= precision"
        ))
    };
    let args = value
        .strip_prefix("decimal128(")
        .and_then(|rest| rest.strip_suffix(')'))
        .ok_or_else(invalid_decimal_hint)?;
    let (precision_raw, scale_raw) = args.split_once(',').ok_or_else(invalid_decimal_hint)?;
    let precision = precision_raw
        .trim()
        .parse::<u8>()
        .map_err(|_| invalid_decimal_hint())?;
    let scale = scale_raw
        .trim()
        .parse::<u8>()
        .map_err(|_| invalid_decimal_hint())?;
    if precision == 0 || precision > 38 || scale > precision {
        return Err(invalid_decimal_hint());
    }
    Ok(Some((precision, scale)))
}

fn parquet_date32_column(
    column: &str,
    values: &[&ScalarValue],
    nullable: bool,
    context: &str,
) -> Result<(Field, ArrayRef)> {
    let mut builder = Date32Builder::with_capacity(values.len());
    for value in values {
        match value {
            ScalarValue::Date32(value) => builder.append_value(*value),
            ScalarValue::Null => builder.append_null(),
            other => return Err(unexpected_sink_value(context, column, "date32", other)),
        }
    }
    Ok((
        Field::new(column, DataType::Date32, nullable),
        Arc::new(builder.finish()),
    ))
}

fn parquet_timestamp_micros_column(
    column: &str,
    values: &[&ScalarValue],
    nullable: bool,
    context: &str,
) -> Result<(Field, ArrayRef)> {
    let mut builder = TimestampMicrosecondBuilder::with_capacity(values.len());
    for value in values {
        match value {
            ScalarValue::TimestampMicros(value) => builder.append_value(*value),
            ScalarValue::Null => builder.append_null(),
            other => {
                return Err(unexpected_sink_value(
                    context,
                    column,
                    "timestamp_micros",
                    other,
                ));
            }
        }
    }
    Ok((
        Field::new(
            column,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            nullable,
        ),
        Arc::new(builder.finish()),
    ))
}

fn nested_arrow_column(
    column: &str,
    values: &[&ScalarValue],
    nullable: bool,
    context: &str,
) -> Result<(Field, ArrayRef)> {
    let data_type = infer_arrow_dtype_from_scalar_values(column, values, context)?;
    nested_arrow_column_with_data_type(column, values, nullable, &data_type, context)
}

fn nested_arrow_column_with_data_type(
    column: &str,
    values: &[&ScalarValue],
    nullable: bool,
    data_type: &DataType,
    context: &str,
) -> Result<(Field, ArrayRef)> {
    let mut builder = make_builder(data_type, values.len());
    for value in values {
        append_scalar_to_arrow_builder(builder.as_mut(), data_type, value, column, context)?;
    }
    Ok((
        Field::new(column, data_type.clone(), nullable),
        builder.finish(),
    ))
}

fn complex_arrow_dtype_kind(data_type: &DataType) -> Option<&'static str> {
    match data_type {
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _) => Some("list"),
        DataType::Struct(_) => Some("struct"),
        _ => None,
    }
}

#[allow(clippy::too_many_lines)]
fn infer_arrow_dtype_from_scalar_values(
    path: &str,
    values: &[&ScalarValue],
    context: &str,
) -> Result<DataType> {
    let mut inferred_kind: Option<&str> = None;
    let mut primitive_dtype: Option<DataType> = None;
    let mut list_child_values = Vec::new();
    let mut struct_field_names: Option<Vec<String>> = None;
    let mut struct_field_values: Vec<Vec<&ScalarValue>> = Vec::new();

    for value in values {
        if matches!(value, ScalarValue::Null) {
            continue;
        }
        let candidate_kind = scalar_family(value);
        match inferred_kind {
            None => inferred_kind = Some(candidate_kind),
            Some(existing) if existing == candidate_kind => {}
            Some(existing) => {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} nested output path '{path}' mixes scalar families {existing} and {candidate_kind}; scoped typed complex sinks require one stable Arrow dtype per nested path"
                )));
            }
        }
        match value {
            ScalarValue::List(values) => {
                list_child_values.extend(values.iter());
            }
            ScalarValue::Struct(fields) => {
                validate_struct_sink_fields(path, fields, context)?;
                let candidate_names = fields
                    .iter()
                    .map(|(name, _value)| name.clone())
                    .collect::<Vec<_>>();
                match &struct_field_names {
                    None => {
                        struct_field_values = vec![Vec::new(); candidate_names.len()];
                        struct_field_names = Some(candidate_names);
                    }
                    Some(existing_names) if existing_names == &candidate_names => {}
                    Some(existing_names) => {
                        return Err(ShardLoomError::InvalidOperation(format!(
                            "{context} nested output path '{path}' mixes struct field layouts {existing_names:?} and {candidate_names:?}; scoped typed complex sinks require stable field names and order"
                        )));
                    }
                }
                for (field_index, (_name, field_value)) in fields.iter().enumerate() {
                    struct_field_values[field_index].push(field_value);
                }
            }
            other => {
                let candidate_dtype = primitive_arrow_dtype(path, other, context)?;
                match &primitive_dtype {
                    None => primitive_dtype = Some(candidate_dtype),
                    Some(existing_dtype) if existing_dtype == &candidate_dtype => {}
                    Some(existing_dtype) => {
                        return Err(ShardLoomError::InvalidOperation(format!(
                            "{context} nested output path '{path}' mixes Arrow dtypes {existing_dtype:?} and {candidate_dtype:?}; scoped typed complex sinks require one stable Arrow dtype per nested path"
                        )));
                    }
                }
            }
        }
    }

    match inferred_kind {
        None => Err(ShardLoomError::InvalidOperation(format!(
            "{context} nested output path '{path}' has output_plan_conversion_blocker=nested_sink_schema_inference_required; all values are NULL or empty and no nested child schema is available, so ShardLoom blocks before writer conversion instead of inventing a child type; no fallback execution was attempted and external_engine_invoked=false"
        ))),
        Some("list") => {
            if list_child_values.is_empty() {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} nested output path '{path}' has output_plan_conversion_blocker=nested_sink_schema_inference_required; list values are empty and no child Arrow dtype can be inferred; no fallback execution was attempted and external_engine_invoked=false"
                )));
            }
            let child_type =
                infer_arrow_dtype_from_scalar_values(&format!("{path}[]"), &list_child_values, context)?;
            Ok(DataType::List(Arc::new(Field::new_list_field(
                child_type, true,
            ))))
        }
        Some("struct") => {
            let Some(field_names) = struct_field_names else {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "{context} nested output path '{path}' has output_plan_conversion_blocker=nested_sink_schema_inference_required; no struct field schema is available; no fallback execution was attempted and external_engine_invoked=false"
                )));
            };
            let fields = field_names
                .iter()
                .zip(struct_field_values.iter())
                .map(|(field_name, field_values)| {
                    let field_type = infer_arrow_dtype_from_scalar_values(
                        &format!("{path}.{field_name}"),
                        field_values,
                        context,
                    )?;
                    Ok(Field::new(field_name, field_type, true))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(DataType::Struct(Fields::from(fields)))
        }
        Some(_) => primitive_dtype.ok_or_else(|| {
            ShardLoomError::InvalidOperation(format!(
                "{context} nested output path '{path}' did not infer a primitive Arrow dtype; no fallback execution was attempted"
            ))
        }),
    }
}

fn validate_struct_sink_fields(
    path: &str,
    fields: &[(String, ScalarValue)],
    context: &str,
) -> Result<()> {
    if fields.is_empty() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{context} nested output path '{path}' contains an empty struct; scoped typed complex sinks require at least one field for deterministic Arrow schema inference"
        )));
    }
    let mut seen = BTreeSet::new();
    for (field_name, _value) in fields {
        if field_name.trim().is_empty() {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} nested output path '{path}' contains an empty struct field name"
            )));
        }
        if !seen.insert(field_name) {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} nested output path '{path}' contains duplicate struct field '{field_name}'"
            )));
        }
    }
    Ok(())
}

fn primitive_arrow_dtype(path: &str, value: &ScalarValue, context: &str) -> Result<DataType> {
    match value {
        ScalarValue::Boolean(_) => Ok(DataType::Boolean),
        ScalarValue::Int64(_) => Ok(DataType::Int64),
        ScalarValue::UInt64(_) => Ok(DataType::UInt64),
        ScalarValue::Float64(_) => Ok(DataType::Float64),
        ScalarValue::Utf8(_) => Ok(DataType::Utf8),
        ScalarValue::Binary(_) => Ok(DataType::Binary),
        ScalarValue::Decimal128 {
            precision, scale, ..
        } if (1..=38).contains(precision) && scale <= precision => {
            let scale = i8::try_from(*scale).map_err(|_| {
                ShardLoomError::InvalidOperation(format!(
                    "{context} nested output path '{path}' cannot preserve decimal128({precision},{scale}): scale exceeds Arrow decimal128 range"
                ))
            })?;
            Ok(DataType::Decimal128(*precision, scale))
        }
        ScalarValue::Decimal128 {
            precision, scale, ..
        } => Err(ShardLoomError::InvalidOperation(format!(
            "{context} nested output path '{path}' has invalid decimal128({precision},{scale}); scoped typed complex sinks require 1 <= precision <= 38 and scale <= precision"
        ))),
        ScalarValue::Date32(_) => Ok(DataType::Date32),
        ScalarValue::TimestampMicros(_) => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
        ScalarValue::Temporal(value) => Ok(crate::temporal_arrow::data_type(value.dtype())),
        ScalarValue::Null | ScalarValue::List(_) | ScalarValue::Struct(_) => {
            Err(ShardLoomError::InvalidOperation(format!(
                "{context} nested output path '{path}' expected a non-null primitive value for Arrow dtype inference but found {}",
                scalar_family(value)
            )))
        }
    }
}

fn append_scalar_to_arrow_builder(
    builder: &mut dyn ArrayBuilder,
    data_type: &DataType,
    value: &ScalarValue,
    path: &str,
    context: &str,
) -> Result<()> {
    if matches!(value, ScalarValue::Null) {
        return append_null_to_arrow_builder(builder, data_type, path, context);
    }
    if let ScalarValue::Temporal(temporal) = value {
        if crate::temporal_arrow::data_type(temporal.dtype()) != *data_type {
            return Err(unexpected_sink_value(
                context,
                path,
                "matching temporal metadata",
                value,
            ));
        }
        return crate::temporal_arrow::append(builder, data_type, Some(temporal.value()));
    }
    match (data_type, value) {
        (DataType::Boolean, ScalarValue::Boolean(value)) => {
            bool_builder_mut(builder, path, context)?.append_value(*value);
        }
        (DataType::Int64, ScalarValue::Int64(value)) => {
            int64_builder_mut(builder, path, context)?.append_value(*value);
        }
        (DataType::UInt64, ScalarValue::UInt64(value)) => {
            uint64_builder_mut(builder, path, context)?.append_value(*value);
        }
        (DataType::Float64, ScalarValue::Float64(value)) => {
            float64_builder_mut(builder, path, context)?.append_value(*value);
        }
        (DataType::Utf8, ScalarValue::Utf8(value)) => {
            string_builder_mut(builder, path, context)?.append_value(value);
        }
        (DataType::Binary, ScalarValue::Binary(value)) => {
            binary_builder_mut(builder, path, context)?.append_value(value);
        }
        (
            DataType::Decimal128(precision, scale),
            ScalarValue::Decimal128 {
                value,
                precision: value_precision,
                scale: value_scale,
            },
        ) if value_precision == precision && i8::try_from(*value_scale).ok() == Some(*scale) => {
            decimal128_builder_mut(builder, path, context)?.append_value(*value);
        }
        (DataType::Date32, ScalarValue::Date32(value)) => {
            date32_builder_mut(builder, path, context)?.append_value(*value);
        }
        (DataType::Timestamp(TimeUnit::Microsecond, None), ScalarValue::TimestampMicros(value)) => {
            timestamp_micros_builder_mut(builder, path, context)?.append_value(*value);
        }
        (DataType::List(field), ScalarValue::List(values)) => {
            let list_builder = list_builder_mut(builder, path, context)?;
            for (value_index, value) in values.iter().enumerate() {
                append_scalar_to_arrow_builder(
                    list_builder.values().as_mut(),
                    field.data_type(),
                    value,
                    &format!("{path}[{value_index}]"),
                    context,
                )?;
            }
            list_builder.append(true);
        }
        (DataType::Struct(fields), ScalarValue::Struct(values)) => {
            validate_struct_value_matches_arrow_fields(path, values, fields, context)?;
            let struct_builder = struct_builder_mut(builder, path, context)?;
            for (field_index, field) in fields.iter().enumerate() {
                let (_field_name, field_value) = &values[field_index];
                let child_builder = struct_builder
                    .field_builders_mut()
                    .get_mut(field_index)
                    .ok_or_else(|| arrow_builder_downcast_error(context, path, data_type))?;
                append_scalar_to_arrow_builder(
                    child_builder.as_mut(),
                    field.data_type(),
                    field_value,
                    &format!("{path}.{}", field.name()),
                    context,
                )?;
            }
            struct_builder.append(true);
        }
        (DataType::Decimal128(precision, scale), ScalarValue::Decimal128 { .. }) => {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} nested output path '{path}' expected decimal128({precision},{scale}) but found {}",
                value.summary()
            )));
        }
        _ => {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} nested output path '{path}' expected Arrow dtype {:?} but found {}",
                data_type,
                scalar_family(value)
            )));
        }
    }
    Ok(())
}

fn append_null_to_arrow_builder(
    builder: &mut dyn ArrayBuilder,
    data_type: &DataType,
    path: &str,
    context: &str,
) -> Result<()> {
    if crate::temporal_arrow::dtype(data_type).is_some() {
        return crate::temporal_arrow::append(builder, data_type, None);
    }
    match data_type {
        DataType::Boolean => bool_builder_mut(builder, path, context)?.append_null(),
        DataType::Int64 => int64_builder_mut(builder, path, context)?.append_null(),
        DataType::UInt64 => uint64_builder_mut(builder, path, context)?.append_null(),
        DataType::Float64 => float64_builder_mut(builder, path, context)?.append_null(),
        DataType::Utf8 => string_builder_mut(builder, path, context)?.append_null(),
        DataType::Binary => binary_builder_mut(builder, path, context)?.append_null(),
        DataType::Decimal128(_, _) => {
            decimal128_builder_mut(builder, path, context)?.append_null();
        }
        DataType::Date32 => date32_builder_mut(builder, path, context)?.append_null(),
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            timestamp_micros_builder_mut(builder, path, context)?.append_null();
        }
        DataType::List(_) => list_builder_mut(builder, path, context)?.append(false),
        DataType::Struct(fields) => {
            let struct_builder = struct_builder_mut(builder, path, context)?;
            for (field_index, field) in fields.iter().enumerate() {
                let child_builder = struct_builder
                    .field_builders_mut()
                    .get_mut(field_index)
                    .ok_or_else(|| arrow_builder_downcast_error(context, path, data_type))?;
                append_null_to_arrow_builder(
                    child_builder.as_mut(),
                    field.data_type(),
                    &format!("{path}.{}", field.name()),
                    context,
                )?;
            }
            struct_builder.append(false);
        }
        other => {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} nested output path '{path}' has unsupported Arrow dtype {other:?}; scoped typed complex sinks admit boolean, int64, uint64, float64, utf8, binary, decimal128, date32, timestamp_micros, list, and struct only"
            )));
        }
    }
    Ok(())
}

fn validate_struct_value_matches_arrow_fields(
    path: &str,
    values: &[(String, ScalarValue)],
    fields: &Fields,
    context: &str,
) -> Result<()> {
    if values.len() != fields.len() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{context} nested output path '{path}' has {} struct fields but inferred Arrow schema has {}; scoped typed complex sinks require stable field names and order",
            values.len(),
            fields.len()
        )));
    }
    for (field_index, (value_name, _value)) in values.iter().enumerate() {
        let expected_name = fields[field_index].name();
        if value_name != expected_name {
            return Err(ShardLoomError::InvalidOperation(format!(
                "{context} nested output path '{path}' field {} expected '{expected_name}' but found '{value_name}'; scoped typed complex sinks require stable field names and order",
                field_index + 1
            )));
        }
    }
    Ok(())
}

fn bool_builder_mut<'a>(
    builder: &'a mut dyn ArrayBuilder,
    path: &str,
    context: &str,
) -> Result<&'a mut BooleanBuilder> {
    builder
        .as_any_mut()
        .downcast_mut::<BooleanBuilder>()
        .ok_or_else(|| arrow_builder_downcast_error(context, path, &DataType::Boolean))
}

fn int64_builder_mut<'a>(
    builder: &'a mut dyn ArrayBuilder,
    path: &str,
    context: &str,
) -> Result<&'a mut Int64Builder> {
    builder
        .as_any_mut()
        .downcast_mut::<Int64Builder>()
        .ok_or_else(|| arrow_builder_downcast_error(context, path, &DataType::Int64))
}

fn uint64_builder_mut<'a>(
    builder: &'a mut dyn ArrayBuilder,
    path: &str,
    context: &str,
) -> Result<&'a mut UInt64Builder> {
    builder
        .as_any_mut()
        .downcast_mut::<UInt64Builder>()
        .ok_or_else(|| arrow_builder_downcast_error(context, path, &DataType::UInt64))
}

fn float64_builder_mut<'a>(
    builder: &'a mut dyn ArrayBuilder,
    path: &str,
    context: &str,
) -> Result<&'a mut Float64Builder> {
    builder
        .as_any_mut()
        .downcast_mut::<Float64Builder>()
        .ok_or_else(|| arrow_builder_downcast_error(context, path, &DataType::Float64))
}

fn string_builder_mut<'a>(
    builder: &'a mut dyn ArrayBuilder,
    path: &str,
    context: &str,
) -> Result<&'a mut StringBuilder> {
    builder
        .as_any_mut()
        .downcast_mut::<StringBuilder>()
        .ok_or_else(|| arrow_builder_downcast_error(context, path, &DataType::Utf8))
}

fn binary_builder_mut<'a>(
    builder: &'a mut dyn ArrayBuilder,
    path: &str,
    context: &str,
) -> Result<&'a mut BinaryBuilder> {
    builder
        .as_any_mut()
        .downcast_mut::<BinaryBuilder>()
        .ok_or_else(|| arrow_builder_downcast_error(context, path, &DataType::Binary))
}

fn decimal128_builder_mut<'a>(
    builder: &'a mut dyn ArrayBuilder,
    path: &str,
    context: &str,
) -> Result<&'a mut Decimal128Builder> {
    builder
        .as_any_mut()
        .downcast_mut::<Decimal128Builder>()
        .ok_or_else(|| arrow_builder_downcast_error(context, path, &DataType::Decimal128(38, 0)))
}

fn date32_builder_mut<'a>(
    builder: &'a mut dyn ArrayBuilder,
    path: &str,
    context: &str,
) -> Result<&'a mut Date32Builder> {
    builder
        .as_any_mut()
        .downcast_mut::<Date32Builder>()
        .ok_or_else(|| arrow_builder_downcast_error(context, path, &DataType::Date32))
}

fn timestamp_micros_builder_mut<'a>(
    builder: &'a mut dyn ArrayBuilder,
    path: &str,
    context: &str,
) -> Result<&'a mut TimestampMicrosecondBuilder> {
    builder
        .as_any_mut()
        .downcast_mut::<TimestampMicrosecondBuilder>()
        .ok_or_else(|| {
            arrow_builder_downcast_error(
                context,
                path,
                &DataType::Timestamp(TimeUnit::Microsecond, None),
            )
        })
}

fn list_builder_mut<'a>(
    builder: &'a mut dyn ArrayBuilder,
    path: &str,
    context: &str,
) -> Result<&'a mut ListBuilder<Box<dyn ArrayBuilder>>> {
    builder
        .as_any_mut()
        .downcast_mut::<ListBuilder<Box<dyn ArrayBuilder>>>()
        .ok_or_else(|| {
            arrow_builder_downcast_error(
                context,
                path,
                &DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            )
        })
}

fn struct_builder_mut<'a>(
    builder: &'a mut dyn ArrayBuilder,
    path: &str,
    context: &str,
) -> Result<&'a mut StructBuilder> {
    builder
        .as_any_mut()
        .downcast_mut::<StructBuilder>()
        .ok_or_else(|| {
            arrow_builder_downcast_error(context, path, &DataType::Struct(Fields::empty()))
        })
}

fn arrow_builder_downcast_error(context: &str, path: &str, data_type: &DataType) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "{context} nested output path '{path}' could not access Arrow builder for dtype {data_type:?}; no fallback execution was attempted"
    ))
}

fn scalar_family(value: &ScalarValue) -> &str {
    match value {
        ScalarValue::Boolean(_) => "boolean",
        ScalarValue::Int64(_) => "int64",
        ScalarValue::UInt64(_) => "uint64",
        ScalarValue::Float64(_) => "float64",
        ScalarValue::Utf8(_) => "utf8",
        ScalarValue::Date32(_) => "date32",
        ScalarValue::TimestampMicros(_) => "timestamp_micros",
        ScalarValue::Temporal(value) => value.dtype().as_str(),
        ScalarValue::Null => "null",
        ScalarValue::Binary(_) => "binary",
        ScalarValue::Decimal128 { .. } => "decimal128",
        ScalarValue::List(_) => "list",
        ScalarValue::Struct(_) => "struct",
    }
}

fn unexpected_sink_value(
    context: &str,
    column: &str,
    expected: &str,
    value: &ScalarValue,
) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "{context} column '{column}' expected {expected} but found {}",
        scalar_family(value)
    ))
}

#[allow(clippy::cast_precision_loss, clippy::too_many_lines)]
fn arrow_scalar_to_shardloom(
    array: &dyn Array,
    row_index: usize,
    column: &str,
    path: &Path,
    source_label: &str,
) -> Result<ScalarValue> {
    if crate::temporal_arrow::dtype(array.data_type()).is_some() {
        return crate::temporal_arrow::scalar(array, row_index);
    }
    if array.is_null(row_index) {
        return Ok(ScalarValue::Null);
    }
    if let Some(values) = array.as_any().downcast_ref::<BooleanArray>() {
        return Ok(ScalarValue::Boolean(values.value(row_index)));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int8Array>() {
        return Ok(ScalarValue::Int64(i64::from(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int16Array>() {
        return Ok(ScalarValue::Int64(i64::from(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
        return Ok(ScalarValue::Int64(i64::from(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        return Ok(ScalarValue::Int64(values.value(row_index)));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt8Array>() {
        return Ok(ScalarValue::UInt64(u64::from(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt16Array>() {
        return Ok(ScalarValue::UInt64(u64::from(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt32Array>() {
        return Ok(ScalarValue::UInt64(u64::from(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt64Array>() {
        return Ok(ScalarValue::UInt64(values.value(row_index)));
    }
    if let Some(values) = array.as_any().downcast_ref::<Float32Array>() {
        return Ok(ScalarValue::Float64(f64::from(values.value(row_index))));
    }
    if let Some(values) = array.as_any().downcast_ref::<Float64Array>() {
        return Ok(ScalarValue::Float64(values.value(row_index)));
    }
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        return Ok(ScalarValue::Utf8(values.value(row_index).to_string()));
    }
    if let Some(values) = array.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(ScalarValue::Utf8(values.value(row_index).to_string()));
    }
    if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        return Ok(ScalarValue::Utf8(values.value(row_index).to_string()));
    }
    if let Some(values) = array.as_any().downcast_ref::<BinaryArray>() {
        return Ok(ScalarValue::Binary(values.value(row_index).to_vec()));
    }
    if let Some(values) = array.as_any().downcast_ref::<LargeBinaryArray>() {
        return Ok(ScalarValue::Binary(values.value(row_index).to_vec()));
    }
    if let Some(values) = array.as_any().downcast_ref::<FixedSizeBinaryArray>() {
        return Ok(ScalarValue::Binary(values.value(row_index).to_vec()));
    }
    if let Some(values) = array.as_any().downcast_ref::<BinaryViewArray>() {
        return Ok(ScalarValue::Binary(values.value(row_index).to_vec()));
    }
    if let Some(values) = array.as_any().downcast_ref::<Decimal128Array>() {
        let DataType::Decimal128(precision, scale) = values.data_type() else {
            return Err(ShardLoomError::InvalidOperation(format!(
                "local {source_label} source '{}' column '{column}' reported Decimal128Array with non-decimal Arrow type {:?}",
                path.display(),
                values.data_type()
            )));
        };
        let scale = u8::try_from(*scale).map_err(|_| {
            ShardLoomError::InvalidOperation(format!(
                "local {source_label} source '{}' column '{column}' has unsupported negative decimal128 scale {}; scoped decimal sources require 0 <= scale <= precision",
                path.display(),
                scale
            ))
        })?;
        if scale > *precision {
            return Err(ShardLoomError::InvalidOperation(format!(
                "local {source_label} source '{}' column '{column}' has invalid decimal128({precision},{scale}) dtype; scoped decimal sources require scale <= precision",
                path.display()
            )));
        }
        return Ok(ScalarValue::Decimal128 {
            value: values.value(row_index),
            precision: *precision,
            scale,
        });
    }
    if let Some(values) = array.as_any().downcast_ref::<ListArray>() {
        return arrow_list_value_to_shardloom(&values.value(row_index), column, path, source_label);
    }
    if let Some(values) = array.as_any().downcast_ref::<LargeListArray>() {
        return arrow_list_value_to_shardloom(&values.value(row_index), column, path, source_label);
    }
    if let Some(values) = array.as_any().downcast_ref::<FixedSizeListArray>() {
        return arrow_list_value_to_shardloom(&values.value(row_index), column, path, source_label);
    }
    if let Some(values) = array.as_any().downcast_ref::<StructArray>() {
        let mut fields = Vec::with_capacity(values.num_columns());
        for (field, child) in values.fields().iter().zip(values.columns()) {
            let nested_column = format!("{column}.{}", field.name());
            fields.push((
                field.name().clone(),
                arrow_scalar_to_shardloom(
                    child.as_ref(),
                    row_index,
                    &nested_column,
                    path,
                    source_label,
                )?,
            ));
        }
        return Ok(ScalarValue::Struct(fields));
    }
    Err(ShardLoomError::InvalidOperation(format!(
        "local {source_label} source '{}' column '{column}' has unsupported Arrow type {:?}; scoped local-source runtime admits booleans, integers, floats, UTF-8 strings, binary byte arrays, decimal128, date32, timestamp_micros, list, and struct only",
        path.display(),
        array.data_type()
    )))
}

fn arrow_list_value_to_shardloom(
    value: &ArrayRef,
    column: &str,
    path: &Path,
    source_label: &str,
) -> Result<ScalarValue> {
    let mut values = Vec::with_capacity(value.len());
    for value_index in 0..value.len() {
        let nested_column = format!("{column}[{value_index}]");
        values.push(arrow_scalar_to_shardloom(
            value.as_ref(),
            value_index,
            &nested_column,
            path,
            source_label,
        )?);
    }
    Ok(ScalarValue::List(values))
}

#[cfg(all(test, feature = "vortex-write"))]
#[path = "universal_format_io_compression_tests.rs"]
mod compression_tests;

#[cfg(test)]
#[allow(clippy::too_many_lines)]
mod tests {
    use super::*;
    use arrow_array::ArrayAccessor as _;
    use arrow_array::builder::StringDictionaryBuilder;

    type FlatSinkRow = Vec<(String, ScalarValue)>;
    type FlatSinkRows = Vec<FlatSinkRow>;
    type BinarySinkEncoder = fn(&[String], &[FlatSinkRow]) -> Result<Vec<u8>>;
    type TypedSinkEncoder =
        fn(&[String], &[Option<LogicalDType>], &[FlatSinkRow]) -> Result<Vec<u8>>;

    #[test]
    fn inferred_text_column_chunks_preserve_allocation_geometry() {
        let value = ScalarValue::Utf8("x".repeat(165));
        let mut builder = InferredTextColumnBuilder::new("text", 0, 128, "test").unwrap();
        for _ in 0..384 {
            builder.append(&value).unwrap();
        }
        let (_, chunks) = builder.finish().unwrap();
        let mut reference = make_builder(&DataType::Utf8, 128);
        for _ in 0..128 {
            append_scalar_to_arrow_builder(
                reference.as_mut(),
                &DataType::Utf8,
                &value,
                "text",
                "test",
            )
            .unwrap();
        }
        let reference = reference.finish();
        assert_eq!(chunks.len(), 3);
        for chunk in chunks {
            assert_eq!(chunk.as_ref(), reference.as_ref());
            assert_eq!(
                chunk.get_array_memory_size(),
                reference.get_array_memory_size()
            );
        }
    }

    #[test]
    fn inferred_text_column_builder_backfills_nulls_and_invalidates_type_errors() {
        let mut builder = InferredTextColumnBuilder::new("value", 2, 2, "test").unwrap();
        builder.append(&ScalarValue::Null).unwrap();
        builder.append(&ScalarValue::Int64(i64::MAX)).unwrap();
        builder.append(&ScalarValue::Null).unwrap();
        let (field, arrays) = builder.finish().unwrap();
        assert_eq!(field, Field::new("value", DataType::Int64, true));
        assert_eq!(arrays.len(), 3);
        assert_eq!(arrays[0].as_ref(), &Int64Array::from(vec![None, None]));
        assert_eq!(
            arrays[1].as_ref(),
            &Int64Array::from(vec![None, Some(i64::MAX)])
        );
        assert_eq!(arrays[2].as_ref(), &Int64Array::from(vec![None]));
        let (field, arrays) = InferredTextColumnBuilder::new("empty", 3, 2, "test")
            .unwrap()
            .finish()
            .unwrap();
        assert_eq!(field, Field::new("empty", DataType::Utf8, true));
        assert_eq!(arrays.len(), 2);
        assert_eq!(arrays[0].null_count(), 2);
        assert_eq!(arrays[1].null_count(), 1);
        let mut builder = InferredTextColumnBuilder::new("value", 0, 2, "test").unwrap();
        builder.append(&ScalarValue::Int64(1)).unwrap();
        assert!(builder.append(&ScalarValue::Float64(1.0)).is_err());
        assert!(
            builder
                .append(&ScalarValue::Int64(2))
                .unwrap_err()
                .to_string()
                .contains("invalid after")
        );
        assert!(
            builder
                .finish()
                .unwrap_err()
                .to_string()
                .contains("invalid after")
        );
        assert!(InferredTextColumnBuilder::new("__shardloom_derived_bad", 0, 2, "test").is_err());
    }

    #[test]
    fn text_record_batch_builder_preserves_primitive_values_nulls_and_empty_batches() {
        let cases = [
            (DataType::Boolean, ScalarValue::Boolean(true)),
            (DataType::Int64, ScalarValue::Int64(i64::MIN)),
            (DataType::UInt64, ScalarValue::UInt64(u64::MAX)),
            (DataType::Float64, ScalarValue::Float64(-0.25)),
            (DataType::Utf8, ScalarValue::Utf8("é\n𝄞".into())),
            (DataType::Binary, ScalarValue::Binary(vec![0, 255, 42])),
            (DataType::Date32, ScalarValue::Date32(-1)),
            (
                DataType::Timestamp(TimeUnit::Microsecond, None),
                ScalarValue::TimestampMicros(-1),
            ),
        ];
        let columns = (0..cases.len())
            .map(|index| format!("c{index}"))
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .zip(&cases)
                .map(|(name, (dtype, _))| Field::new(name, dtype.clone(), true))
                .collect::<Vec<_>>(),
        ));
        let mut builder =
            TextRecordBatchBuilder::new(Arc::clone(&schema), &columns, 2, "test").unwrap();
        let values = cases
            .iter()
            .map(|(_, value)| value.clone())
            .collect::<Vec<_>>();
        builder.append_row(&values).unwrap();
        builder
            .append_row(&vec![ScalarValue::Null; columns.len()])
            .unwrap();
        let batch = builder.finish().unwrap();
        assert_eq!(batch.num_rows(), 2);
        for (index, (_, value)) in cases.iter().enumerate() {
            assert_eq!(
                arrow_scalar_to_shardloom(
                    batch.column(index).as_ref(),
                    0,
                    &columns[index],
                    Path::new("test"),
                    "test"
                )
                .unwrap(),
                *value
            );
            assert!(batch.column(index).is_null(1));
        }
        assert_eq!(
            TextRecordBatchBuilder::new(schema, &columns, 0, "test")
                .unwrap()
                .finish()
                .unwrap()
                .num_rows(),
            0
        );
    }

    #[test]
    fn text_record_batch_builder_rejects_schema_and_poisoned_rows() {
        let columns = vec!["a".into(), "b".into()];
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Boolean, true),
        ]));
        assert!(
            TextRecordBatchBuilder::new(Arc::clone(&schema), &["b".into(), "a".into()], 1, "test")
                .is_err()
        );
        assert!(
            TextRecordBatchBuilder::new(Arc::clone(&schema), &["a".into()], 1, "test").is_err()
        );
        for field in [
            Field::new("a", DataType::Int32, true),
            Field::new("__shardloom_derived_utf8_len_URL", DataType::Int64, true),
        ] {
            let names = vec![field.name().clone()];
            assert!(
                TextRecordBatchBuilder::new(Arc::new(Schema::new(vec![field])), &names, 1, "test")
                    .is_err()
            );
        }
        let valid = [ScalarValue::Int64(1), ScalarValue::Boolean(true)];
        for invalid in [
            vec![ScalarValue::Int64(2)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(3)],
        ] {
            let mut builder =
                TextRecordBatchBuilder::new(Arc::clone(&schema), &columns, 3, "test").unwrap();
            builder.append_row(&valid).unwrap();
            assert!(builder.append_row(&invalid).is_err());
            assert!(
                builder
                    .append_row(&valid)
                    .unwrap_err()
                    .to_string()
                    .contains("invalid after")
            );
            assert!(
                builder
                    .finish()
                    .unwrap_err()
                    .to_string()
                    .contains("invalid after")
            );
        }
    }

    #[test]
    fn embedded_url_domain_capacity_is_bounded_by_expected_domain_cardinality() {
        assert_eq!(embedded_url_domain_code_capacity(0), 0);
        assert_eq!(embedded_url_domain_code_capacity(8), 8);
        assert_eq!(embedded_url_domain_code_capacity(1_000_000), 4096);
        assert_eq!(embedded_url_domain_bytes_capacity(1_000_000), 65_536);
    }

    fn binary_source_with_column(column: &str, array: ArrayRef) -> FlatLocalColumnarSource {
        let schema = Arc::new(Schema::new(vec![Field::new(
            column,
            array.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![array]).expect("record batch");
        FlatLocalColumnarSource {
            header: vec![column.to_string()],
            column_dtypes: vec![Some(LogicalDType::Binary)],
            column_arrow_dtypes: vec![Some(DataType::Binary)],
            materialized_columns: vec![column.to_string()],
            reader_projection_columns: vec![column.to_string()],
            row_count: batch.num_rows(),
            batches: vec![batch],
        }
    }

    fn assert_binary_materialization(column: &str, array: ArrayRef) {
        let table = materialize_flat_columnar_source_to_scalar_table(
            &binary_source_with_column(column, array),
            Path::new("target/binary.arrow"),
            "Arrow IPC",
        )
        .expect("materialize binary column");

        assert_eq!(table.header, vec![column.to_string()]);
        assert_eq!(table.reader_projection_columns, vec![column.to_string()]);
        assert_eq!(table.rows.len(), 3);
        assert_eq!(
            table.rows[0].get(column),
            Some(&ScalarValue::Binary(vec![0x00, 0xff, 0x10]))
        );
        assert_eq!(table.rows[1].get(column), Some(&ScalarValue::Null));
        assert_eq!(
            table.rows[2].get(column),
            Some(&ScalarValue::Binary(b"raw".to_vec()))
        );
    }

    struct TestRecordBatchReader {
        schema: SchemaRef,
        batches: std::collections::VecDeque<RecordBatch>,
    }

    impl Iterator for TestRecordBatchReader {
        type Item = std::result::Result<RecordBatch, ArrowError>;

        fn next(&mut self) -> Option<Self::Item> {
            self.batches.pop_front().map(Ok)
        }
    }

    impl RecordBatchReader for TestRecordBatchReader {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    #[test]
    fn product_columnar_stream_batch_size_uses_product_policy_not_smoke_cap() {
        assert_eq!(product_columnar_stream_record_batch_rows(0), 1);
        assert_eq!(product_columnar_stream_record_batch_rows(10), 10);
        assert_eq!(
            product_columnar_stream_record_batch_rows(
                PRODUCT_COLUMNAR_LARGE_STREAM_ROW_THRESHOLD - 1
            ),
            PRODUCT_COLUMNAR_STREAM_RECORD_BATCH_ROWS
        );
        assert_eq!(
            product_columnar_stream_record_batch_rows(PRODUCT_COLUMNAR_LARGE_STREAM_ROW_THRESHOLD),
            PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS
        );
        assert_eq!(
            product_columnar_stream_record_batch_rows(usize::MAX),
            PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS
        );
        const {
            assert!(PRODUCT_COLUMNAR_STREAM_RECORD_BATCH_ROWS > SCOPED_COMPAT_RECORD_BATCH_ROWS);
            assert!(
                PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS
                    > PRODUCT_COLUMNAR_STREAM_RECORD_BATCH_ROWS
            );
        }
    }

    #[test]
    fn text_rows_stream_source_builds_lazy_schema_stable_batches() {
        let header = vec!["id".to_string(), "label".to_string()];
        let rows = vec![
            vec![
                ("id".to_string(), ScalarValue::Int64(1)),
                ("label".to_string(), ScalarValue::Utf8("alpha".to_string())),
            ],
            vec![
                ("id".to_string(), ScalarValue::Int64(2)),
                ("label".to_string(), ScalarValue::Null),
            ],
            vec![
                ("id".to_string(), ScalarValue::Null),
                ("label".to_string(), ScalarValue::Utf8("gamma".to_string())),
            ],
            vec![
                ("id".to_string(), ScalarValue::Int64(4)),
                ("label".to_string(), ScalarValue::Utf8("delta".to_string())),
            ],
            vec![
                ("id".to_string(), ScalarValue::Int64(5)),
                (
                    "label".to_string(),
                    ScalarValue::Utf8("epsilon".to_string()),
                ),
            ],
        ];
        let mut source = stream_flat_text_rows_columnar_source(
            header.clone(),
            vec![None, None],
            vec![None, None],
            header.clone(),
            header,
            rows,
            2,
            "CSV",
        )
        .expect("text rows stream source");

        assert_eq!(source.row_count_hint, Some(5));
        assert_eq!(source.record_batch_count_hint, Some(3));
        assert_eq!(source.source_stream_batch_size, 2);
        assert_eq!(
            source.source_stream_policy,
            "typed_text_record_batch_stream_batch_size_65536_rows"
        );
        assert_eq!(
            source.ingest_executor_status,
            "lazy_typed_text_record_batch_builder"
        );
        assert_eq!(
            source.ingest_executor_kind,
            "lazy_text_rows_to_arrow_record_batch_reader"
        );

        let reader_schema = source.reader.schema();
        assert_eq!(
            &source.column_arrow_dtypes[..2],
            &[Some(DataType::Int64), Some(DataType::Utf8)]
        );
        assert_eq!(reader_schema.field(0).data_type(), &DataType::Int64);
        assert!(reader_schema.field(0).is_nullable());
        assert_eq!(reader_schema.field(1).data_type(), &DataType::Utf8);
        assert!(reader_schema.field(1).is_nullable());

        let first = source
            .reader
            .next()
            .expect("first batch")
            .expect("first ok");
        let second = source
            .reader
            .next()
            .expect("second batch")
            .expect("second ok");
        let third = source
            .reader
            .next()
            .expect("third batch")
            .expect("third ok");
        assert_eq!(first.schema(), reader_schema);
        assert_eq!(second.schema(), reader_schema);
        assert_eq!(third.schema(), reader_schema);
        assert_eq!(first.num_rows(), 2);
        assert_eq!(second.num_rows(), 2);
        assert_eq!(third.num_rows(), 1);
        let second_ids = second
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("second id array");
        assert!(second_ids.is_null(0));
        assert_eq!(second_ids.value(1), 4);
        assert!(source.reader.next().is_none());
    }

    #[test]
    fn text_rows_stream_source_admits_large_product_batch_units() {
        let header = vec!["id".to_string(), "label".to_string()];
        let rows = (0..3)
            .map(|id| {
                vec![
                    ("id".to_string(), ScalarValue::Int64(id)),
                    (
                        "label".to_string(),
                        ScalarValue::Utf8(format!("label-{id}")),
                    ),
                ]
            })
            .collect::<Vec<_>>();
        let source = stream_flat_text_rows_columnar_source(
            header.clone(),
            vec![Some(LogicalDType::Int64), Some(LogicalDType::Utf8)],
            vec![Some(DataType::Int64), Some(DataType::Utf8)],
            header.clone(),
            header,
            rows,
            PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS,
            "CSV",
        )
        .expect("large product text stream source");

        assert_eq!(
            source.source_stream_batch_size,
            PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS
        );
        assert_eq!(source.record_batch_count_hint, Some(1));
        assert_eq!(
            source.source_stream_policy,
            "typed_text_record_batch_stream_batch_size_262144_rows"
        );
        assert_eq!(
            source.source_stream_unit_row_ranges.as_deref(),
            Some(&[(0, 3)][..])
        );
    }

    #[test]
    fn text_rows_stream_metadata_tracks_empty_and_null_prefix_schema() {
        for (hint, values, expected) in [
            (Some(LogicalDType::Int64), vec![], DataType::Int64),
            (None, vec![], DataType::Utf8),
            (None, vec![ScalarValue::Null], DataType::Utf8),
            (
                None,
                vec![ScalarValue::Null, ScalarValue::Boolean(true)],
                DataType::Boolean,
            ),
        ] {
            let header = vec!["value".to_string()];
            let rows = values
                .into_iter()
                .map(|value| vec![("value".to_string(), value)])
                .collect();
            let mut source = stream_flat_text_rows_columnar_source(
                header.clone(),
                vec![hint],
                vec![None],
                header.clone(),
                header,
                rows,
                1,
                "JSON",
            )
            .expect("typed text stream");
            assert_eq!(source.column_arrow_dtypes[0], Some(expected.clone()));
            assert_eq!(source.reader.schema().field(0).data_type(), &expected);
            for batch in &mut source.reader {
                assert_eq!(
                    batch.expect("batch").schema().field(0).data_type(),
                    &expected
                );
            }
        }
    }

    #[test]
    fn text_rows_stream_source_embeds_exact_hidden_string_metadata() {
        use arrow_array::DictionaryArray;

        let header = vec![
            "URL".to_string(),
            "Referer".to_string(),
            "SearchPhrase".to_string(),
            "PlainNote".to_string(),
            "raw_event_time".to_string(),
        ];
        let rows = vec![
            vec![
                (
                    "URL".to_string(),
                    ScalarValue::Utf8("https://www.example.com/a".to_string()),
                ),
                (
                    "Referer".to_string(),
                    ScalarValue::Utf8("http://www.google.com/search".to_string()),
                ),
                ("SearchPhrase".to_string(), ScalarValue::Utf8(String::new())),
                (
                    "PlainNote".to_string(),
                    ScalarValue::Utf8("plain".to_string()),
                ),
                (
                    "raw_event_time".to_string(),
                    ScalarValue::Utf8("not-a-timestamp".to_string()),
                ),
            ],
            vec![
                ("URL".to_string(), ScalarValue::Null),
                (
                    "Referer".to_string(),
                    ScalarValue::Utf8("https://docs.rs/crate".to_string()),
                ),
                (
                    "SearchPhrase".to_string(),
                    ScalarValue::Utf8("rust".to_string()),
                ),
                (
                    "PlainNote".to_string(),
                    ScalarValue::Utf8("note".to_string()),
                ),
                (
                    "raw_event_time".to_string(),
                    ScalarValue::Utf8("still dirty".to_string()),
                ),
            ],
        ];
        let mut source = stream_flat_text_rows_columnar_source(
            header.clone(),
            vec![None, None, None, None, None],
            vec![None, None, None, None, None],
            header.clone(),
            header,
            rows,
            64,
            "JSONL",
        )
        .expect("text rows stream source");

        let names = source
            .reader
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert!(names.contains(&"__shardloom_derived_utf8_len_URL".to_string()));
        assert!(names.contains(&"__shardloom_derived_url_domain_URL".to_string()));
        assert!(names.contains(&"__shardloom_derived_utf8_len_Referer".to_string()));
        assert!(names.contains(&"__shardloom_derived_url_domain_Referer".to_string()));
        assert!(names.contains(&"__shardloom_derived_utf8_len_SearchPhrase".to_string()));
        assert!(
            !names.contains(&"__shardloom_derived_utf8_len_PlainNote".to_string()),
            "ordinary non-candidate text columns do not get hidden length columns by default"
        );
        assert!(
            !names.contains(&"__shardloom_derived_url_domain_SearchPhrase".to_string()),
            "non-URL text columns get exact length metadata, not URL-domain metadata"
        );
        assert!(
            !names.contains(&"__shardloom_derived_extract_minute_raw_event_time".to_string()),
            "dirty timestamp text columns must not get eager minute parsing metadata"
        );
        assert!(
            !names.contains(&"__shardloom_derived_date_trunc_minute_raw_event_time".to_string()),
            "dirty timestamp text columns must not get eager date-trunc metadata"
        );
        assert!(
            source
                .source_dictionary_preservation_status
                .contains("embedded_derived_columns=")
        );

        let batch = source.reader.next().expect("batch").expect("batch ok");
        let referer_len_index = names
            .iter()
            .position(|name| name == "__shardloom_derived_utf8_len_Referer")
            .expect("referer len");
        let referer_domain_index = names
            .iter()
            .position(|name| name == "__shardloom_derived_url_domain_Referer")
            .expect("referer domain");
        let search_len_index = names
            .iter()
            .position(|name| name == "__shardloom_derived_utf8_len_SearchPhrase")
            .expect("search len");
        let referer_lengths = batch
            .column(referer_len_index)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .expect("referer dictionary lengths");
        let referer_length_values = referer_lengths
            .values()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .expect("referer length dictionary values");
        assert_eq!(
            referer_length_values
                .value(dictionary_code_index(referer_lengths, 0).expect("row 0 length code")),
            u32::try_from("http://www.google.com/search".len()).expect("len")
        );
        assert_eq!(
            referer_length_values
                .value(dictionary_code_index(referer_lengths, 1).expect("row 1 length code")),
            u32::try_from("https://docs.rs/crate".len()).expect("len")
        );
        assert_eq!(
            referer_length_values.len(),
            2,
            "full-adapter derived lengths should be compact dictionary values, not a per-row value vector"
        );
        let referer_domains = batch
            .column(referer_domain_index)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .expect("referer domains");
        let referer_domains = referer_domains
            .downcast_dict::<StringArray>()
            .expect("referer domain dictionary values");
        assert_eq!(referer_domains.value(0), "google.com");
        assert_eq!(referer_domains.value(1), "docs.rs");
        let search_lengths = batch
            .column(search_len_index)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .expect("search dictionary lengths");
        let search_length_values = search_lengths
            .values()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .expect("search length dictionary values");
        assert_eq!(
            search_length_values
                .value(dictionary_code_index(search_lengths, 0).expect("row 0 search length")),
            0
        );
        assert_eq!(
            search_length_values
                .value(dictionary_code_index(search_lengths, 1).expect("row 1 search length")),
            4
        );
    }

    #[test]
    fn source_native_dictionary_stream_embeds_url_metadata_without_row_string_synthesis() {
        use arrow_array::DictionaryArray;

        let mut builder = StringDictionaryBuilder::<Int32Type>::new();
        builder
            .append("https://www.google.com/search")
            .expect("append google");
        builder
            .append("https://docs.rs/crate")
            .expect("append docs");
        builder
            .append("https://www.google.com/search")
            .expect("append google repeat");
        builder.append_null();
        let url_dictionary = Arc::new(builder.finish()) as ArrayRef;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "URL",
            url_dictionary.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![url_dictionary])
            .expect("dictionary batch");
        let first_batch_profile = Some(first_batch_profile::FirstBatchProfile::from_record_batch(
            &batch,
        ));
        let source = FlatLocalColumnarStreamSource {
            header: vec!["URL".to_string()],
            column_dtypes: vec![Some(LogicalDType::Utf8)],
            column_arrow_dtypes: vec![Some(schema.field(0).data_type().clone())],
            materialized_columns: vec!["URL".to_string()],
            reader_projection_columns: vec!["URL".to_string()],
            row_count_hint: Some(4),
            record_batch_count_hint: Some(1),
            source_stream_batch_size: 4,
            source_stream_unit_count_hint: Some(1),
            source_stream_unit_row_ranges: Some(vec![(0, 4)]),
            source_stream_unit_hint_kind: "test_dictionary_record_batch".to_string(),
            source_stream_policy: "test_dictionary_source_native_units".to_string(),
            source_dictionary_preservation_status: "test_dictionary_preservation_available"
                .to_string(),
            ingest_executor_status: "serial_pull_reader".to_string(),
            ingest_executor_kind: "test_dictionary_record_batch_reader".to_string(),
            ingest_executor_requested_parallelism: 1,
            ingest_executor_applied_parallelism: 1,
            ingest_executor_unit_count_hint: Some(1),
            source_identities: Vec::new(),
            #[cfg(feature = "vortex-write")]
            ingest_runtime: None,
            embedded_derived_build_micros: new_embedded_derived_build_micros_counter(),
            first_batch_profile,
            reader: Box::new(VecRecordBatchReader::new(schema, VecDeque::from([batch]))),
        };

        let mut source = with_source_native_embedded_derived_columns_columnar_stream_source(source);

        assert!(
            source.source_dictionary_preservation_status.contains(
                "embedded_derived_column_mode=source_native_dictionary_or_typed_time_only"
            ),
            "{}",
            source.source_dictionary_preservation_status
        );
        assert!(
            !source
                .source_dictionary_preservation_status
                .contains("not_synthesized_source_native_columnar_adapter"),
            "{}",
            source.source_dictionary_preservation_status
        );
        let names = source
            .reader
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            vec![
                "URL".to_string(),
                "__shardloom_derived_utf8_len_URL".to_string(),
                "__shardloom_derived_url_domain_URL".to_string()
            ]
        );
        let batch = source.reader.next().expect("batch").expect("batch ok");
        let lengths = batch
            .column(1)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .expect("dictionary-backed lengths");
        let lengths = lengths
            .downcast_dict::<UInt32Array>()
            .expect("length values");
        assert_eq!(
            lengths.value(0),
            u32::try_from("https://www.google.com/search".len()).expect("len")
        );
        assert_eq!(
            lengths.value(1),
            u32::try_from("https://docs.rs/crate".len()).expect("len")
        );
        assert_eq!(lengths.value(2), lengths.value(0));
        assert!(lengths.is_null(3));

        let domains = batch
            .column(2)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .expect("domains");
        let domain_values = domains
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("domain values");
        assert_eq!(
            domain_values.len(),
            2,
            "hidden domain dictionary should collapse repeated URL domains"
        );
        assert_eq!(
            domain_values.value(dictionary_code_index(domains, 0).expect("row 0 domain code")),
            "google.com"
        );
        assert_eq!(
            domain_values.value(dictionary_code_index(domains, 1).expect("row 1 domain code")),
            "docs.rs"
        );
        assert_eq!(
            domain_values.value(dictionary_code_index(domains, 2).expect("row 2 domain code")),
            "google.com"
        );
        assert!(domains.is_null(3));
        assert!(source.reader.next().is_none());
    }

    #[test]
    fn source_native_dictionary_stream_preserves_non_i32_dictionary_key_metadata() {
        use arrow_array::DictionaryArray;

        let mut builder = StringDictionaryBuilder::<UInt8Type>::new();
        builder
            .append("https://example.com/a")
            .expect("append example");
        builder
            .append("https://docs.rs/crate")
            .expect("append docs");
        builder
            .append("https://example.com/a")
            .expect("append example repeat");
        let url_dictionary = Arc::new(builder.finish()) as ArrayRef;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "URL",
            url_dictionary.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![url_dictionary])
            .expect("dictionary batch");
        let first_batch_profile = Some(first_batch_profile::FirstBatchProfile::from_record_batch(
            &batch,
        ));
        let source = FlatLocalColumnarStreamSource {
            header: vec!["URL".to_string()],
            column_dtypes: vec![Some(LogicalDType::Utf8)],
            column_arrow_dtypes: vec![Some(schema.field(0).data_type().clone())],
            materialized_columns: vec!["URL".to_string()],
            reader_projection_columns: vec!["URL".to_string()],
            row_count_hint: Some(3),
            record_batch_count_hint: Some(1),
            source_stream_batch_size: 3,
            source_stream_unit_count_hint: Some(1),
            source_stream_unit_row_ranges: Some(vec![(0, 3)]),
            source_stream_unit_hint_kind: "test_u8_dictionary_record_batch".to_string(),
            source_stream_policy: "test_u8_dictionary_source_native_units".to_string(),
            source_dictionary_preservation_status: "test_dictionary_preservation_available"
                .to_string(),
            ingest_executor_status: "serial_pull_reader".to_string(),
            ingest_executor_kind: "test_dictionary_record_batch_reader".to_string(),
            ingest_executor_requested_parallelism: 1,
            ingest_executor_applied_parallelism: 1,
            ingest_executor_unit_count_hint: Some(1),
            source_identities: Vec::new(),
            #[cfg(feature = "vortex-write")]
            ingest_runtime: None,
            embedded_derived_build_micros: new_embedded_derived_build_micros_counter(),
            first_batch_profile,
            reader: Box::new(VecRecordBatchReader::new(schema, VecDeque::from([batch]))),
        };

        let mut source = with_source_native_embedded_derived_columns_columnar_stream_source(source);

        assert_eq!(
            source
                .reader
                .schema()
                .field_with_name("__shardloom_derived_utf8_len_URL")
                .expect("length field")
                .data_type(),
            &DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::UInt32))
        );
        assert_eq!(
            source
                .reader
                .schema()
                .field_with_name("__shardloom_derived_url_domain_URL")
                .expect("domain field")
                .data_type(),
            &DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8))
        );
        let batch = source.reader.next().expect("batch").expect("batch ok");
        let lengths = batch
            .column(1)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt8Type>>()
            .expect("u8 length dictionary");
        let lengths = lengths
            .downcast_dict::<UInt32Array>()
            .expect("length values");
        assert_eq!(
            lengths.value(0),
            u32::try_from("https://example.com/a".len()).expect("len")
        );
        assert_eq!(
            lengths.value(1),
            u32::try_from("https://docs.rs/crate".len()).expect("len")
        );
        assert_eq!(lengths.value(2), lengths.value(0));

        let domains = batch
            .column(2)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt8Type>>()
            .expect("u8 domain dictionary");
        let domain_values = domains
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("domain values");
        assert_eq!(domain_values.len(), 2);
        assert_eq!(
            domain_values.value(dictionary_code_index(domains, 0).expect("row 0 domain code")),
            "example.com"
        );
        assert_eq!(
            domain_values.value(dictionary_code_index(domains, 1).expect("row 1 domain code")),
            "docs.rs"
        );
        assert_eq!(
            domain_values.value(dictionary_code_index(domains, 2).expect("row 2 domain code")),
            "example.com"
        );
        assert!(source.reader.next().is_none());
    }

    #[test]
    fn source_native_typed_time_stream_embeds_compact_minute_metadata() {
        let event_time = Arc::new(Int64Array::from(vec![
            1_700_002_800_i64,
            1_700_002_860,
            1_700_006_399,
            1_700_006_400,
        ])) as ArrayRef;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "EventTime",
            DataType::Int64,
            true,
        )]));
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![event_time]).expect("time batch");
        let first_batch_profile = Some(first_batch_profile::FirstBatchProfile::from_record_batch(
            &batch,
        ));
        let source = FlatLocalColumnarStreamSource {
            header: vec!["EventTime".to_string()],
            column_dtypes: vec![Some(LogicalDType::Int64)],
            column_arrow_dtypes: vec![Some(DataType::Int64)],
            materialized_columns: vec!["EventTime".to_string()],
            reader_projection_columns: vec!["EventTime".to_string()],
            row_count_hint: Some(4),
            record_batch_count_hint: Some(1),
            source_stream_batch_size: 4,
            source_stream_unit_count_hint: Some(1),
            source_stream_unit_row_ranges: Some(vec![(0, 4)]),
            source_stream_unit_hint_kind: "test_typed_time_record_batch".to_string(),
            source_stream_policy: "test_typed_time_source_native_units".to_string(),
            source_dictionary_preservation_status: "test_typed_time_source_native".to_string(),
            ingest_executor_status: "serial_pull_reader".to_string(),
            ingest_executor_kind: "test_typed_time_record_batch_reader".to_string(),
            ingest_executor_requested_parallelism: 1,
            ingest_executor_applied_parallelism: 1,
            ingest_executor_unit_count_hint: Some(1),
            source_identities: Vec::new(),
            #[cfg(feature = "vortex-write")]
            ingest_runtime: None,
            embedded_derived_build_micros: new_embedded_derived_build_micros_counter(),
            first_batch_profile,
            reader: Box::new(VecRecordBatchReader::new(schema, VecDeque::from([batch]))),
        };

        let mut source = with_source_native_embedded_derived_columns_columnar_stream_source(source);

        let names = source
            .reader
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            vec![
                "EventTime".to_string(),
                "__shardloom_derived_extract_minute_EventTime".to_string(),
                "__shardloom_derived_date_trunc_minute_EventTime".to_string()
            ]
        );
        let batch = source.reader.next().expect("batch").expect("batch ok");
        let minutes = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .expect("minute keys");
        assert_eq!(minutes.value(0), 0);
        assert_eq!(minutes.value(1), 1);
        assert_eq!(minutes.value(2), 59);
        assert_eq!(minutes.value(3), 0);
        let minute_buckets = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("minute bucket keys");
        assert_eq!(minute_buckets.value(0), 1_700_002_800);
        assert_eq!(minute_buckets.value(1), 1_700_002_860);
        assert_eq!(minute_buckets.value(2), 1_700_006_340);
        assert_eq!(minute_buckets.value(3), 1_700_006_400);
        assert!(source.reader.next().is_none());
    }

    #[test]
    fn source_native_timestamp_units_embed_compact_minute_metadata() {
        let seconds =
            Arc::new(TimestampSecondArray::from(vec![0_i64, 60, 3_599, 3_600])) as ArrayRef;
        let millis = Arc::new(TimestampMillisecondArray::from(vec![
            0_i64, 60_000, 3_599_000, 3_600_000,
        ])) as ArrayRef;
        let nanos = Arc::new(TimestampNanosecondArray::from(vec![
            0_i64,
            60_000_000_000,
            3_599_000_000_000,
            3_600_000_000_000,
        ])) as ArrayRef;
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "EventTime",
                DataType::Timestamp(TimeUnit::Second, None),
                true,
            ),
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new(
                "click_timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![seconds, millis, nanos])
            .expect("timestamp batch");
        let first_batch_profile = Some(first_batch_profile::FirstBatchProfile::from_record_batch(
            &batch,
        ));
        let source = FlatLocalColumnarStreamSource {
            header: vec![
                "EventTime".to_string(),
                "event_time".to_string(),
                "click_timestamp".to_string(),
            ],
            column_dtypes: vec![
                Some(LogicalDType::TimestampMicros),
                Some(LogicalDType::TimestampMicros),
                Some(LogicalDType::TimestampMicros),
            ],
            column_arrow_dtypes: vec![
                Some(DataType::Timestamp(TimeUnit::Second, None)),
                Some(DataType::Timestamp(TimeUnit::Millisecond, None)),
                Some(DataType::Timestamp(TimeUnit::Nanosecond, None)),
            ],
            materialized_columns: vec![
                "EventTime".to_string(),
                "event_time".to_string(),
                "click_timestamp".to_string(),
            ],
            reader_projection_columns: vec![
                "EventTime".to_string(),
                "event_time".to_string(),
                "click_timestamp".to_string(),
            ],
            row_count_hint: Some(4),
            record_batch_count_hint: Some(1),
            source_stream_batch_size: 4,
            source_stream_unit_count_hint: Some(1),
            source_stream_unit_row_ranges: Some(vec![(0, 4)]),
            source_stream_unit_hint_kind: "test_timestamp_units_record_batch".to_string(),
            source_stream_policy: "test_timestamp_units_source_native_units".to_string(),
            source_dictionary_preservation_status: "test_timestamp_units_source_native".to_string(),
            ingest_executor_status: "serial_pull_reader".to_string(),
            ingest_executor_kind: "test_timestamp_units_record_batch_reader".to_string(),
            ingest_executor_requested_parallelism: 1,
            ingest_executor_applied_parallelism: 1,
            ingest_executor_unit_count_hint: Some(1),
            source_identities: Vec::new(),
            #[cfg(feature = "vortex-write")]
            ingest_runtime: None,
            embedded_derived_build_micros: new_embedded_derived_build_micros_counter(),
            first_batch_profile,
            reader: Box::new(VecRecordBatchReader::new(schema, VecDeque::from([batch]))),
        };

        let mut source = with_source_native_embedded_derived_columns_columnar_stream_source(source);

        let names = source
            .reader
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            vec![
                "EventTime".to_string(),
                "event_time".to_string(),
                "click_timestamp".to_string(),
                "__shardloom_derived_extract_minute_EventTime".to_string(),
                "__shardloom_derived_date_trunc_minute_EventTime".to_string(),
                "__shardloom_derived_extract_minute_event_time".to_string(),
                "__shardloom_derived_date_trunc_minute_event_time".to_string(),
                "__shardloom_derived_extract_minute_click_timestamp".to_string(),
                "__shardloom_derived_date_trunc_minute_click_timestamp".to_string(),
            ]
        );
        let batch = source.reader.next().expect("batch").expect("batch ok");
        for column_index in [3, 5, 7] {
            let minutes = batch
                .column(column_index)
                .as_any()
                .downcast_ref::<UInt8Array>()
                .expect("minute keys");
            assert_eq!(minutes.value(0), 0);
            assert_eq!(minutes.value(1), 1);
            assert_eq!(minutes.value(2), 59);
            assert_eq!(minutes.value(3), 0);
        }
        for column_index in [4, 6, 8] {
            let minute_buckets = batch
                .column(column_index)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("minute bucket keys");
            assert_eq!(minute_buckets.value(0), 0);
            assert_eq!(minute_buckets.value(1), 60);
            assert_eq!(minute_buckets.value(2), 3_540);
            assert_eq!(minute_buckets.value(3), 3_600);
        }
        assert!(source.reader.next().is_none());
    }

    #[test]
    fn text_rows_stream_source_rejects_reserved_hidden_derived_columns() {
        let header = vec![
            "URL".to_string(),
            "__shardloom_derived_url_domain_URL".to_string(),
        ];
        let rows = vec![vec![
            (
                "URL".to_string(),
                ScalarValue::Utf8("https://example.com/path".to_string()),
            ),
            (
                "__shardloom_derived_url_domain_URL".to_string(),
                ScalarValue::Utf8("attacker-controlled.example".to_string()),
            ),
        ]];

        let Err(error) = stream_flat_text_rows_columnar_source(
            header.clone(),
            vec![None, None],
            vec![None, None],
            header.clone(),
            header,
            rows,
            64,
            "JSONL",
        ) else {
            panic!("reserved hidden derived columns must be rejected");
        };

        let message = error.to_string();
        assert!(
            message.contains("reserved ShardLoom hidden derived column"),
            "{message}"
        );
        assert!(message.contains("no fallback execution was attempted"));
    }

    #[test]
    fn schema_stable_record_batch_rejects_reserved_hidden_derived_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("URL", DataType::Utf8, true),
            Field::new("__shardloom_derived_url_domain_URL", DataType::Utf8, true),
        ]));
        let columns = vec![
            "URL".to_string(),
            "__shardloom_derived_url_domain_URL".to_string(),
        ];
        let rows = vec![vec![
            (
                "URL".to_string(),
                ScalarValue::Utf8("https://example.com/path".to_string()),
            ),
            (
                "__shardloom_derived_url_domain_URL".to_string(),
                ScalarValue::Utf8("attacker-controlled.example".to_string()),
            ),
        ]];

        let Err(error) =
            flat_rows_to_record_batch_with_schema(schema, &columns, &rows, "schema batch")
        else {
            panic!("reserved hidden derived columns must be rejected");
        };

        let message = error.to_string();
        assert!(
            message.contains("reserved ShardLoom hidden derived column"),
            "{message}"
        );
        assert!(message.contains("no fallback execution was attempted"));
    }

    #[test]
    fn capillary_prefetch_stream_source_preserves_order_and_records_executor() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch_1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .expect("first batch");
        let batch_2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![3]))],
        )
        .expect("second batch");
        let source = FlatLocalColumnarStreamSource {
            header: vec!["id".to_string()],
            column_dtypes: vec![Some(LogicalDType::Int64)],
            column_arrow_dtypes: vec![Some(DataType::Int64)],
            materialized_columns: vec!["id".to_string()],
            reader_projection_columns: vec!["id".to_string()],
            row_count_hint: Some(3),
            record_batch_count_hint: Some(2),
            source_stream_batch_size: 0,
            source_stream_unit_count_hint: Some(2),
            source_stream_unit_row_ranges: Some(vec![(0, 2), (2, 3)]),
            source_stream_unit_hint_kind: "test_record_batch_count".to_string(),
            source_stream_policy: "test_source_defined_record_batches".to_string(),
            source_dictionary_preservation_status: "test_not_applicable".to_string(),
            ingest_executor_status: "serial_pull_reader".to_string(),
            ingest_executor_kind: "test_record_batch_reader".to_string(),
            ingest_executor_requested_parallelism: 1,
            ingest_executor_applied_parallelism: 1,
            ingest_executor_unit_count_hint: Some(2),
            source_identities: Vec::new(),
            #[cfg(feature = "vortex-write")]
            ingest_runtime: None,
            embedded_derived_build_micros: new_embedded_derived_build_micros_counter(),
            first_batch_profile: None,
            reader: Box::new(TestRecordBatchReader {
                schema,
                batches: std::collections::VecDeque::from([batch_1, batch_2]),
            }),
        };

        let mut source = with_capillary_prefetch_columnar_stream_source(source, 4).unwrap();

        #[cfg(feature = "vortex-write")]
        {
            assert_eq!(
                source.ingest_executor_status,
                "bounded_shared_runtime_source"
            );
            assert_eq!(
                source.ingest_executor_kind,
                "ordered_source_tasks_on_shared_native_ingest_runtime"
            );
        }
        #[cfg(not(feature = "vortex-write"))]
        {
            assert_eq!(
                source.ingest_executor_status,
                "bounded_capillary_prefetch_active"
            );
            assert_eq!(
                source.ingest_executor_kind,
                "source_reader_to_vortex_writer_prefetch_pipeline"
            );
        }
        assert_eq!(source.ingest_executor_requested_parallelism, 4);
        assert_eq!(
            source.ingest_executor_applied_parallelism, 1,
            "the admitted ordered source-task window has one task"
        );
        assert_eq!(source.ingest_executor_unit_count_hint, Some(2));
        assert_eq!(source.source_stream_batch_size, 0);
        assert_eq!(source.source_stream_unit_count_hint, Some(2));
        assert_eq!(
            source.source_stream_unit_row_ranges.as_deref(),
            Some(&[(0, 2), (2, 3)][..])
        );
        assert_eq!(
            source.source_stream_unit_hint_kind,
            "test_record_batch_count"
        );
        assert_eq!(
            source.source_stream_policy,
            "test_source_defined_record_batches"
        );
        assert_eq!(
            source.source_dictionary_preservation_status,
            "test_not_applicable"
        );
        let first = source
            .reader
            .next()
            .expect("first batch")
            .expect("first batch ok");
        let second = source
            .reader
            .next()
            .expect("second batch")
            .expect("second batch ok");
        assert_eq!(first.num_rows(), 2);
        assert_eq!(second.num_rows(), 1);
        assert!(source.reader.next().is_none());
    }

    #[test]
    fn capillary_prefetch_uses_default_second_lane_for_bounded_source_overlap() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .expect("batch");
        let source = FlatLocalColumnarStreamSource {
            header: vec!["id".to_string()],
            column_dtypes: vec![Some(LogicalDType::Int64)],
            column_arrow_dtypes: vec![Some(DataType::Int64)],
            materialized_columns: vec!["id".to_string()],
            reader_projection_columns: vec!["id".to_string()],
            row_count_hint: Some(3),
            record_batch_count_hint: Some(1),
            source_stream_batch_size: 0,
            source_stream_unit_count_hint: Some(1),
            source_stream_unit_row_ranges: Some(vec![(0, 3)]),
            source_stream_unit_hint_kind: "test_record_batch_count".to_string(),
            source_stream_policy: "test_source_defined_record_batches".to_string(),
            source_dictionary_preservation_status: "test_not_applicable".to_string(),
            ingest_executor_status: "serial_pull_reader".to_string(),
            ingest_executor_kind: "test_record_batch_reader".to_string(),
            ingest_executor_requested_parallelism: 1,
            ingest_executor_applied_parallelism: 1,
            ingest_executor_unit_count_hint: Some(1),
            source_identities: Vec::new(),
            #[cfg(feature = "vortex-write")]
            ingest_runtime: None,
            embedded_derived_build_micros: new_embedded_derived_build_micros_counter(),
            first_batch_profile: None,
            reader: Box::new(TestRecordBatchReader {
                schema,
                batches: std::collections::VecDeque::from([batch]),
            }),
        };

        let mut source = with_capillary_prefetch_columnar_stream_source(source, 2).unwrap();

        #[cfg(feature = "vortex-write")]
        {
            assert_eq!(
                source.ingest_executor_status,
                "bounded_shared_runtime_source"
            );
            assert_eq!(
                source.ingest_executor_kind,
                "ordered_source_tasks_on_shared_native_ingest_runtime"
            );
        }
        #[cfg(not(feature = "vortex-write"))]
        {
            assert_eq!(
                source.ingest_executor_status,
                "bounded_capillary_prefetch_active"
            );
            assert_eq!(
                source.ingest_executor_kind,
                "source_reader_to_vortex_writer_prefetch_pipeline"
            );
        }
        assert_eq!(source.ingest_executor_requested_parallelism, 2);
        assert_eq!(source.ingest_executor_applied_parallelism, 1);
        assert_eq!(
            source.source_stream_unit_row_ranges.as_deref(),
            Some(&[(0, 3)][..])
        );
        let batch = source.reader.next().expect("batch").expect("batch ok");
        assert_eq!(batch.num_rows(), 3);
        assert!(source.reader.next().is_none());
    }

    #[test]
    fn capillary_prefetch_does_not_double_wrap_existing_capillary_source() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .expect("batch");
        let source = FlatLocalColumnarStreamSource {
            header: vec!["id".to_string()],
            column_dtypes: vec![Some(LogicalDType::Int64)],
            column_arrow_dtypes: vec![Some(DataType::Int64)],
            materialized_columns: vec!["id".to_string()],
            reader_projection_columns: vec!["id".to_string()],
            row_count_hint: Some(3),
            record_batch_count_hint: Some(1),
            source_stream_batch_size: 0,
            source_stream_unit_count_hint: Some(1),
            source_stream_unit_row_ranges: Some(vec![(0, 3)]),
            source_stream_unit_hint_kind: "test_record_batch_count".to_string(),
            source_stream_policy: "test_source_defined_record_batches".to_string(),
            source_dictionary_preservation_status: "test_not_applicable".to_string(),
            ingest_executor_status: "bounded_capillary_prefetch_active".to_string(),
            ingest_executor_kind: "source_reader_to_vortex_writer_prefetch_pipeline".to_string(),
            ingest_executor_requested_parallelism: 2,
            ingest_executor_applied_parallelism: 1,
            ingest_executor_unit_count_hint: Some(1),
            source_identities: Vec::new(),
            #[cfg(feature = "vortex-write")]
            ingest_runtime: None,
            embedded_derived_build_micros: new_embedded_derived_build_micros_counter(),
            first_batch_profile: None,
            reader: Box::new(TestRecordBatchReader {
                schema,
                batches: std::collections::VecDeque::from([batch]),
            }),
        };

        let mut source = with_capillary_prefetch_columnar_stream_source(source, 8).unwrap();

        assert_eq!(
            source.ingest_executor_status,
            "bounded_capillary_prefetch_active"
        );
        assert_eq!(
            source.ingest_executor_kind,
            "source_reader_to_vortex_writer_prefetch_pipeline"
        );
        assert_eq!(source.ingest_executor_requested_parallelism, 2);
        assert_eq!(source.ingest_executor_applied_parallelism, 1);
        assert_eq!(source.ingest_executor_unit_count_hint, Some(1));
        let batch = source.reader.next().expect("batch").expect("batch ok");
        assert_eq!(batch.num_rows(), 3);
        assert!(source.reader.next().is_none());
    }

    #[test]
    fn parquet_memory_budget_sizes_batches_without_truncating_or_reordering_source() {
        let path = std::env::temp_dir().join(format!(
            "shardloom-parquet-budget-{}-{}.parquet",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("renamed_id", DataType::Int64, true),
            Field::new("renamed_text", DataType::Utf8, true),
        ]));
        let labels = (0..257)
            .map(|row| (row % 5 != 0).then(|| format!("value_{row}_{}", "x".repeat(row % 17))))
            .collect::<Vec<_>>();
        let expected = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(
                    (0..257)
                        .map(|row| Some(i64::from(row) - 128))
                        .collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(labels)),
            ],
        )
        .unwrap();
        let properties = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(64))
            .build();
        let mut writer = parquet::arrow::ArrowWriter::try_new(
            File::create(&path).unwrap(),
            schema,
            Some(properties),
        )
        .unwrap();
        writer.write(&expected).unwrap();
        writer.close().unwrap();
        for workers in [1, 2, 4] {
            let mut source = stream_flat_parquet_columnar_source_with_batch_budget(
                &path,
                usize::MAX,
                workers,
                Some(128),
            )
            .unwrap();
            let batch_rows = source.source_stream_batch_size;
            assert!((1..=2).contains(&batch_rows));
            assert_eq!(source.row_count_hint, Some(257));
            assert!(
                source
                    .source_stream_policy
                    .contains("metadata_budgeted_batches")
            );
            let mut offset = 0;
            for batch in &mut source.reader {
                let batch = batch.unwrap();
                assert!(batch.num_rows() <= batch_rows);
                for row in 0..batch.num_rows() {
                    for column in 0..2 {
                        assert_eq!(
                            arrow_scalar_to_shardloom(
                                batch.column(column).as_ref(),
                                row,
                                "renamed",
                                &path,
                                "Parquet"
                            )
                            .unwrap(),
                            arrow_scalar_to_shardloom(
                                expected.column(column).as_ref(),
                                offset + row,
                                "renamed",
                                &path,
                                "Parquet"
                            )
                            .unwrap(),
                        );
                    }
                }
                offset += batch.num_rows();
            }
            assert_eq!(offset, 257);
        }
        assert!(
            stream_flat_parquet_columnar_source_with_batch_budget(&path, 256, 1, Some(128))
                .is_err()
        );
        let source = stream_flat_parquet_columnar_source_with_batch_budget(
            &path,
            usize::MAX,
            1,
            Some(u64::MAX),
        )
        .unwrap();
        assert_eq!(
            source.source_stream_batch_size,
            PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS
        );
        drop(source);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn parquet_memory_budget_rejects_zero_before_opening_a_source() {
        let error = stream_flat_parquet_columnar_source_with_batch_budget(
            Path::new("missing-budgeted-source.parquet"),
            usize::MAX,
            1,
            Some(0),
        )
        .err()
        .expect("zero budget rejected");
        assert!(
            error
                .to_string()
                .contains("batch byte budget must be positive")
        );
    }

    #[test]
    fn parquet_row_group_task_builder_coalesces_tiny_groups_by_row_budget() {
        let rows = vec![1_024; 128];
        let tasks = parquet_row_group_read_tasks(
            rows.len(),
            Some(&rows),
            PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS,
        );

        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[0].task_index, 0);
        assert_eq!(tasks[0].row_groups, (0..64).collect::<Vec<_>>());
        assert_eq!(tasks[1].task_index, 1);
        assert_eq!(tasks[1].row_groups, (64..128).collect::<Vec<_>>());
    }

    #[test]
    fn parquet_row_group_task_builder_splits_large_groups_by_row_budget() {
        let rows = vec![PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS; 12];
        let tasks = parquet_row_group_read_tasks(
            rows.len(),
            Some(&rows),
            PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS,
        );

        assert_eq!(tasks.len(), 3);
        assert_eq!(tasks[0].row_groups, vec![0, 1, 2, 3]);
        assert_eq!(tasks[1].row_groups, vec![4, 5, 6, 7]);
        assert_eq!(tasks[2].row_groups, vec![8, 9, 10, 11]);
    }

    #[test]
    fn parquet_row_group_task_builder_falls_back_to_fixed_groups_without_metadata() {
        let tasks = parquet_row_group_read_tasks(
            PARQUET_PARALLEL_ROW_GROUPS_PER_TASK + 1,
            None,
            PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS,
        );

        assert_eq!(tasks.len(), 2);
        assert_eq!(
            tasks[0].row_groups,
            (0..PARQUET_PARALLEL_ROW_GROUPS_PER_TASK).collect::<Vec<_>>()
        );
        assert_eq!(
            tasks[1].row_groups,
            vec![PARQUET_PARALLEL_ROW_GROUPS_PER_TASK]
        );
    }

    #[test]
    fn parquet_row_group_task_row_ranges_report_adaptive_source_units() {
        let tasks = vec![
            ParquetRowGroupReadTask {
                task_index: 0,
                row_groups: vec![0, 1, 2],
            },
            ParquetRowGroupReadTask {
                task_index: 1,
                row_groups: vec![3, 4],
            },
        ];
        let row_group_ranges = vec![(0, 2), (2, 5), (5, 8), (8, 11), (11, 12)];

        let task_ranges = parquet_row_group_task_row_ranges(&tasks, Some(&row_group_ranges))
            .expect("task ranges");

        assert_eq!(task_ranges, vec![(0, 8), (8, 12)]);
    }

    #[test]
    fn parquet_row_group_parallel_stream_preserves_order_and_records_executor() {
        let path = std::env::temp_dir().join(format!(
            "shardloom-parquet-row-group-parallel-{}-{}.parquet",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let expected_ids: Vec<i64> = (0..40).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(expected_ids.clone()))],
        )
        .expect("test batch");
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let file = File::create(&path).expect("create parquet");
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))
                .expect("parquet writer");
        writer.write(&batch).expect("write parquet batch");
        writer.close().expect("close parquet writer");

        let mut source = stream_flat_parquet_columnar_source_with_parallelism(&path, usize::MAX, 3)
            .expect("stream parquet");

        #[cfg(feature = "vortex-write")]
        {
            assert_eq!(
                source.ingest_executor_status,
                "bounded_shared_runtime_source"
            );
            assert_eq!(
                source.ingest_executor_kind,
                "parquet_ordered_source_tasks_on_shared_native_ingest_runtime"
            );
        }
        #[cfg(not(feature = "vortex-write"))]
        {
            assert_eq!(
                source.ingest_executor_status,
                "bounded_capillary_row_group_parallel_writer_budgeted"
            );
            assert_eq!(
                source.ingest_executor_kind,
                "parquet_row_group_adaptive_coalesced_metadata_reused_reader_to_vortex_writer_with_writer_slot_reserved"
            );
        }
        assert_eq!(source.ingest_executor_requested_parallelism, 3);
        assert_eq!(source.ingest_executor_applied_parallelism, 1);
        assert_eq!(source.ingest_executor_unit_count_hint, Some(1));
        assert_eq!(source.source_stream_unit_count_hint, Some(1));
        assert_eq!(
            source.source_stream_unit_row_ranges.as_ref().map(Vec::len),
            Some(1)
        );
        assert_eq!(
            source
                .source_stream_unit_row_ranges
                .as_ref()
                .and_then(|ranges| ranges.first().copied()),
            Some((0, 40))
        );
        assert_eq!(
            source.source_stream_unit_hint_kind,
            "parquet_adaptive_row_group_task_count"
        );
        assert!(
            source
                .source_stream_policy
                .contains("product_columnar_stream_batch_size_262144_rows"),
            "{}",
            source.source_stream_policy
        );
        assert!(
            source
                .source_stream_policy
                .contains("parquet_extent_plan=footer_column_chunk_extents"),
            "{}",
            source.source_stream_policy
        );
        assert!(
            source
                .source_stream_policy
                .contains("parquet_extent_column_chunks_with_byte_ranges="),
            "{}",
            source.source_stream_policy
        );
        assert!(
            source
                .source_stream_policy
                .contains("source_unit_interface=capillary_source_extents"),
            "{}",
            source.source_stream_policy
        );
        assert!(
            source
                .source_stream_policy
                .contains("source_unit_byte_range_count=1"),
            "{}",
            source.source_stream_policy
        );
        assert!(
            source
                .source_stream_policy
                .contains("source_unit_physical_bytes="),
            "{}",
            source.source_stream_policy
        );
        assert!(
            source
                .source_stream_policy
                .contains("source_unit_physical_source=file_local_range_read_eligible"),
            "{}",
            source.source_stream_policy
        );
        assert!(
            source
                .source_dictionary_preservation_status
                .contains("parquet_extent_dictionary_pages="),
            "{}",
            source.source_dictionary_preservation_status
        );
        assert!(
            source
                .source_dictionary_preservation_status
                .contains("parquet_extent_statistics="),
            "{}",
            source.source_dictionary_preservation_status
        );

        let mut ids = Vec::new();
        for batch in source.reader.by_ref() {
            let batch = batch.expect("row group batch");
            let id_array = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id array");
            for index in 0..id_array.len() {
                ids.push(id_array.value(index));
            }
        }
        assert_eq!(ids, expected_ids);

        std::fs::remove_file(path).expect("remove parquet test file");
    }

    #[test]
    fn parquet_row_group_stream_uses_default_second_lane_for_bounded_source_overlap() {
        let path = std::env::temp_dir().join(format!(
            "shardloom-parquet-row-group-writer-budget-{}-{}.parquet",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![0_i64, 1, 2, 3]))],
        )
        .expect("test batch");
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(1))
            .build();
        let file = File::create(&path).expect("create parquet");
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))
                .expect("parquet writer");
        writer.write(&batch).expect("write parquet batch");
        writer.close().expect("close parquet writer");

        let mut source = stream_flat_parquet_columnar_source_with_parallelism(&path, usize::MAX, 2)
            .expect("stream parquet");

        #[cfg(feature = "vortex-write")]
        {
            assert_eq!(
                source.ingest_executor_status,
                "bounded_shared_runtime_source"
            );
            assert_eq!(
                source.ingest_executor_kind,
                "parquet_ordered_source_tasks_on_shared_native_ingest_runtime"
            );
        }
        #[cfg(not(feature = "vortex-write"))]
        {
            assert_eq!(
                source.ingest_executor_status,
                "bounded_capillary_row_group_parallel_writer_budgeted"
            );
            assert_eq!(
                source.ingest_executor_kind,
                "parquet_row_group_adaptive_coalesced_metadata_reused_reader_to_vortex_writer_with_writer_slot_reserved"
            );
        }
        assert_eq!(source.ingest_executor_requested_parallelism, 2);
        assert_eq!(source.ingest_executor_applied_parallelism, 1);
        assert_eq!(source.ingest_executor_unit_count_hint, Some(1));
        assert_eq!(source.source_stream_unit_count_hint, Some(1));
        assert_eq!(
            source.source_stream_unit_row_ranges.as_ref().map(Vec::len),
            Some(1)
        );
        assert_eq!(
            source
                .source_stream_unit_row_ranges
                .as_ref()
                .and_then(|ranges| ranges.first().copied()),
            Some((0, 4))
        );
        assert_eq!(
            source.source_stream_unit_hint_kind,
            "parquet_adaptive_row_group_task_count"
        );
        let first = source
            .reader
            .next()
            .expect("first batch")
            .expect("first batch ok");
        assert_eq!(first.num_rows(), 4);
        assert!(source.reader.next().is_none());

        std::fs::remove_file(path).expect("remove parquet test file");
    }

    #[test]
    fn parquet_product_stream_reports_no_physical_derived_column_synthesis() {
        let path = std::env::temp_dir().join(format!(
            "shardloom-parquet-derived-posture-{}-{}.parquet",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        let schema = Arc::new(Schema::new(vec![Field::new("URL", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec![
                Some("https://www.example.com/a"),
                Some("https://docs.rs/crate"),
            ]))],
        )
        .expect("test batch");
        let file = File::create(&path).expect("create parquet");
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, Arc::clone(&schema), None)
            .expect("parquet writer");
        writer.write(&batch).expect("write parquet batch");
        writer.close().expect("close parquet writer");

        let mut source = stream_flat_parquet_columnar_source_with_parallelism(&path, usize::MAX, 2)
            .expect("stream parquet");

        assert!(
            source.source_dictionary_preservation_status.contains(
                "embedded_derived_columns=not_synthesized_source_native_columnar_adapter"
            ),
            "{}",
            source.source_dictionary_preservation_status
        );
        let names = source
            .reader
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["URL".to_string()]);
        let batch = source
            .reader
            .next()
            .expect("first parquet batch")
            .expect("first parquet batch ok");
        assert_eq!(batch.num_columns(), 1);

        std::fs::remove_file(path).expect("remove parquet test file");
    }

    #[test]
    fn parquet_product_stream_requests_dictionary_for_string_derived_columns() {
        let path = std::env::temp_dir().join(format!(
            "shardloom-parquet-dictionary-derived-{}-{}.parquet",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("URL", DataType::Utf8, true),
            Field::new("PlainNote", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("https://www.google.com/search"),
                    Some("https://docs.rs/crate"),
                    Some("https://www.google.com/search"),
                    None,
                ])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("ordinary row text"),
                    Some("ordinary row text"),
                    Some("different row text"),
                    None,
                ])) as ArrayRef,
            ],
        )
        .expect("test batch");
        let file = File::create(&path).expect("create parquet");
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, Arc::clone(&schema), None)
            .expect("parquet writer");
        writer.write(&batch).expect("write parquet batch");
        writer.close().expect("close parquet writer");

        let source = stream_flat_parquet_columnar_source_with_parallelism(&path, usize::MAX, 2)
            .expect("stream parquet");

        assert!(
            source.source_dictionary_preservation_status.contains(
                "parquet_arrow_reader_requested_dictionary_preservation_for_string_derived_columns"
            ),
            "{}",
            source.source_dictionary_preservation_status
        );
        assert_eq!(
            source
                .reader
                .schema()
                .field_with_name("URL")
                .expect("URL field")
                .data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        assert_eq!(
            source
                .reader
                .schema()
                .field_with_name("PlainNote")
                .expect("plain field")
                .data_type(),
            &DataType::Utf8,
            "non-derived text columns should not request dictionary preservation"
        );

        let mut source = with_source_native_embedded_derived_columns_columnar_stream_source(source);
        assert!(
            source.source_dictionary_preservation_status.contains(
                "embedded_derived_column_mode=source_native_dictionary_or_typed_time_only"
            ),
            "{}",
            source.source_dictionary_preservation_status
        );
        let names = source
            .reader
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            vec![
                "URL".to_string(),
                "PlainNote".to_string(),
                "__shardloom_derived_utf8_len_URL".to_string(),
                "__shardloom_derived_url_domain_URL".to_string(),
            ]
        );

        let batch = source.reader.next().expect("batch").expect("batch ok");
        let url = batch
            .column(0)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .expect("URL dictionary from Parquet reader");
        let url_values = url
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("URL dictionary values");
        assert_eq!(
            url_values.len(),
            2,
            "Parquet string dictionary should be preserved before derived metadata is built"
        );
        let lengths = batch
            .column(2)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .expect("dictionary-backed URL lengths");
        let length_values = lengths
            .values()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .expect("URL length dictionary values");
        assert_eq!(
            length_values.value(dictionary_code_index(lengths, 0).expect("row 0 length code")),
            u32::try_from("https://www.google.com/search".len()).expect("len")
        );
        assert_eq!(
            length_values.value(dictionary_code_index(lengths, 1).expect("row 1 length code")),
            u32::try_from("https://docs.rs/crate".len()).expect("len")
        );
        assert_eq!(
            dictionary_code_index(lengths, 2).expect("row 2 length code"),
            dictionary_code_index(lengths, 0).expect("row 0 length code")
        );
        assert!(lengths.is_null(3));
        let domains = batch
            .column(3)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .expect("dictionary-backed URL domains");
        let domain_values = domains
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("URL domain dictionary values");
        assert_eq!(
            domain_values.value(dictionary_code_index(domains, 0).expect("row 0 domain code")),
            "google.com"
        );
        assert_eq!(
            domain_values.value(dictionary_code_index(domains, 1).expect("row 1 domain code")),
            "docs.rs"
        );
        assert_eq!(
            dictionary_code_index(domains, 2).expect("row 2 domain code"),
            dictionary_code_index(domains, 0).expect("row 0 domain code")
        );
        assert!(domains.is_null(3));
        assert!(source.reader.next().is_none());

        std::fs::remove_file(path).expect("remove parquet test file");
    }

    #[test]
    fn parquet_large_olap_stream_uses_string_views_for_writer_text_compression() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("URL", DataType::Utf8, true),
            Field::new("PlainNote", DataType::Utf8, true),
        ]));

        let plan = parquet_dictionary_schema_plan(
            &schema,
            Some(PRODUCT_COLUMNAR_LARGE_STREAM_ROW_THRESHOLD),
        );

        assert!(plan.schema_hint.is_some());
        assert!(
            plan.stream_schema
                .fields()
                .iter()
                .all(|field| { field.data_type() == &DataType::Utf8View && field.is_nullable() })
        );
        assert_eq!(
            plan.dictionary_preservation_status,
            "parquet_arrow_reader_uses_utf8_view_for_large_olap_text_zstd_artifact_size_guard"
        );
    }

    #[test]
    fn source_native_lean_runtime_embeds_only_runtime_critical_metadata() {
        let dictionary_array = |values: &[Option<&str>]| -> ArrayRef {
            let mut builder = StringDictionaryBuilder::<Int32Type>::new();
            for value in values {
                if let Some(value) = value {
                    builder.append(value).expect("append dictionary value");
                } else {
                    builder.append_null();
                }
            }
            Arc::new(builder.finish()) as ArrayRef
        };
        let dictionary_type =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let schema = Arc::new(Schema::new(vec![
            Field::new("URL", dictionary_type.clone(), true),
            Field::new("Referer", dictionary_type.clone(), true),
            Field::new("SearchPhrase", dictionary_type.clone(), true),
            Field::new("Title", dictionary_type.clone(), true),
            Field::new("OriginalURL", dictionary_type, true),
            Field::new("EventTime", DataType::Int64, false),
            Field::new("ClientEventTime", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                dictionary_array(&[
                    Some("https://www.google.com/search"),
                    Some("https://docs.rs/crate"),
                ]),
                dictionary_array(&[
                    Some("https://ref.example.com/a"),
                    Some("https://www.google.com/ref"),
                ]),
                dictionary_array(&[Some("rust"), Some("shardloom")]),
                dictionary_array(&[Some("Tag01"), Some("Tag02")]),
                dictionary_array(&[Some("home"), Some("page")]),
                Arc::new(Int64Array::from(vec![1_700_002_860_i64, 1_700_002_921])) as ArrayRef,
                Arc::new(Int64Array::from(vec![300_i64, 360])) as ArrayRef,
            ],
        )
        .expect("record batch");
        let first_batch_profile = Some(first_batch_profile::FirstBatchProfile::from_record_batch(
            &batch,
        ));
        let source = FlatLocalColumnarStreamSource {
            header: vec![
                "URL".to_string(),
                "Referer".to_string(),
                "SearchPhrase".to_string(),
                "Title".to_string(),
                "OriginalURL".to_string(),
                "EventTime".to_string(),
                "ClientEventTime".to_string(),
            ],
            column_dtypes: source_schema_column_dtypes(schema.as_ref()),
            column_arrow_dtypes: source_schema_column_arrow_dtypes(schema.as_ref()),
            materialized_columns: schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect(),
            reader_projection_columns: schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect(),
            row_count_hint: Some(100_000_000),
            record_batch_count_hint: Some(1),
            source_stream_batch_size: PRODUCT_COLUMNAR_LARGE_STREAM_RECORD_BATCH_ROWS,
            source_stream_unit_count_hint: Some(1),
            source_stream_unit_row_ranges: Some(vec![(0, 2)]),
            source_stream_unit_hint_kind: "test_lean_runtime_dictionary_record_batch".to_string(),
            source_stream_policy: "product_columnar_stream_batch_size_262144_rows".to_string(),
            source_dictionary_preservation_status: "test_dictionary_preservation_available"
                .to_string(),
            ingest_executor_status: "serial_pull_reader".to_string(),
            ingest_executor_kind: "test_dictionary_record_batch_reader".to_string(),
            ingest_executor_requested_parallelism: 1,
            ingest_executor_applied_parallelism: 1,
            ingest_executor_unit_count_hint: Some(1),
            source_identities: Vec::new(),
            #[cfg(feature = "vortex-write")]
            ingest_runtime: None,
            embedded_derived_build_micros: new_embedded_derived_build_micros_counter(),
            first_batch_profile,
            reader: Box::new(VecRecordBatchReader::new(schema, VecDeque::from([batch]))),
        };

        let mut source =
            with_source_native_lean_runtime_embedded_derived_columns_columnar_stream_source(source);

        assert!(
            source.source_dictionary_preservation_status.contains(
                "embedded_derived_column_mode=source_native_lean_runtime_dictionary_or_typed_time_only"
            ),
            "{}",
            source.source_dictionary_preservation_status
        );
        let names = source
            .reader
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        for expected in [
            "__shardloom_derived_utf8_len_URL",
            "__shardloom_derived_url_domain_URL",
            "__shardloom_derived_utf8_len_Referer",
            "__shardloom_derived_url_domain_Referer",
            "__shardloom_derived_utf8_len_SearchPhrase",
            "__shardloom_derived_extract_minute_EventTime",
            "__shardloom_derived_date_trunc_minute_EventTime",
        ] {
            assert!(names.contains(&expected.to_string()), "{names:?}");
        }
        for omitted in [
            "__shardloom_derived_utf8_len_Title",
            "__shardloom_derived_utf8_len_OriginalURL",
            "__shardloom_derived_url_domain_OriginalURL",
            "__shardloom_derived_extract_minute_ClientEventTime",
            "__shardloom_derived_date_trunc_minute_ClientEventTime",
        ] {
            assert!(!names.contains(&omitted.to_string()), "{names:?}");
        }
        let batch = source.reader.next().expect("batch").expect("batch ok");
        assert_eq!(batch.num_columns(), 14);
        assert!(source.reader.next().is_none());
    }

    #[test]
    fn parquet_stream_rejects_reserved_hidden_derived_columns() {
        let path = std::env::temp_dir().join(format!(
            "shardloom-parquet-hidden-derived-collision-{}-{}.parquet",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("URL", DataType::Utf8, true),
            Field::new("__shardloom_derived_url_domain_URL", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("https://example.com/path")])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("attacker-controlled.example")])) as ArrayRef,
            ],
        )
        .expect("test batch");
        let file = File::create(&path).expect("create parquet");
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, Arc::clone(&schema), None)
            .expect("parquet writer");
        writer.write(&batch).expect("write parquet batch");
        writer.close().expect("close parquet writer");

        let Err(error) = stream_flat_parquet_columnar_source_with_parallelism(&path, usize::MAX, 2)
        else {
            panic!("reserved hidden derived columns must be rejected");
        };

        let message = error.to_string();
        assert!(
            message.contains("reserved ShardLoom hidden derived column"),
            "{message}"
        );
        assert!(message.contains("no fallback execution was attempted"));

        std::fs::remove_file(path).expect("remove parquet test file");
    }

    #[test]
    fn materializes_columnar_binary_source_dtypes_as_scalar_binary() {
        assert_binary_materialization(
            "payload",
            Arc::new(BinaryArray::from(vec![
                Some(&[0x00, 0xff, 0x10][..]),
                None,
                Some(&b"raw"[..]),
            ])),
        );
        assert_binary_materialization(
            "large_payload",
            Arc::new(LargeBinaryArray::from(vec![
                Some(&[0x00, 0xff, 0x10][..]),
                None,
                Some(&b"raw"[..]),
            ])),
        );
        assert_binary_materialization(
            "fixed_payload",
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    [Some(&[0x00, 0xff, 0x10][..]), None, Some(&b"raw"[..])].into_iter(),
                    3,
                )
                .unwrap(),
            ),
        );
        assert_binary_materialization(
            "view_payload",
            Arc::new(BinaryViewArray::from(vec![
                Some(&[0x00, 0xff, 0x10][..]),
                None,
                Some(&b"raw"[..]),
            ])),
        );
    }

    #[test]
    fn materializes_columnar_decimal_source_dtypes_as_scalar_decimal() {
        let mut builder = Decimal128Builder::with_capacity(3)
            .with_precision_and_scale(10, 2)
            .expect("decimal precision and scale");
        builder.append_value(1234);
        builder.append_null();
        builder.append_value(-500);
        let array = Arc::new(builder.finish());
        let schema = Arc::new(Schema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(10, 2),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![array]).expect("record batch");
        let source = FlatLocalColumnarSource {
            header: vec!["amount".to_string()],
            column_dtypes: vec![Some(LogicalDType::Extension(
                "decimal128(10,2)".to_string(),
            ))],
            column_arrow_dtypes: vec![Some(DataType::Decimal128(10, 2))],
            materialized_columns: vec!["amount".to_string()],
            reader_projection_columns: vec!["amount".to_string()],
            row_count: batch.num_rows(),
            batches: vec![batch],
        };

        let table = materialize_flat_columnar_source_to_scalar_table(
            &source,
            Path::new("target/decimal.arrow"),
            "Arrow IPC",
        )
        .expect("materialize decimal column");

        assert_eq!(table.header, vec!["amount".to_string()]);
        assert_eq!(table.rows.len(), 3);
        assert_eq!(
            table.rows[0].get("amount"),
            Some(&ScalarValue::Decimal128 {
                value: 1234,
                precision: 10,
                scale: 2,
            })
        );
        assert_eq!(table.rows[1].get("amount"), Some(&ScalarValue::Null));
        assert_eq!(
            table.rows[2].get("amount"),
            Some(&ScalarValue::Decimal128 {
                value: -500,
                precision: 10,
                scale: 2,
            })
        );
    }

    #[test]
    fn materializes_columnar_nested_source_dtypes_as_scalar_complex_values() {
        use arrow_array::types::Int64Type;

        let values = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1), Some(2), None]),
            None,
            Some(vec![]),
        ]));
        let payload = Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("label", DataType::Utf8, true)),
                Arc::new(StringArray::from(vec![Some("alpha"), None, Some("empty")])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("amount", DataType::Int64, true)),
                Arc::new(Int64Array::from(vec![Some(8), Some(15), None])) as ArrayRef,
            ),
        ]));
        let schema = Arc::new(Schema::new(vec![
            Field::new("values", values.data_type().clone(), true),
            Field::new("payload", payload.data_type().clone(), true),
        ]));
        let column_arrow_dtypes = source_schema_column_arrow_dtypes(schema.as_ref());
        let batch = RecordBatch::try_new(schema, vec![values, payload]).expect("record batch");
        let source = FlatLocalColumnarSource {
            header: vec!["values".to_string(), "payload".to_string()],
            column_dtypes: vec![Some(LogicalDType::List), Some(LogicalDType::Struct)],
            column_arrow_dtypes,
            materialized_columns: vec!["values".to_string(), "payload".to_string()],
            reader_projection_columns: vec!["values".to_string(), "payload".to_string()],
            row_count: batch.num_rows(),
            batches: vec![batch],
        };

        let table = materialize_flat_columnar_source_to_scalar_table(
            &source,
            Path::new("target/nested.arrow"),
            "Arrow IPC",
        )
        .expect("materialize nested columns");

        assert_eq!(table.column_dtypes, source.column_dtypes);
        assert_eq!(
            table.rows[0].get("values"),
            Some(&ScalarValue::List(vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
                ScalarValue::Null,
            ]))
        );
        assert_eq!(table.rows[1].get("values"), Some(&ScalarValue::Null));
        assert_eq!(
            table.rows[2].get("values"),
            Some(&ScalarValue::List(Vec::new()))
        );
        assert_eq!(
            table.rows[0].get("payload"),
            Some(&ScalarValue::Struct(vec![
                ("label".to_string(), ScalarValue::Utf8("alpha".to_string())),
                ("amount".to_string(), ScalarValue::Int64(8)),
            ]))
        );
        assert_eq!(
            table.rows[1].get("payload"),
            Some(&ScalarValue::Struct(vec![
                ("label".to_string(), ScalarValue::Null),
                ("amount".to_string(), ScalarValue::Int64(15)),
            ]))
        );
    }

    fn binary_sink_rows() -> (Vec<String>, FlatSinkRows) {
        (
            vec!["id".to_string(), "payload".to_string()],
            vec![
                vec![
                    ("id".to_string(), ScalarValue::Int64(1)),
                    (
                        "payload".to_string(),
                        ScalarValue::Binary(vec![0x00, 0xff, 0x10]),
                    ),
                ],
                vec![
                    ("id".to_string(), ScalarValue::Int64(2)),
                    ("payload".to_string(), ScalarValue::Null),
                ],
                vec![
                    ("id".to_string(), ScalarValue::Int64(3)),
                    ("payload".to_string(), ScalarValue::Binary(Vec::new())),
                ],
                vec![
                    ("id".to_string(), ScalarValue::Int64(4)),
                    ("payload".to_string(), ScalarValue::Binary(b"raw".to_vec())),
                ],
            ],
        )
    }

    fn unique_binary_sink_path(extension: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after unix epoch")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "shardloom-vortex-binary-sink-{}-{nanos}.{extension}",
            std::process::id()
        ))
    }

    fn unique_nested_sink_path(extension: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after unix epoch")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "shardloom-vortex-nested-sink-{}-{nanos}.{extension}",
            std::process::id()
        ))
    }

    fn assert_binary_sink_round_trip(
        extension: &str,
        encode: BinarySinkEncoder,
        read: fn(&std::path::Path, usize) -> Result<FlatLocalSourceTable>,
    ) {
        let (columns, rows) = binary_sink_rows();
        let path = unique_binary_sink_path(extension);
        let bytes = encode(&columns, &rows).expect("encode binary sink rows");
        std::fs::write(&path, bytes).expect("write binary sink artifact");

        let table = read(&path, 10).expect("read binary sink artifact");
        assert_eq!(table.header, columns);
        assert_eq!(table.rows.len(), 4);
        assert_eq!(
            table.rows[0].get("payload"),
            Some(&ScalarValue::Binary(vec![0x00, 0xff, 0x10]))
        );
        assert_eq!(table.rows[1].get("payload"), Some(&ScalarValue::Null));
        assert_eq!(
            table.rows[2].get("payload"),
            Some(&ScalarValue::Binary(Vec::new()))
        );
        assert_eq!(
            table.rows[3].get("payload"),
            Some(&ScalarValue::Binary(b"raw".to_vec()))
        );

        std::fs::remove_file(path).expect("remove binary sink artifact");
    }

    #[test]
    fn preserves_binary_rows_in_feature_gated_structured_sinks() {
        assert_binary_sink_round_trip(
            "parquet",
            encode_flat_parquet_rows,
            read_flat_parquet_source,
        );
        assert_binary_sink_round_trip(
            "arrow",
            encode_flat_arrow_ipc_rows,
            read_flat_arrow_ipc_source,
        );
        assert_binary_sink_round_trip("avro", encode_flat_avro_rows, read_flat_avro_source);
        assert_binary_sink_round_trip("orc", encode_flat_orc_rows, read_flat_orc_source);
    }

    fn nested_sink_rows() -> (Vec<String>, Vec<Option<LogicalDType>>, FlatSinkRows) {
        (
            vec!["values".to_string(), "payload".to_string()],
            vec![Some(LogicalDType::List), Some(LogicalDType::Struct)],
            vec![
                vec![
                    (
                        "values".to_string(),
                        ScalarValue::List(vec![
                            ScalarValue::Int64(1),
                            ScalarValue::Int64(2),
                            ScalarValue::Null,
                        ]),
                    ),
                    (
                        "payload".to_string(),
                        ScalarValue::Struct(vec![
                            ("label".to_string(), ScalarValue::Utf8("alpha".to_string())),
                            ("amount".to_string(), ScalarValue::Int64(8)),
                        ]),
                    ),
                ],
                vec![
                    ("values".to_string(), ScalarValue::Null),
                    ("payload".to_string(), ScalarValue::Null),
                ],
                vec![
                    ("values".to_string(), ScalarValue::List(Vec::new())),
                    (
                        "payload".to_string(),
                        ScalarValue::Struct(vec![
                            ("label".to_string(), ScalarValue::Null),
                            ("amount".to_string(), ScalarValue::Int64(15)),
                        ]),
                    ),
                ],
            ],
        )
    }

    fn assert_nested_sink_round_trip(
        extension: &str,
        encode: TypedSinkEncoder,
        read: fn(&std::path::Path, usize) -> Result<FlatLocalSourceTable>,
    ) {
        let (columns, dtypes, rows) = nested_sink_rows();
        let path = unique_nested_sink_path(extension);
        let bytes = encode(&columns, &dtypes, &rows).expect("encode nested sink rows");
        std::fs::write(&path, bytes).expect("write nested sink artifact");

        let table = read(&path, 10).expect("read nested sink artifact");
        assert_eq!(table.header, columns);
        assert_eq!(table.column_dtypes, dtypes);
        assert_eq!(table.rows.len(), 3);
        assert_eq!(
            table.rows[0].get("values"),
            Some(&ScalarValue::List(vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
                ScalarValue::Null,
            ]))
        );
        assert_eq!(table.rows[1].get("values"), Some(&ScalarValue::Null));
        assert_eq!(
            table.rows[2].get("values"),
            Some(&ScalarValue::List(Vec::new()))
        );
        assert_eq!(
            table.rows[0].get("payload"),
            Some(&ScalarValue::Struct(vec![
                ("label".to_string(), ScalarValue::Utf8("alpha".to_string())),
                ("amount".to_string(), ScalarValue::Int64(8)),
            ]))
        );
        assert_eq!(table.rows[1].get("payload"), Some(&ScalarValue::Null));
        assert_eq!(
            table.rows[2].get("payload"),
            Some(&ScalarValue::Struct(vec![
                ("label".to_string(), ScalarValue::Null),
                ("amount".to_string(), ScalarValue::Int64(15)),
            ]))
        );

        std::fs::remove_file(path).expect("remove nested sink artifact");
    }

    #[test]
    fn preserves_nested_rows_in_feature_gated_typed_structured_sinks() {
        assert_nested_sink_round_trip(
            "parquet",
            encode_flat_parquet_rows_with_dtypes,
            read_flat_parquet_source,
        );
        assert_nested_sink_round_trip(
            "arrow",
            encode_flat_arrow_ipc_rows_with_dtypes,
            read_flat_arrow_ipc_source,
        );
        assert_nested_sink_round_trip(
            "avro",
            encode_flat_avro_rows_with_dtypes,
            read_flat_avro_source,
        );
    }

    #[test]
    fn all_null_complex_sink_without_child_schema_blocks_before_writer_conversion() {
        let columns = vec!["values".to_string()];
        let dtypes = vec![Some(LogicalDType::List)];
        let rows = vec![vec![("values".to_string(), ScalarValue::Null)]];

        let error = flat_rows_to_record_batch_with_dtypes(
            &columns,
            &dtypes,
            &[None],
            &rows,
            "nested dtype hint output",
        )
        .expect_err("all-null complex output should require child schema evidence");

        assert!(
            error
                .to_string()
                .contains("output_plan_conversion_blocker=nested_sink_schema_inference_required"),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains("no fallback execution was attempted")
        );
    }

    #[test]
    fn all_null_complex_sink_with_child_schema_builds_record_batch() {
        let columns = vec!["values".to_string(), "payload".to_string()];
        let dtypes = vec![Some(LogicalDType::List), Some(LogicalDType::Struct)];
        let arrow_dtypes = vec![
            Some(DataType::List(Arc::new(Field::new_list_field(
                DataType::Int64,
                true,
            )))),
            Some(DataType::Struct(Fields::from(vec![
                Field::new("label", DataType::Utf8, true),
                Field::new("amount", DataType::Int64, true),
            ]))),
        ];
        let rows = vec![vec![
            ("values".to_string(), ScalarValue::Null),
            ("payload".to_string(), ScalarValue::Null),
        ]];

        let batch = flat_rows_to_record_batch_with_dtypes(
            &columns,
            &dtypes,
            &arrow_dtypes,
            &rows,
            "nested source schema hint output",
        )
        .expect("source child schema evidence builds all-null typed nested batch");

        assert_eq!(
            batch.schema().field(0).data_type(),
            arrow_dtypes[0].as_ref().unwrap()
        );
        assert_eq!(
            batch.schema().field(1).data_type(),
            arrow_dtypes[1].as_ref().unwrap()
        );
        assert!(batch.column(0).is_null(0));
        assert!(batch.column(1).is_null(0));
    }

    #[test]
    fn declared_scalar_sink_types_survive_all_null_and_empty_selection() {
        for (dtype, arrow_dtype) in [
            (LogicalDType::Boolean, DataType::Boolean),
            (LogicalDType::Int64, DataType::Int64),
            (LogicalDType::UInt64, DataType::UInt64),
            (LogicalDType::Float64, DataType::Float64),
            (LogicalDType::Utf8, DataType::Utf8),
            (LogicalDType::Binary, DataType::Binary),
            (LogicalDType::Date32, DataType::Date32),
            (
                LogicalDType::TimestampMicros,
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
        ] {
            for rows in [
                Vec::new(),
                vec![vec![("value".to_owned(), ScalarValue::Null)]],
            ] {
                let batch = flat_rows_to_record_batch_with_dtypes(
                    &["value".to_owned()],
                    &[Some(dtype.clone())],
                    &[None],
                    &rows,
                    "typed null selection",
                )
                .expect("known scalar types do not require a non-null example");
                assert_eq!(batch.schema().field(0).data_type(), &arrow_dtype);
                assert_eq!(batch.column(0).data_type(), &arrow_dtype);
                assert_eq!(batch.num_rows(), rows.len());
                assert_eq!(batch.column(0).null_count(), rows.len());
            }
        }
    }

    #[test]
    fn binary_dtype_hint_builds_binary_array_for_all_null_sink_column() {
        let columns = vec!["payload".to_string()];
        let dtypes = vec![Some(LogicalDType::Binary)];
        let rows = vec![vec![("payload".to_string(), ScalarValue::Null)]];

        let batch = flat_rows_to_record_batch_with_dtypes(
            &columns,
            &dtypes,
            &[None],
            &rows,
            "binary dtype hint output",
        )
        .expect("binary dtype hint builds record batch");

        assert_eq!(batch.schema().field(0).data_type(), &DataType::Binary);
        assert!(batch.column(0).is_null(0));
    }

    #[test]
    fn invalid_decimal_dtype_hint_blocks_all_null_output() {
        let columns = vec!["amount".to_string()];
        let dtypes = vec![Some(LogicalDType::Extension(
            "decimal128(10,12)".to_string(),
        ))];
        let rows = vec![vec![("amount".to_string(), ScalarValue::Null)]];

        let error =
            flat_rows_to_record_batch_with_dtypes(&columns, &dtypes, &[None], &rows, "test output")
                .expect_err("invalid decimal hint should fail before Arrow output");

        assert!(
            error.to_string().contains(
                "test output column 'amount' has invalid decimal128 dtype hint \"decimal128(10,12)\""
            ),
            "{error}"
        );
    }

    #[test]
    fn orc_decimal_output_reopens_exact_values() {
        let columns = vec!["amount".to_owned()];
        let dtypes = vec![Some(LogicalDType::Extension("decimal128(38,2)".to_owned()))];
        let maximum = 10_i128.pow(38) - 1;
        let rows = [Some(maximum), None, Some(-maximum)].map(|value| {
            vec![(
                "amount".to_owned(),
                value.map_or(ScalarValue::Null, |value| ScalarValue::Decimal128 {
                    value,
                    precision: 38,
                    scale: 2,
                }),
            )]
        });
        let bytes = encode_flat_orc_rows_with_dtypes(&columns, &dtypes, &rows).unwrap();
        let batches = orc_rust::ArrowReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            batches[0].schema().field(0).data_type(),
            &DataType::Decimal128(38, 2)
        );
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            [Some(maximum), None, Some(-maximum)]
        );
    }

    #[test]
    fn orc_nested_output_reopens_null_and_empty_lists() {
        let columns = vec!["tags".to_owned()];
        let dtypes = vec![Some(LogicalDType::List)];
        let rows = [
            ScalarValue::List(vec![
                ScalarValue::Utf8("alpha".to_owned()),
                ScalarValue::Null,
            ]),
            ScalarValue::Null,
            ScalarValue::List(vec![]),
        ]
        .map(|value| vec![("tags".to_owned(), value)]);
        let bytes = encode_flat_orc_rows_with_dtypes(&columns, &dtypes, &rows).unwrap();
        let batches = orc_rust::ArrowReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        let lists = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(lists.len(), 3);
        assert!(lists.is_null(1));
        assert_eq!(lists.value_length(2), 0);
        let first = lists.value(0);
        assert_eq!(
            first
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            [Some("alpha"), None]
        );
    }

    #[test]
    fn arrow_ipc_and_parquet_content_driven_profiling_detects_arbitrary_names_and_rejects_misnamed_clickbench()
     {
        let schema = Arc::new(Schema::new(vec![
            Field::new("landing_link", DataType::Utf8, true),
            Field::new("observed_at", DataType::Int64, false),
            Field::new("raw_note", DataType::Utf8, true),
            Field::new("short_tag", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("https://shardloom.io/docs/vortex"),
                    Some("https://docs.rs/arrow"),
                    Some("https://shardloom.io/docs/vortex"),
                ])) as ArrayRef,
                Arc::new(Int64Array::from(vec![
                    1_700_002_861_i64,
                    1_700_002_920,
                    1_700_002_980,
                ])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("a long descriptive note crossing threshold"),
                    Some("short"),
                    Some("another descriptive note"),
                ])) as ArrayRef,
                Arc::new(StringArray::from(vec!["aa", "bb", "cc"])) as ArrayRef,
            ],
        )
        .expect("positive batch");

        let uniq = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time")
            .as_nanos();
        let ipc_path = std::env::temp_dir().join(format!(
            "shardloom-profile-pos-{}-{uniq}.arrow",
            std::process::id()
        ));
        let pq_path = std::env::temp_dir().join(format!(
            "shardloom-profile-pos-{}-{uniq}.parquet",
            std::process::id()
        ));

        {
            let mut writer = arrow_ipc::writer::FileWriter::try_new(
                File::create(&ipc_path).expect("ipc create"),
                schema.as_ref(),
            )
            .expect("ipc writer");
            writer.write(&batch).expect("ipc write");
            writer.finish().expect("ipc finish");
        }
        {
            let props = parquet::file::properties::WriterProperties::builder()
                .set_dictionary_enabled(true)
                .build();
            let mut writer = parquet::arrow::ArrowWriter::try_new(
                File::create(&pq_path).expect("pq create"),
                Arc::clone(&schema),
                Some(props),
            )
            .expect("pq writer");
            writer.write(&batch).expect("pq write");
            writer.close().expect("pq close");
        }

        let ipc_src =
            stream_flat_arrow_ipc_columnar_source(&ipc_path, usize::MAX).expect("ipc src");
        assert!(ipc_src.first_batch_profile.is_some());
        let mut ipc_derived = with_embedded_derived_columns_columnar_stream_source(ipc_src);
        let ipc_names: Vec<String> = ipc_derived
            .reader
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        for expected in [
            "__shardloom_derived_utf8_len_landing_link",
            "__shardloom_derived_url_domain_landing_link",
            "__shardloom_derived_extract_minute_observed_at",
            "__shardloom_derived_date_trunc_minute_observed_at",
            "__shardloom_derived_utf8_len_raw_note",
        ] {
            assert!(ipc_names.contains(&expected.to_string()), "{ipc_names:?}");
        }
        assert!(!ipc_names.contains(&"__shardloom_derived_url_domain_raw_note".to_string()));
        assert!(!ipc_names.contains(&"__shardloom_derived_utf8_len_short_tag".to_string()));
        let ipc_out = ipc_derived.reader.next().expect("ipc batch").expect("ok");
        assert_eq!(ipc_out.num_rows(), 3);
        assert!(ipc_derived.reader.next().is_none());

        let pq_src = stream_flat_parquet_columnar_source_with_parallelism(&pq_path, usize::MAX, 2)
            .expect("pq src");
        assert!(pq_src.first_batch_profile.is_some());
        assert_eq!(
            pq_src
                .reader
                .schema()
                .field_with_name("landing_link")
                .unwrap()
                .data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            "Parquet dictionary preservation should follow metadata + URL profile without name heuristics"
        );
        assert_eq!(
            pq_src
                .reader
                .schema()
                .field_with_name("short_tag")
                .unwrap()
                .data_type(),
            &DataType::Utf8,
        );
        let mut pq_derived = with_embedded_derived_columns_columnar_stream_source(pq_src);
        let pq_names: Vec<String> = pq_derived
            .reader
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        for expected in [
            "__shardloom_derived_utf8_len_landing_link",
            "__shardloom_derived_url_domain_landing_link",
            "__shardloom_derived_extract_minute_observed_at",
            "__shardloom_derived_date_trunc_minute_observed_at",
            "__shardloom_derived_utf8_len_raw_note",
        ] {
            assert!(pq_names.contains(&expected.to_string()), "{pq_names:?}");
        }
        let pq_out = pq_derived.reader.next().expect("pq batch").expect("ok");
        assert_eq!(pq_out.num_rows(), 3);
        assert!(pq_derived.reader.next().is_none());

        // Misnamed ClickBench columns with short labels and small counters must NOT produce URL or time derived columns.
        let mis_schema = Arc::new(Schema::new(vec![
            Field::new("URL", DataType::Utf8, false),
            Field::new("Referer", DataType::Utf8, false),
            Field::new("EventTime", DataType::Int64, false),
        ]));
        let mis_batch = RecordBatch::try_new(
            Arc::clone(&mis_schema),
            vec![
                Arc::new(StringArray::from(vec!["blue", "pink"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["cyan", "gold"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1_i64, 2])) as ArrayRef,
            ],
        )
        .expect("mis batch");
        let mis_ipc = std::env::temp_dir().join(format!(
            "shardloom-profile-mis-{}-{uniq}.arrow",
            std::process::id()
        ));
        let mis_pq = std::env::temp_dir().join(format!(
            "shardloom-profile-mis-{}-{uniq}.parquet",
            std::process::id()
        ));
        {
            let mut writer = arrow_ipc::writer::FileWriter::try_new(
                File::create(&mis_ipc).expect("mis ipc"),
                mis_schema.as_ref(),
            )
            .expect("mis ipc writer");
            writer.write(&mis_batch).expect("mis ipc write");
            writer.finish().expect("mis ipc finish");
        }
        {
            let mut writer = parquet::arrow::ArrowWriter::try_new(
                File::create(&mis_pq).expect("mis pq"),
                Arc::clone(&mis_schema),
                None,
            )
            .expect("mis pq writer");
            writer.write(&mis_batch).expect("mis pq write");
            writer.close().expect("mis pq close");
        }
        let mis_ipc_src = with_embedded_derived_columns_columnar_stream_source(
            stream_flat_arrow_ipc_columnar_source(&mis_ipc, usize::MAX).expect("mis ipc src"),
        );
        assert_eq!(mis_ipc_src.reader.schema().fields().len(), 3);
        let mis_pq_src = with_embedded_derived_columns_columnar_stream_source(
            stream_flat_parquet_columnar_source_with_parallelism(&mis_pq, usize::MAX, 2)
                .expect("mis pq src"),
        );
        assert_eq!(mis_pq_src.reader.schema().fields().len(), 3);
        assert_eq!(
            mis_pq_src
                .reader
                .schema()
                .field_with_name("URL")
                .unwrap()
                .data_type(),
            &DataType::Utf8
        );

        let _ = std::fs::remove_file(ipc_path);
        let _ = std::fs::remove_file(pq_path);
        let _ = std::fs::remove_file(mis_ipc);
        let _ = std::fs::remove_file(mis_pq);
    }
}

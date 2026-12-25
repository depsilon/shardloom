//! Stage admitted native results and publish only after generation validation.

use super::{Result, ShardLoomError, prepare_output_target, temporary_output_path, vortex_error};
#[cfg(all(test, feature = "vortex-write"))]
use super::{
    VortexExpressionProjectionRequest, VortexQueryPrimitiveKind, bind_vortex_scan_expr,
    predicate_field_expr, projected_column_names, row_export_scan_plan,
};
#[cfg(feature = "vortex-write")]
use super::{
    VortexLocalPrimitiveExecutionPolicy, VortexLocalPrimitiveExecutionStatus,
    VortexLocalPrimitivePhysicalPolicyReport, VortexLocalPrimitiveRowExportPushdownEvidence,
    VortexLocalPrimitiveRowExportReport, VortexLocalPrimitiveStateBudgetReport,
    VortexNativeArraySinkEvidence, VortexQueryPrimitiveRequest, disabled_row_export_evidence,
    native_flat_layout, usize_to_u64,
};
#[cfg(all(test, feature = "vortex-write"))]
use crate::VortexStructuredProjectionExpr;
use crate::resident_session::{
    NativeExecutionContext, PreparedVortexSource, ResidentVortexSession,
};
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use crate::universal_format_io::demanded::LocalColumnarSource;
use sha2::{Digest, Sha256};
use shardloom_exec::compute_pool::CancellationToken;
use std::{
    fmt::Write as _,
    fs,
    io::{Read as _, Seek as _, SeekFrom},
    path::{Path, PathBuf},
};
#[cfg(feature = "vortex-write")]
use vortex::{
    array::VortexSessionExecute as _,
    editions::{ComponentKind, EditionSessionExt as _},
    file::OpenOptionsSessionExt as _,
    io::runtime::BlockingRuntime as _,
};
use vortex::{array::dtype::DType, expr::BoundExpression};
#[cfg(all(test, feature = "vortex-write"))]
use vortex::{array::dtype::Nullability, expr::pack, layout::scan::split_by::SplitBy};

#[cfg(feature = "vortex-write")]
const SCAN_ROWS: usize = 8192;
#[cfg(feature = "vortex-write")]
const METADATA_BYTES_PER_CHUNK: u64 = 8192;
#[cfg(feature = "vortex-write")]
const NATIVE_SINK_ZONED_MAX_COLUMNS: usize = 1024;
#[cfg(feature = "vortex-write")]
const NATIVE_SINK_ZONED_MIN_MEMORY_BYTES: u64 = 32 * 1024 * 1024;

#[cfg(feature = "vortex-write")]
fn build_native_sink_strategy(
    dtype: &DType,
    input: &NativeSinkInput,
    max_chunks: usize,
    force_flat: bool,
    memory: &shardloom_exec::live_memory::LiveMemoryPool,
    metadata: &std::sync::Arc<std::sync::Mutex<shardloom_exec::live_memory::MemoryLease>>,
    session: &vortex::session::VortexSession,
) -> (std::sync::Arc<dyn vortex::layout::LayoutStrategy>, bool) {
    use std::sync::Arc;
    use vortex::compressor::BtrBlocksCompressorBuilder;
    use vortex::layout::layouts::{
        chunked::writer::ChunkedLayoutStrategy, compressed::CompressingStrategy,
        flat::writer::FlatLayoutStrategy, table::TableStrategy,
    };

    let flat_fallback = || {
        let strategy = if input.is_produced() {
            native_flat_layout::SequentialNativeFlatLayout::accounted_strategy(
                max_chunks,
                Arc::clone(metadata),
            )
        } else {
            native_flat_layout::SequentialNativeFlatLayout::strategy(max_chunks)
        };
        (strategy, false)
    };
    let Some(fields) = dtype.as_struct_fields_opt() else {
        return flat_fallback();
    };
    if matches!(
        input,
        NativeSinkInput::Produced {
            shape: ProducerShape::Fragments,
            ..
        }
    ) || force_flat
        || fields.nfields() == 0
        || fields.nfields() > NATIVE_SINK_ZONED_MAX_COLUMNS
        || memory.snapshot().limit_bytes < NATIVE_SINK_ZONED_MIN_MEMORY_BYTES
    {
        return flat_fallback();
    }

    let flat: Arc<dyn vortex::layout::LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
    let compressed_field = |compressor: BtrBlocksCompressorBuilder| {
        Arc::new(
            CompressingStrategy::new(Arc::clone(&flat), compressor.build())
                .with_concurrency(1)
                .with_stats(&[]),
        ) as Arc<dyn vortex::layout::LayoutStrategy>
    };
    let compressed = compressed_field(BtrBlocksCompressorBuilder::from_session(session));
    let chunked: Arc<dyn vortex::layout::LayoutStrategy> =
        Arc::new(ChunkedLayoutStrategy::new(Arc::clone(&compressed)));
    let repartition = zoned_field(Arc::clone(&chunked), Arc::clone(&compressed));
    let nested_fields =
        crate::vortex_ingest::nested_layout::field_writers(dtype, session, Some(memory));
    let table =
        TableStrategy::new(Arc::clone(&flat), repartition).with_field_writers(nested_fields);
    #[cfg(feature = "universal-format-io")]
    let table = if input.is_local_scan() && fields.fields().any(|d| matches!(d, DType::Utf8(_))) {
        use vortex::array::dtype::FieldPath;
        use vortex_compressor::{builtins::IntDictScheme, scheme::SchemeExt as _};

        // Follow Vortex's WriteStrategyBuilder for dictionary ordinals. A
        // second dictionary over these codes can defeat direct key reuse.
        let code_compressor =
            BtrBlocksCompressorBuilder::from_session(session).exclude_schemes([IntDictScheme.id()]);
        let codes: Arc<dyn vortex::layout::LayoutStrategy> = Arc::new(ChunkedLayoutStrategy::new(
            compressed_field(code_compressor),
        ));
        // Share the compressor, but keep the preceding probe decision per field.
        let probe = Arc::new(crate::vortex_ingest::default_layout_probe(session));
        table.with_field_writers(
            fields
                .names()
                .iter()
                .zip(fields.fields())
                .filter(|(_, dtype)| matches!(dtype, DType::Utf8(_)))
                .map(|(name, _)| {
                    let text =
                        local_scan_text_field(&codes, &chunked, &compressed, Arc::clone(&probe));
                    (FieldPath::from_name(name.clone()), text)
                }),
        )
    } else {
        table
    };
    (Arc::new(table), true)
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn local_scan_text_field(
    codes: &std::sync::Arc<dyn vortex::layout::LayoutStrategy>,
    chunked: &std::sync::Arc<dyn vortex::layout::LayoutStrategy>,
    compressed: &std::sync::Arc<dyn vortex::layout::LayoutStrategy>,
    probe: std::sync::Arc<impl vortex::layout::layouts::compressed::CompressorPlugin>,
) -> std::sync::Arc<dyn vortex::layout::LayoutStrategy> {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    };
    use vortex::array::{
        IntoArray as _,
        arrays::{Dict, SliceArray},
    };
    use vortex::layout::layouts::dict::writer::{DictLayoutOptions, DictStrategy};

    // BoundedIngestLayout finishes one scan batch before starting the next.
    // A short plain tail can otherwise prevent dictionary reuse for every
    // preceding chunk. Allow one short probe after a full dictionary, never
    // an unbounded stream of extra layouts for fragmented input.
    let continuation = AtomicBool::new(false);
    let dictionary = DictStrategy::new(
        Arc::clone(codes),
        Arc::clone(compressed),
        Arc::clone(chunked),
        DictLayoutOptions {
            probe_len: SCAN_ROWS,
            ..Default::default()
        },
        Arc::new(
            move |sample: &vortex::array::ArrayRef, ctx: &mut vortex::array::ExecutionCtx| {
                if sample.len() < SCAN_ROWS && !continuation.load(Relaxed) {
                    // Decline even when the original input is a dictionary.
                    return Ok(SliceArray::try_new(sample.clone(), 0..sample.len())?.into_array());
                }
                let candidate = probe.compress_chunk(sample, ctx)?;
                continuation.store(sample.len() == SCAN_ROWS && candidate.is::<Dict>(), Relaxed);
                Ok(candidate)
            },
        ),
    );
    zoned_field(Arc::new(dictionary), Arc::clone(compressed))
}

#[cfg(feature = "vortex-write")]
fn zoned_field(
    data: std::sync::Arc<dyn vortex::layout::LayoutStrategy>,
    statistics: std::sync::Arc<dyn vortex::layout::LayoutStrategy>,
) -> std::sync::Arc<dyn vortex::layout::LayoutStrategy> {
    use std::{num::NonZeroUsize, sync::Arc};
    use vortex::layout::layouts::{
        repartition::{RepartitionStrategy, RepartitionWriterOptions},
        zoned::writer::{ZonedLayoutOptions, ZonedStrategy},
    };
    let zoned = ZonedStrategy::new(
        data,
        statistics,
        ZonedLayoutOptions {
            block_size: NonZeroUsize::new(SCAN_ROWS).expect("SCAN_ROWS is non-zero"),
            concurrency: NonZeroUsize::new(1).expect("concurrency is non-zero"),
            ..Default::default()
        },
    );
    Arc::new(RepartitionStrategy::new(
        zoned,
        RepartitionWriterOptions {
            block_size_minimum: 0,
            block_len_multiple: SCAN_ROWS,
            block_size_target: None,
            canonicalize: false,
        },
    ))
}

#[cfg(feature = "vortex-write")]
#[path = "local_primitive_native_sink_batches.rs"]
mod batches;

#[cfg(all(test, feature = "native-binary-objects"))]
#[path = "local_primitive_native_sink_binary_object_tests.rs"]
mod binary_object_tests;

pub(super) struct NativeSinkPlan {
    pub(super) session: ResidentVortexSession,
    pub(super) source: NativeSinkInput,
    source_path: Option<PathBuf>,
    pub(super) projection: Option<BoundExpression>,
    pub(super) filter: Option<BoundExpression>,
    pub(super) dtype: DType,
    pub(super) columns: Vec<String>,
    pub(super) row_count: u64,
    pub(super) limit: Option<u64>,
    pub(super) metadata_pruned: bool,
    #[cfg(feature = "vortex-write")]
    pub(super) durable_sync: bool,
    schema_metadata: shardloom_exec::live_memory::MemoryLease,
}

/// Classify the complete producer, never a scan below a computed result.
#[cfg(feature = "vortex-write")]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ProducerShape {
    /// Arbitrary fragments from relational operators or caller-owned batches.
    Fragments,
    /// A native file kernel has a proven upper row bound.
    FileProjection,
    /// Held, unfiltered local scan. The batch count is not known at bind time.
    #[cfg(feature = "universal-format-io")]
    LocalScan,
}

pub(super) enum NativeSinkInput {
    #[cfg(all(test, feature = "vortex-write"))]
    Source(PreparedVortexSource),
    #[cfg(feature = "vortex-write")]
    Completed(crate::resident_session::OwnedVortexResultBatch),
    Produced {
        session: ResidentVortexSession,
        sources: Vec<PreparedVortexSource>,
        #[cfg(feature = "vortex-write")]
        shape: ProducerShape,
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        preparations: Vec<std::sync::Arc<crate::prepared_source_binding::LocalPreparationIdentity>>,
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        columnar: Vec<std::sync::Arc<LocalColumnarSource>>,
    },
}

pub(super) type ArrayProducer<'a> = dyn FnMut(
        &NativeExecutionContext<'_>,
        usize,
        &mut dyn FnMut(vortex::array::ArrayRef) -> Result<bool>,
    ) -> Result<()>
    + 'a;

impl NativeSinkInput {
    pub(super) fn validate_generation(&self) -> Result<()> {
        match self {
            // Complete owned output was exposed only after final source
            // validation. Its lifetime no longer depends on a source file.
            #[cfg(feature = "vortex-write")]
            Self::Completed(_) => Ok(()),
            #[cfg(all(test, feature = "vortex-write"))]
            Self::Source(source) => source.validate_generation(),
            Self::Produced { sources, .. } => {
                sources
                    .iter()
                    .try_for_each(PreparedVortexSource::validate_generation)?;
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                if let Self::Produced {
                    preparations,
                    columnar,
                    ..
                } = self
                {
                    for source in preparations {
                        source.validate_generation()?;
                    }
                    for source in columnar {
                        source.validate_generation()?;
                    }
                }
                Ok(())
            }
        }
    }

    pub(super) fn is_source(&self) -> bool {
        match self {
            #[cfg(all(test, feature = "vortex-write"))]
            Self::Source(_) => true,
            #[cfg(feature = "vortex-write")]
            Self::Completed(_) => false,
            Self::Produced { .. } => false,
        }
    }

    pub(super) fn is_produced(&self) -> bool {
        matches!(self, Self::Produced { .. })
    }

    #[cfg(feature = "vortex-write")]
    fn needs_compaction(&self) -> bool {
        matches!(self, Self::Produced { shape, .. } if *shape != ProducerShape::FileProjection)
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn is_local_scan(&self) -> bool {
        matches!(
            self,
            Self::Produced {
                shape: ProducerShape::LocalScan,
                ..
            }
        )
    }

    pub(super) fn with_native_execution_or_admitted<T>(
        &self,
        cancellation: &CancellationToken,
        admitted: Option<&NativeExecutionContext<'_>>,
        execute: impl FnOnce(
            Option<&vortex::file::VortexFile>,
            &NativeExecutionContext<'_>,
        ) -> Result<T>,
    ) -> Result<T> {
        cancellation.check()?;
        if let Some(context) = admitted {
            return match self {
                Self::Produced {
                    session, sources, ..
                } => session.with_admitted_sources_execution(sources, context, |context| {
                    let result = execute(None, context)?;
                    self.validate_generation()?;
                    Ok(result)
                }),
                #[cfg(feature = "vortex-write")]
                _ => Err(sink_error(
                    "shared admission requires a produced result from the same native owner",
                )),
            };
        }
        match self {
            #[cfg(all(test, feature = "vortex-write"))]
            Self::Source(source) => source
                .with_native_execution_controlled(cancellation, |file, context| {
                    execute(Some(file), context)
                }),
            #[cfg(feature = "vortex-write")]
            Self::Completed(result) => result
                .retained_session()
                .with_native_execution_context(cancellation, |context| execute(None, context)),
            Self::Produced {
                session, sources, ..
            } => {
                if sources.is_empty() {
                    session.with_owned_execution(cancellation, |context| {
                        let result = execute(None, context)?;
                        self.validate_generation()?;
                        Ok(result)
                    })
                } else {
                    session.with_sources_execution(sources, cancellation, |context| {
                        let result = execute(None, context)?;
                        self.validate_generation()?;
                        Ok(result)
                    })
                }
            }
        }
    }
}

#[cfg(all(test, feature = "vortex-write"))]
pub(super) fn try_execute(
    request: &VortexQueryPrimitiveRequest,
    source_path: &Path,
    output_path: &Path,
    allow_overwrite: bool,
    policy: VortexLocalPrimitiveExecutionPolicy,
) -> Result<Option<VortexLocalPrimitiveRowExportReport>> {
    let Some(plan) = prepare(request, source_path, policy)? else {
        return Ok(None);
    };
    plan.write(request, output_path, allow_overwrite, policy)
        .map(Some)
}

#[cfg(all(test, feature = "vortex-write"))]
fn is_source_projection(request: &VortexQueryPrimitiveRequest) -> bool {
    request.kind == VortexQueryPrimitiveKind::ExpressionProjectRows
        && request
            .expression_projection
            .as_ref()
            .is_none_or(VortexExpressionProjectionRequest::is_empty)
        && request
            .structured_projection
            .as_ref()
            .is_some_and(|projection| {
                !projection.is_empty()
                    && projection.columns.iter().all(|column| {
                        matches!(column.expr, VortexStructuredProjectionExpr::SourceColumn(_))
                    })
            })
}

#[cfg(all(test, feature = "vortex-write"))]
pub(super) fn prepare(
    request: &VortexQueryPrimitiveRequest,
    source_path: &Path,
    policy: VortexLocalPrimitiveExecutionPolicy,
) -> Result<Option<NativeSinkPlan>> {
    let simple = matches!(
        request.kind,
        VortexQueryPrimitiveKind::ProjectColumns
            | VortexQueryPrimitiveKind::FilterPredicate
            | VortexQueryPrimitiveKind::FilterAndProject
    );
    let source_projection = is_source_projection(request);
    if !simple && !source_projection {
        if request.kind == VortexQueryPrimitiveKind::ExpressionProjectRows
            && request.predicate.is_some()
        {
            return Err(sink_error(
                "filtered expression output requires source-column projections; constructed expressions and rewrites are not admitted",
            ));
        }
        return Ok(None);
    }
    if !request.diagnostics_allow_execution() {
        return Err(sink_error("request diagnostics prohibit native output"));
    }
    if request.source_order_limit == Some(0) {
        return Err(sink_error("source-order limit must be positive"));
    }
    let session = ResidentVortexSession::new(
        policy.resource_envelope().memory_budget_bytes,
        policy.max_parallelism,
    )?;
    let source = session.prepare_file(source_path)?;
    let metadata = source_metadata(request, &session, &source, source_projection)?;
    let scan_plan = row_export_scan_plan(request, source.dtype())?;
    if scan_plan.residual_predicate.is_some() {
        if source_projection {
            return Err(sink_error(
                "source-column expression output requires a native source predicate; residual predicates are not admitted",
            ));
        }
        return Ok(None);
    }
    let (projection, columns) = if source_projection {
        let (projection, columns) = prepare_source_projection(request, &source)?;
        (Some(projection), columns)
    } else {
        (
            scan_plan
                .projection
                .as_ref()
                .map(|projection| bind_vortex_scan_expr(source.file(), projection))
                .transpose()?,
            projected_column_names(source.dtype(), &request.projection, request.kind)?,
        )
    };
    let dtype = projection.as_ref().map_or_else(
        || source.dtype().clone(),
        |projection| projection.dtype().clone(),
    );
    let filters = super::BoundScanExpressions::bind_parts(
        source.dtype(),
        None,
        scan_plan.filter.as_ref(),
        session.memory().into(),
        vortex_error,
    )?;
    let metadata_pruned = filters
        .exclusion(source.file(), &scan_plan)?
        .unwrap_or(false);
    let filter = filters.filter;
    let row_count = source.file().row_count();
    Ok(Some(NativeSinkPlan {
        session,
        source: NativeSinkInput::Source(source),
        source_path: Some(fs::canonicalize(source_path).map_err(vortex_error)?),
        projection,
        filter,
        dtype,
        columns,
        row_count,
        limit: request.source_order_limit.map(usize_to_u64).transpose()?,
        metadata_pruned,
        durable_sync: true,
        schema_metadata: metadata,
    }))
}

#[cfg(all(test, feature = "vortex-write"))]
fn source_metadata(
    request: &VortexQueryPrimitiveRequest,
    session: &ResidentVortexSession,
    source: &PreparedVortexSource,
    source_projection: bool,
) -> Result<shardloom_exec::live_memory::MemoryLease> {
    let mut metadata = if let Some(fields) = source.dtype().as_struct_fields_opt() {
        crate::native_payload_schema::reserve_names(session.memory(), fields.nfields(), |index| {
            fields.names()[index].as_ref()
        })?
    } else {
        // Primitive native files expose the existing implicit `value` column.
        // The scan planner remains responsible for logical-type admission.
        crate::native_payload_schema::reserve_names(session.memory(), 1, |_| "value")?
    };
    let output_bytes = if source_projection {
        let projection = request
            .structured_projection
            .as_ref()
            .ok_or_else(|| sink_error("source projection is absent"))?;
        crate::native_payload_schema::names_bytes(projection.columns.len(), |index| {
            projection.columns[index].output_column.as_str()
        })?
    } else if let shardloom_plan::ProjectionRequest::Columns(columns) = &request.projection {
        crate::native_payload_schema::names_bytes(columns.len(), |index| columns[index].as_str())?
    } else {
        0
    };
    metadata.resize(
        metadata
            .bytes()
            .checked_add(output_bytes)
            .ok_or_else(|| sink_error("native source projection metadata overflow"))?,
    )?;
    Ok(metadata)
}

#[cfg(all(test, feature = "vortex-write"))]
fn prepare_source_projection(
    request: &VortexQueryPrimitiveRequest,
    source: &PreparedVortexSource,
) -> Result<(BoundExpression, Vec<String>)> {
    let structured = request
        .structured_projection
        .as_ref()
        .ok_or_else(|| sink_error("structured projection disappeared"))?;
    let mut fields = Vec::with_capacity(structured.columns.len());
    let mut names = std::collections::BTreeSet::new();
    for column in &structured.columns {
        if column.output_column.is_empty() || !names.insert(column.output_column.clone()) {
            return Err(sink_error("output columns must be unique and nonempty"));
        }
        let VortexStructuredProjectionExpr::SourceColumn(source_column) = &column.expr else {
            return Err(sink_error("only native source projections are admitted"));
        };
        fields.push((
            column.output_column.clone(),
            predicate_field_expr(source.dtype(), source_column.as_str(), request.kind)?.0,
        ));
    }
    Ok((
        bind_vortex_scan_expr(source.file(), &pack(fields, Nullability::NonNullable))?,
        structured.output_columns(),
    ))
}

impl NativeSinkPlan {
    /// An unfiltered import already holds the source batch under scan
    /// admission. Let the native writer consume that batch without first
    /// cutting it into public result pages. Other producers keep their cap.
    pub(super) fn relational_batch_limit(
        &self,
        format: super::VortexLocalPrimitiveRowExportFormat,
        result_rows: usize,
    ) -> usize {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if format == super::VortexLocalPrimitiveRowExportFormat::Vortex
            && self.source.is_local_scan()
            && (1..=NATIVE_SINK_ZONED_MAX_COLUMNS).contains(&self.columns.len())
            && self.session.memory().snapshot().limit_bytes >= NATIVE_SINK_ZONED_MIN_MEMORY_BYTES
        {
            return SCAN_ROWS;
        }
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        let _ = (self, format);
        result_rows
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn with_producer_shape(mut self, producer: ProducerShape) -> Self {
        if let NativeSinkInput::Produced { shape, .. } = &mut self.source {
            *shape = producer;
        }
        self
    }

    /// Control whether `sync_all()` is issued before reopening and atomically
    /// committing the output file (`true` by default for durable publications).
    #[must_use]
    #[cfg(all(test, feature = "vortex-write"))]
    pub(super) const fn with_durable_sync(mut self, durable_sync: bool) -> Self {
        self.durable_sync = durable_sync;
        self
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn with_columnar_sources<'a>(
        mut self,
        sources: impl Iterator<Item = &'a std::sync::Arc<LocalColumnarSource>> + Clone,
    ) -> Result<Self> {
        let count = sources.clone().count();
        let bytes = count
            .checked_mul(std::mem::size_of::<std::sync::Arc<LocalColumnarSource>>())
            .ok_or_else(|| sink_error("source metadata capacity overflow"))?;
        self.schema_metadata.resize(
            self.schema_metadata
                .bytes()
                .checked_add(bytes as u64)
                .ok_or_else(|| sink_error("source metadata capacity overflow"))?,
        )?;
        if let NativeSinkInput::Produced { columnar, .. } = &mut self.source {
            columnar.try_reserve_exact(count).map_err(vortex_error)?;
            if columnar.capacity() > count {
                return Err(sink_error("source metadata exceeds admission"));
            }
            columnar.extend(sources.cloned());
        }
        Ok(self)
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn with_preparation_sources(
        mut self,
        sources: Vec<std::sync::Arc<crate::prepared_source_binding::LocalPreparationIdentity>>,
    ) -> Self {
        if let NativeSinkInput::Produced { preparations, .. } = &mut self.source {
            *preparations = sources;
        }
        self
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn produced(
        session: ResidentVortexSession,
        dtype: DType,
        upper_rows: u64,
        source_path: Option<PathBuf>,
        source: Option<PreparedVortexSource>,
    ) -> Result<Self> {
        Self::produced_sources(
            session,
            dtype,
            upper_rows,
            source_path,
            source.into_iter().collect(),
        )
    }

    pub(super) fn produced_sources(
        session: ResidentVortexSession,
        dtype: DType,
        upper_rows: u64,
        source_path: Option<PathBuf>,
        sources: Vec<PreparedVortexSource>,
    ) -> Result<Self> {
        let fields = dtype
            .as_struct_fields_opt()
            .ok_or_else(|| sink_error("produced output requires a struct dtype"))?;
        let metadata = crate::native_payload_schema::reserve_names(
            session.memory(),
            fields.nfields(),
            |index| fields.names()[index].as_ref(),
        )?;
        let columns = fields.names().iter().map(ToString::to_string).collect();
        Ok(Self {
            source: NativeSinkInput::Produced {
                session: session.clone(),
                sources,
                #[cfg(feature = "vortex-write")]
                shape: ProducerShape::Fragments,
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                preparations: Vec::new(),
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                columnar: Vec::new(),
            },
            session,
            source_path,
            projection: None,
            filter: None,
            dtype,
            columns,
            row_count: upper_rows.max(1),
            limit: None,
            metadata_pruned: false,
            #[cfg(feature = "vortex-write")]
            durable_sync: true,
            schema_metadata: metadata,
        })
    }

    pub(super) fn validate_destination(&self, path: &Path) -> Result<()> {
        debug_assert!(
            self.schema_metadata.bytes()
                >= self
                    .columns
                    .iter()
                    .map(|name| name.len() as u64)
                    .sum::<u64>()
        );
        self.source.validate_generation()?;
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if let NativeSinkInput::Produced {
            preparations,
            columnar,
            ..
        } = &self.source
        {
            for source in preparations {
                source.validate_destination(path)?;
            }
            for source in columnar {
                source.validate_destination(path)?;
            }
        }
        let same_file = match &self.source {
            #[cfg(all(test, feature = "vortex-write"))]
            NativeSinkInput::Source(source) => source.aliases_file(path)?,
            #[cfg(feature = "vortex-write")]
            NativeSinkInput::Completed(_) => false,
            NativeSinkInput::Produced { sources, .. } => {
                let mut same_file = false;
                for source in sources {
                    same_file |= source.aliases_file(path)?;
                }
                same_file
            }
        };
        if same_file
            || self.source_path.as_ref().is_some_and(|source_path| {
                fs::canonicalize(path).is_ok_and(|path| path == *source_path)
                    || identity(path).is_ok_and(|output| {
                        identity(source_path).is_ok_and(|source| source == output)
                    })
            })
        {
            return Err(sink_error("source and output must be different files"));
        }
        Ok(())
    }

    pub(super) fn consume(
        &self,
        file: Option<&vortex::file::VortexFile>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        producer: Option<&mut ArrayProducer<'_>>,
        mut consume: impl FnMut(vortex::array::ArrayRef) -> Result<bool>,
    ) -> Result<()> {
        #[cfg(not(feature = "vortex-write"))]
        let _ = file;
        #[cfg(feature = "vortex-write")]
        if !self.source.is_produced() {
            let arrays = self.arrays(file, context.runtime(), batch_rows)?;
            #[cfg(test)]
            let arrays = overlap_timing::instrument(arrays);
            for array in arrays {
                context.check_cancelled()?;
                if !consume(array?)? {
                    break;
                }
            }
            return context.check_cancelled();
        }
        producer.ok_or_else(|| sink_error("computed result producer is absent"))?(
            context,
            batch_rows,
            &mut |array| {
                context.check_cancelled()?;
                if array.dtype() != &self.dtype {
                    return Err(sink_error("computed result changed the declared dtype"));
                }
                let keep = consume(array)?;
                context.check_cancelled()?;
                if !keep {
                    return Err(sink_error(
                        "computed result consumer stopped before complete output",
                    ));
                }
                Ok(true)
            },
        )
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn completed(
        result: crate::resident_session::OwnedVortexResultBatch,
    ) -> Result<Self> {
        result.validate_schema_and_rows()?;
        let dtype = result.dtype().clone();
        let fields = dtype
            .as_struct_fields_opt()
            .ok_or_else(|| sink_error("completed result requires a struct dtype"))?;
        let metadata = crate::native_payload_schema::reserve_names(
            result.retained_session().memory(),
            fields.nfields(),
            |index| fields.names()[index].as_ref(),
        )?;
        let columns = fields.names().iter().map(ToString::to_string).collect();
        Ok(Self {
            session: result.retained_session(),
            row_count: result.row_count(),
            source: NativeSinkInput::Completed(result),
            source_path: None,
            projection: None,
            filter: None,
            dtype,
            columns,
            limit: None,
            metadata_pruned: false,
            durable_sync: true,
            schema_metadata: metadata,
        })
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn arrays<'a>(
        &'a self,
        file: Option<&'a vortex::file::VortexFile>,
        runtime: &'a vortex::io::runtime::current::CurrentThreadRuntime,
        batch_rows: usize,
    ) -> Result<Box<dyn Iterator<Item = Result<vortex::array::ArrayRef>> + 'a>> {
        if let NativeSinkInput::Completed(result) = &self.source {
            return Ok(Box::new(result.arrays().iter().flat_map(move |array| {
                (0..array.len()).step_by(batch_rows).map(move |start| {
                    array
                        .slice(start..array.len().min(start + batch_rows))
                        .map_err(vortex_error)
                })
            })));
        }
        #[cfg(not(test))]
        {
            let _ = (file, runtime);
            Err(sink_error("a produced result requires its native consumer"))
        }
        #[cfg(test)]
        {
            let file = file.ok_or_else(|| sink_error("native source file is absent"))?;
            let mut scan = file
                .scan()
                .map_err(vortex_error)?
                .with_ordered(true)
                .with_split_by(SplitBy::RowCount(batch_rows))
                .with_concurrency(1);
            if let Some(projection) = self.projection.clone() {
                scan = scan.with_projection(projection);
            }
            if let Some(filter) = self.filter.clone() {
                scan = scan.with_filter(filter);
            }
            if self.filter.is_none()
                && let Some(limit) = self.limit
            {
                scan = scan.with_limit(limit);
            }
            Ok(Box::new(
                scan.into_array_iter(runtime)
                    .map_err(vortex_error)?
                    .map(|array| array.map_err(vortex_error)),
            ))
        }
    }

    // Keep reservation, staged generation validation, publication, and evidence
    // in one operation so their lifetime and commit ordering remain visible.
    #[allow(clippy::too_many_lines)]
    #[cfg(all(test, feature = "vortex-write"))]
    pub(super) fn write(
        self,
        request: &VortexQueryPrimitiveRequest,
        output_path: &Path,
        allow_overwrite: bool,
        policy: VortexLocalPrimitiveExecutionPolicy,
    ) -> Result<VortexLocalPrimitiveRowExportReport> {
        self.write_produced(
            request,
            output_path,
            allow_overwrite,
            policy,
            None,
            &CancellationToken::default(),
            None,
        )
    }

    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    #[cfg(feature = "vortex-write")]
    pub(super) fn metadata_reservation_bytes(
        &self,
        max_chunks: usize,
        encoded_schema_bytes: u64,
    ) -> Result<u64> {
        let metadata_base = self
            .schema_metadata
            .bytes()
            .max(encoded_schema_bytes)
            .checked_add(128 * 1024)
            .ok_or_else(|| sink_error("native sink schema metadata overflow"))?;
        if self.source.needs_compaction() {
            Ok(metadata_base)
        } else {
            // The zoned strategy repartitions file slices into SCAN_ROWS
            // blocks irrespective of the consumer batch size. A flat writer
            // still meters each actual fragment via accounted_strategy.
            let max_chunks = if self.source.is_produced() {
                max_chunks.div_ceil(SCAN_ROWS)
            } else {
                max_chunks
            };
            u64::try_from(max_chunks)
                .ok()
                .and_then(|chunks| chunks.checked_mul(METADATA_BYTES_PER_CHUNK))
                .and_then(|bytes| bytes.checked_add(metadata_base))
                .ok_or_else(|| sink_error("native sink metadata reservation overflow"))
        }
    }

    /// Local scans can deliver an unknown number of bounded batches. Complete
    /// a columnar subtree before accepting the next one so the compressor
    /// cannot retain a whole file of source buffers while waiting for EOF.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn bound_scan_layout(
        &self,
        strategy: std::sync::Arc<dyn vortex::layout::LayoutStrategy>,
        zoned: bool,
    ) -> Result<(std::sync::Arc<dyn vortex::layout::LayoutStrategy>, u64)> {
        use crate::vortex_ingest::bounded_ingest_layout::BoundedIngestLayout;

        if !zoned || !self.source.is_local_scan() {
            return Ok((strategy, 0));
        }
        // Charge the enclosing chunk plus its per-field layouts, segment
        // addresses and zone descriptors before submitting a nonempty batch.
        // The shared ingest layout owns the growing child-reference vector.
        // The terminal footer check still rejects any excess before publish.
        let per_batch = u64::try_from(self.columns.len())
            .ok()
            .and_then(|fields| fields.checked_mul(1024))
            .and_then(|bytes| bytes.checked_add(METADATA_BYTES_PER_CHUNK))
            .ok_or_else(|| sink_error("native scan layout size overflow"))?;
        let layout = BoundedIngestLayout::new(strategy, 0, self.session.memory().reserve(0)?);
        Ok((std::sync::Arc::new(layout), per_batch))
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    #[cfg(feature = "vortex-write")]
    pub(super) fn write_produced(
        self,
        request: &VortexQueryPrimitiveRequest,
        output_path: &Path,
        allow_overwrite: bool,
        policy: VortexLocalPrimitiveExecutionPolicy,
        producer: Option<&mut ArrayProducer<'_>>,
        cancellation: &CancellationToken,
        admitted: Option<&NativeExecutionContext<'_>>,
    ) -> Result<VortexLocalPrimitiveRowExportReport> {
        self.validate_destination(output_path)?;
        let max_chunks = if self.source.is_produced() {
            usize::try_from(self.row_count)
                .map_err(|_| sink_error("computed chunk bound overflow"))?
        } else if let NativeSinkInput::Completed(result) = &self.source {
            result.arrays().iter().try_fold(0_usize, |chunks, array| {
                chunks
                    .checked_add(array.len().div_ceil(SCAN_ROWS))
                    .ok_or_else(|| sink_error("completed chunk count overflow"))
            })?
        } else if self.metadata_pruned {
            0
        } else {
            let chunks = if self.filter.is_none() {
                self.row_count
                    .min(self.limit.unwrap_or(u64::MAX))
                    .div_ceil(SCAN_ROWS as u64)
            } else {
                self.row_count
                    .div_ceil(SCAN_ROWS as u64)
                    .min(self.limit.unwrap_or(u64::MAX))
            };
            usize::try_from(chunks).map_err(|_| sink_error("source chunk count overflow"))?
        };
        // The footer serializes every nested field, not only the top-level
        // column names retained by the plan. Transfer the complete schema
        // reservation into the writer's existing metadata owner before writing.
        // General provider types keep the sink's existing pass-through domain.
        let scope = (self.session.memory(), cancellation);
        let mut metadata =
            match crate::native_payload_schema::reserve_encoded_schema(&self.dtype, scope) {
                Ok(metadata) => metadata,
                Err(ShardLoomError::NotImplemented(_)) => {
                    crate::native_payload_schema::reserve_serialization(&self.dtype, scope)?
                }
                Err(error) => return Err(error),
            };
        let metadata_bytes = self.metadata_reservation_bytes(max_chunks, metadata.bytes())?;
        metadata.resize(metadata_bytes)?;
        let metadata = std::sync::Arc::new(std::sync::Mutex::new(metadata));
        let statistics = crate::native_file_statistics::FileStatisticsReservation::reserve(
            &self.dtype,
            self.session.memory(),
        )?;
        let statistics_bytes = statistics.bytes();
        let mut output = OwnedOutput::new(output_path, allow_overwrite)?;
        let filter_applied = self.filter.is_some();
        let projection_applied = self.projection.is_some();
        let mut rows_written = 0_u64;
        let mut arrays_read = 0_usize;
        let mut arrays_submitted = 0_u64;
        let mut max_rows = 0_usize;
        let mut native_bytes = 0_u64;
        let mut adapter_copied_bytes = 0_u64;
        let mut adapter_scalars = 0_u64;
        let mut matched_rows_observed = 0_u64;
        let mut stopped_at_limit = false;
        #[cfg(feature = "native-binary-objects")]
        let mut object_metadata_bytes = 0_u64;
        let mut zoned_btrblocks_used = false;
        self.source.with_native_execution_or_admitted(
            cancellation,
            admitted,
            |file, execution| {
                let session = execution.native_session();
                let runtime = execution.runtime();
                let allowed_encodings = session
                    .enabled_component_ids(ComponentKind::Array)
                    .into_iter()
                    .collect::<std::collections::BTreeSet<_>>();
                let mut context = session.create_execution_ctx();
                #[cfg(feature = "native-binary-objects")]
                let has_binary_objects =
                    crate::native_binary_type::contains(&self.dtype, execution.into(), |cause| {
                        sink_error(&cause.to_string())
                    })?;
                #[cfg(not(feature = "native-binary-objects"))]
                let has_binary_objects = false;
                let (strategy, used_zoned) = build_native_sink_strategy(
                    &self.dtype,
                    &self.source,
                    max_chunks,
                    has_binary_objects,
                    self.session.memory(),
                    &metadata,
                    session,
                );
                zoned_btrblocks_used = used_zoned;
                #[cfg(feature = "universal-format-io")]
                let (strategy, scan_layout_bytes) = self.bound_scan_layout(strategy, used_zoned)?;
                #[cfg(feature = "native-binary-objects")]
                let (strategy, objects) =
                    crate::binary_object::writer::strategy(strategy, &self.dtype, execution)?;
                let mut writer = super::native_writer::NativeWriter::persisted(
                    session,
                    runtime,
                    &mut output.file,
                    self.dtype.clone(),
                    strategy,
                    statistics,
                );
                #[cfg(feature = "native-binary-objects")]
                if let Some(objects) = &objects {
                    objects.watch_sink_failure(writer.failure_signal())?;
                }
                let mut batches =
                    batches::Batches::new(&self.dtype, self.source.needs_compaction(), execution)?;
                let mut submit = |array| {
                    // Complete only pending native work; larger admitted
                    // physical arrays pass through the batcher unchanged.
                    #[cfg(all(test, feature = "vortex-write"))]
                    let started = overlap_timing::clock();
                    let (array, _) = native_flat_layout::complete_for_serialization(
                        array,
                        &allowed_encodings,
                        &mut context,
                    )
                    .map_err(vortex_error)?;
                    #[cfg(all(test, feature = "vortex-write"))]
                    overlap_timing::record("serialization_completion", started);
                    native_bytes = native_bytes
                        .checked_add(array.nbytes())
                        .ok_or_else(|| sink_error("native sink logical byte overflow"))?;
                    #[cfg(feature = "native-binary-objects")]
                    if let Some(objects) = &objects {
                        objects.observe(&array, execution)?;
                    }
                    #[cfg(feature = "universal-format-io")]
                    if scan_layout_bytes != 0 {
                        let mut credit = metadata
                            .lock()
                            .map_err(|_| sink_error("metadata owner poisoned"))?;
                        let next =
                            credit
                                .bytes()
                                .checked_add(scan_layout_bytes)
                                .ok_or_else(|| {
                                    sink_error("native scan metadata reservation overflow")
                                })?;
                        credit.resize(next)?;
                    }
                    #[cfg(all(test, feature = "vortex-write"))]
                    let started = overlap_timing::clock();
                    writer.push(array).map_err(vortex_error)?;
                    #[cfg(all(test, feature = "vortex-write"))]
                    {
                        overlap_timing::record("writer_push", started);
                        overlap_timing::buffered(writer.buffered_bytes());
                    }
                    arrays_submitted += 1;
                    Ok(())
                };
                let delivery = if self.source.is_produced()
                    || (!self.metadata_pruned && self.row_count > 0)
                {
                    self.consume(file, execution, SCAN_ROWS, producer, |array| {
                        if array.len() > SCAN_ROWS {
                            return Err(sink_error(
                                "native source scan exceeded admitted row batch",
                            ));
                        }
                        if array.is_empty() {
                            return Ok(true);
                        }
                        arrays_read += 1;
                        max_rows = max_rows.max(array.len());
                        matched_rows_observed = matched_rows_observed
                            .checked_add(usize_to_u64(array.len())?)
                            .ok_or_else(|| sink_error("native sink observed row count overflow"))?;
                        let remaining = self.limit.map_or(usize::MAX, |limit| {
                            usize::try_from(limit.saturating_sub(rows_written))
                                .unwrap_or(usize::MAX)
                        });
                        let array = if array.len() > remaining {
                            array.slice(0..remaining).map_err(vortex_error)?
                        } else {
                            array
                        };
                        rows_written = rows_written
                            .checked_add(usize_to_u64(array.len())?)
                            .ok_or_else(|| sink_error("native sink row count overflow"))?;
                        batches.push(array, execution, &mut submit)?;
                        if self.limit == Some(rows_written) {
                            stopped_at_limit = true;
                            return Ok(false);
                        }
                        Ok(true)
                    })
                } else {
                    Ok(())
                };
                delivery?;
                batches.flush(execution, &mut submit)?;
                (adapter_copied_bytes, adapter_scalars) = batches.copy_counts();
                drop(batches);
                #[cfg(feature = "native-binary-objects")]
                if let Some(objects) = &objects {
                    objects.complete_input();
                }
                #[cfg(all(test, feature = "vortex-write"))]
                let started = overlap_timing::clock();
                let summary = writer.finish().map_err(vortex_error)?;
                #[cfg(feature = "native-binary-objects")]
                {
                    object_metadata_bytes = objects
                        .as_ref()
                        .map_or(0, |objects| objects.metadata_bytes());
                }
                #[cfg(all(test, feature = "vortex-write"))]
                overlap_timing::record("writer_finish", started);
                let metadata_bytes = metadata
                    .lock()
                    .map_err(|_| sink_error("metadata owner poisoned"))?
                    .bytes()
                    .checked_add(statistics_bytes)
                    .ok_or_else(|| sink_error("native sink metadata reservation overflow"))?;
                #[cfg(feature = "native-binary-objects")]
                let metadata_bytes = metadata_bytes
                    .checked_add(object_metadata_bytes)
                    .ok_or_else(|| sink_error("native object footer reservation overflow"))?;
                if summary.row_count() != rows_written
                    || summary.footer().approx_byte_size().is_none_or(|bytes| {
                        u64::try_from(bytes).unwrap_or(u64::MAX) > metadata_bytes
                    })
                {
                    return Err(sink_error(
                        "native output row count or footer exceeded admission",
                    ));
                }
                #[cfg(all(test, feature = "vortex-write"))]
                let started = overlap_timing::clock();
                if self.durable_sync {
                    output.file.sync_all().map_err(vortex_error)?;
                }
                let reopened = runtime
                    .block_on(session.open_options().open_path(&output.temporary))
                    .map_err(vortex_error)?;
                if reopened.dtype() != &self.dtype || reopened.row_count() != rows_written {
                    return Err(sink_error(
                        "native output dtype or row count validation failed",
                    ));
                }
                #[cfg(all(test, feature = "vortex-write"))]
                overlap_timing::record("sync_and_reopen", started);
                Ok(())
            },
        )?;
        #[cfg(all(test, feature = "vortex-write"))]
        let started = overlap_timing::clock();
        let checksum = output.checksum()?;
        cancellation.check()?;
        self.source.validate_generation()?;
        output.commit()?;
        let metadata_bytes = metadata
            .lock()
            .map_err(|_| sink_error("metadata owner poisoned"))?
            .bytes();
        #[cfg(feature = "native-binary-objects")]
        let metadata_bytes = metadata_bytes.saturating_add(object_metadata_bytes);
        #[cfg(all(test, feature = "vortex-write"))]
        overlap_timing::record("checksum_and_commit", started);
        // An unfiltered footer proves the pre-limit count without reading all
        // rows. Otherwise early limit termination proves only the matches
        // already observed; exhausting the stream proves the exact count.
        let pre_limit_result_row_count = if self.source.is_produced() {
            rows_written
        } else if self.metadata_pruned {
            0
        } else if self.filter.is_none() {
            self.row_count
        } else {
            matched_rows_observed
        };
        let pre_limit_result_row_count_exact = self.filter.is_none() || !stopped_at_limit;
        let mut evidence = disabled_row_export_evidence();
        evidence.pushdown = VortexLocalPrimitiveRowExportPushdownEvidence {
            filter_pushdown_applied: filter_applied,
            projection_pushdown_applied: projection_applied,
            source_order_limit_applied: self.limit.is_some(),
        };
        evidence.upstream_scan_called =
            self.source.is_source() && !self.metadata_pruned && self.row_count > 0;
        evidence.side_effects.data_read = self.source.is_source() && arrays_read > 0;
        // Filter kernels and the native serializer may canonicalize encodings.
        // Adapter counters cover bounded compaction, not all provider decoding
        // or allocation; conservatively expose that native boundary.
        evidence.side_effects.data_decoded = arrays_read > 0;
        evidence.side_effects.data_materialized = arrays_read > 0;
        // The selected sink boundary is reported even when footer pruning or an
        // empty result means no data is actually decoded or materialized.
        evidence.materialization_boundary_reported = true;
        evidence.side_effects.write_io = true;
        evidence.native_array_sink = Some(VortexNativeArraySinkEvidence {
            native_arrays_submitted: arrays_submitted,
            native_array_logical_bytes: native_bytes,
            adapter_payload_bytes_copied: adapter_copied_bytes,
            scalar_values_materialized: adapter_scalars,
            scan_row_bound: SCAN_ROWS,
            writer_input_batch_bound: if self.source.needs_compaction() {
                batches::INPUT_ARRAY_BOUND
            } else {
                3
            },
            peak_reserved_bytes: self.session.snapshot().memory.peak_reserved_bytes,
            metadata_reserved_bytes: metadata_bytes.saturating_add(statistics_bytes),
            pre_limit_result_row_count,
            pre_limit_result_row_count_exact,
            source_generation_validated: true,
            dtype_and_row_count_validated: true,
            output_sha256: checksum,
            metadata_fidelity: if zoned_btrblocks_used {
                "native_dtype_validity_preserved;native_serializer_selects_serializable_encodings;small_produced_fragments_use_bounded_credited_native_batching;source_layout_user_metadata_not_copied;supported_file_statistics_recomputed_from_output;admitted_binary_objects_copy_selected_managed_payloads_once_and_preserve_external_references;native_btrblocks_compression_and_zoned_layout_enabled"
            } else {
                "native_dtype_validity_preserved;native_serializer_selects_serializable_encodings;small_produced_fragments_use_bounded_credited_native_batching;source_layout_user_metadata_not_copied;supported_file_statistics_recomputed_from_output;admitted_binary_objects_copy_selected_managed_payloads_once_and_preserve_external_references"
            },
            compatibility: None,
        });
        Ok(VortexLocalPrimitiveRowExportReport {
            status: VortexLocalPrimitiveExecutionStatus::Executed,
            primitive_kind: request.kind,
            output_path: output_path.display().to_string(),
            output_format: "vortex",
            rows_scanned: self.row_count,
            rows_written,
            pre_limit_result_row_count,
            projected_columns: self.columns,
            arrays_read_count: arrays_read,
            max_chunk_rows: max_rows,
            resource_envelope: policy.resource_envelope(),
            physical_policy: VortexLocalPrimitivePhysicalPolicyReport::not_selected(),
            max_parallelism_requested: policy.max_parallelism,
            scan_concurrency_per_worker: 1,
            source_order_limit_requested: self.limit,
            state_budget: VortexLocalPrimitiveStateBudgetReport::not_required(),
            evidence,
            diagnostics: Vec::new(),
        })
    }
}

pub(crate) struct OwnedOutput {
    target: PathBuf,
    pub(crate) temporary: PathBuf,
    pub(crate) file: fs::File,
    identity: (u64, u64),
    committed: bool,
}
impl OwnedOutput {
    /// Transfer an already completed file from an operation-owned private
    /// staging directory to this same create-if-absent publication owner.
    pub(super) fn from_completed_staging(target: &Path, temporary: &Path) -> Result<Self> {
        use std::os::unix::fs::MetadataExt as _;
        let owned_identity = identity(temporary)?;
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(temporary)
            .map_err(vortex_error)?;
        let metadata = file.metadata().map_err(vortex_error)?;
        if (metadata.dev(), metadata.ino()) != owned_identity {
            return Err(sink_error(
                "completed output identity changed during adoption",
            ));
        }
        Ok(Self {
            target: target.to_path_buf(),
            temporary: temporary.to_path_buf(),
            file,
            identity: owned_identity,
            committed: false,
        })
    }

    pub(crate) fn new(target: &Path, allow_overwrite: bool) -> Result<Self> {
        Self::new_with_after_preflight(target, allow_overwrite, || Ok(()))
    }

    fn new_with_after_preflight(
        target: &Path,
        allow_overwrite: bool,
        after_preflight: impl FnOnce() -> Result<()>,
    ) -> Result<Self> {
        use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
        let temporary = temporary_output_path(target)?;
        // POSIX rename cannot compare an expected destination generation as
        // part of replacement. A preceding stat or an advisory lock would not
        // protect another writer's output. Admit only atomic create-if-absent,
        // even when the caller permits overwrite; never redirect to a weaker
        // publication path. Check here so the shared preflight does not suggest
        // enabling allow_overwrite for a capability this sink cannot provide.
        match fs::symlink_metadata(target) {
            Ok(_) => {
                return Err(sink_error(
                    "atomic generation-conditional replacement is unavailable for an existing destination; choose a new output path",
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(vortex_error(error)),
        }
        prepare_output_target(target, &temporary, allow_overwrite)?;
        after_preflight()?;
        let file = fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&temporary)
            .map_err(vortex_error)?;
        let metadata = file.metadata().map_err(vortex_error)?;
        let owned_identity = (metadata.dev(), metadata.ino());
        Ok(Self {
            target: target.to_path_buf(),
            temporary,
            file,
            identity: owned_identity,
            committed: false,
        })
    }
    pub(crate) fn checksum(&mut self) -> Result<String> {
        self.file.rewind().map_err(vortex_error)?;
        let mut digest = Sha256::new();
        // Covered by the operation's existing 128 KiB metadata/scratch lease.
        let mut block = vec![0_u8; 64 * 1024].into_boxed_slice();
        loop {
            let count = self.file.read(&mut block).map_err(vortex_error)?;
            if count == 0 {
                break;
            }
            digest.update(&block[..count]);
        }
        self.file.seek(SeekFrom::End(0)).map_err(vortex_error)?;
        let mut encoded = String::with_capacity(64);
        for byte in digest.finalize() {
            write!(&mut encoded, "{byte:02x}").expect("writing digest hex cannot fail");
        }
        Ok(encoded)
    }
    pub(crate) fn commit(&mut self) -> Result<()> {
        self.commit_with_unlink(|path| fs::remove_file(path))
    }

    fn commit_with_unlink(
        &mut self,
        unlink_temporary: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> Result<()> {
        if identity(&self.temporary)? != self.identity {
            return Err(sink_error("native output temporary identity changed"));
        }
        fs::hard_link(&self.temporary, &self.target).map_err(vortex_error)?;
        if let Err(error) = unlink_temporary(&self.temporary) {
            // The complete file was published. Do not attempt a stat-then-unlink
            // rollback: that would have the same destination race as overwrite.
            // Drop still attempts cleanup of our staging file, but never removes
            // the destination. Report the partial commit for explicit recovery.
            return Err(sink_error(&format!(
                "output was published at {} but temporary unlink failed ({error}); destination preserved; inspect the output before retrying with a new path",
                self.target.display()
            )));
        }
        self.committed = true;
        Ok(())
    }
}
impl Drop for OwnedOutput {
    fn drop(&mut self) {
        if !self.committed
            && identity(&self.temporary).is_ok_and(|identity| identity == self.identity)
        {
            let _ = fs::remove_file(&self.temporary);
        }
    }
}
fn identity(path: &Path) -> Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt as _;
    let metadata = fs::symlink_metadata(path).map_err(vortex_error)?;
    if !metadata.is_file() || metadata.file_type().is_symlink() {
        return Err(sink_error("native output requires regular files"));
    }
    Ok((metadata.dev(), metadata.ino()))
}

fn sink_error(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native array sink: {message}; no fallback execution was attempted"
    ))
}

#[cfg(all(test, feature = "vortex-write"))]
#[path = "local_primitive_native_sink_overlap_timing.rs"]
mod overlap_timing;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "local_primitive_native_sink_tests.rs"]
mod tests;

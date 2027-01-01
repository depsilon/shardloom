//! Bind completed native scalar values to the declared result schema before a sink.
//! No source replay, data-dependent schema inference, or serialized JSON round trip.

use super::{
    AggregateValueTransform, Result, ShardLoomError, SimpleAggregateFunction,
    VortexQueryPrimitiveRequest, required_simple_aggregate, vortex_error,
};
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use vortex::array::{
    ArrayRef,
    dtype::{DType, Nullability, PType},
};

const MAX_ROWS: usize = 65_536;
const MAX_BYTES: usize = 8 * 1024 * 1024;

pub(super) struct CompletedRows<'a> {
    fields: Vec<(String, DType)>,
    memory: LiveMemoryPool,
    array: Option<ArrayRef>,
    ownership: MemoryLease,
    delivery: Delivery<'a>,
    finished: bool,
    float_policy: shardloom_core::FloatPolicy,
}

enum Delivery<'a> {
    Collect,
    #[cfg_attr(not(unix), allow(dead_code))]
    Stream {
        batch_rows: usize,
        cancellation: CancellationToken,
        consume: &'a mut dyn FnMut(ArrayRef) -> Result<()>,
    },
}

fn failed(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "completed native result: {message}; no fallback execution was attempted"
    ))
}

pub(super) fn source_field(dtype: &DType, name: &str) -> Result<DType> {
    optional_source_field(dtype, name)?
        .ok_or_else(|| failed(&format!("source column '{name}' is absent")))
}

/// A candidate provider may have a different result shape. Absence declines
/// that candidate, but a malformed lazy field must still fail explicitly.
pub(super) fn optional_source_field(dtype: &DType, name: &str) -> Result<Option<DType>> {
    let Some(fields) = dtype.as_struct_fields_opt() else {
        return Ok(None);
    };
    Ok(fields.try_field(name).map_err(vortex_error)?.map(|field| {
        if dtype.is_nullable() {
            field.as_nullable()
        } else {
            field
        }
    }))
}

fn transformed_dtype(dtype: DType, transform: AggregateValueTransform) -> Result<DType> {
    let nullability = dtype.nullability();
    match transform {
        AggregateValueTransform::Identity => Ok(dtype),
        AggregateValueTransform::Length => Ok(DType::Primitive(PType::U64, nullability)),
        AggregateValueTransform::ConstantInt(_) => {
            Ok(DType::Primitive(PType::I64, Nullability::NonNullable))
        }
        AggregateValueTransform::SignedAddOffset(_) => {
            Ok(DType::Primitive(PType::I64, nullability))
        }
        AggregateValueTransform::UrlDomain
        | AggregateValueTransform::RegexDomain
        | AggregateValueTransform::CaseSearchAdvZeroRefererElseEmpty => {
            Ok(DType::Utf8(nullability))
        }
        AggregateValueTransform::ExtractMinute if matches!(dtype, DType::Utf8(_)) => {
            Ok(DType::Primitive(PType::U64, nullability))
        }
        AggregateValueTransform::DateTruncMinute if matches!(dtype, DType::Utf8(_)) => Ok(dtype),
        AggregateValueTransform::AddOffset(_)
        | AggregateValueTransform::ExtractMinute
        | AggregateValueTransform::DateTruncMinute => match dtype {
            DType::Primitive(ptype, _) if ptype.is_signed_int() => {
                Ok(DType::Primitive(PType::I64, nullability))
            }
            DType::Primitive(ptype, _) if ptype.is_unsigned_int() => {
                Ok(DType::Primitive(PType::U64, nullability))
            }
            DType::Primitive(PType::F16 | PType::F32 | PType::F64, _)
                if matches!(transform, AggregateValueTransform::AddOffset(_)) =>
            {
                Ok(DType::Primitive(PType::F64, nullability))
            }
            _ => Err(failed("unsupported derived result dtype")),
        },
    }
}

pub(super) fn aggregate_fields(
    request: &VortexQueryPrimitiveRequest,
    source: &DType,
) -> Result<Vec<(String, DType)>> {
    aggregate_fields_with_bounds(request, source, true)
}

#[cfg(unix)]
pub(super) fn aggregate_stream_fields(
    request: &VortexQueryPrimitiveRequest,
    source: &DType,
) -> Result<Vec<(String, DType)>> {
    aggregate_fields_with_bounds(request, source, false)
}

fn aggregate_fields_with_bounds(
    request: &VortexQueryPrimitiveRequest,
    source: &DType,
    collect: bool,
) -> Result<Vec<(String, DType)>> {
    let aggregate = required_simple_aggregate(request)?;
    if collect && aggregate.spill.is_some() {
        return Err(failed("owned aggregate spill output is not admitted"));
    }
    if collect
        && (!aggregate.group_by.is_empty() || !aggregate.group_expressions.is_empty())
        && request.source_order_limit.is_some_and(|limit| {
            aggregate
                .offset
                .checked_add(limit)
                .is_none_or(|n| n > MAX_ROWS)
        })
    {
        return Err(failed("grouped output limit plus offset exceeds 65536"));
    }
    let mut fields = Vec::new();
    for name in &aggregate.group_by {
        fields.push((
            name.as_str().to_owned(),
            source_field(source, name.as_str())?,
        ));
    }
    for expression in &aggregate.group_expressions {
        fields.push((
            expression.alias.clone(),
            transformed_dtype(
                source_field(source, expression.column.as_str())?,
                AggregateValueTransform::from_expression(expression)?,
            )?,
        ));
    }
    for measure in &aggregate.measures {
        let dtype = match SimpleAggregateFunction::parse(&measure.function)? {
            SimpleAggregateFunction::Count | SimpleAggregateFunction::CountDistinct => {
                DType::Primitive(PType::U64, Nullability::NonNullable)
            }
            // Preserve the existing native SUM/AVG f64 accumulation contract.
            SimpleAggregateFunction::Sum | SimpleAggregateFunction::Avg => {
                DType::Primitive(PType::F64, Nullability::Nullable)
            }
            SimpleAggregateFunction::Min | SimpleAggregateFunction::Max => {
                let name = measure
                    .column
                    .as_ref()
                    .ok_or_else(|| failed("MIN/MAX column is absent"))?;
                transformed_dtype(
                    source_field(source, name.as_str())?,
                    AggregateValueTransform::from_measure_transform(
                        measure.value_transform.as_deref(),
                    )?,
                )?
                .as_nullable()
            }
        };
        fields.push((measure.alias.clone(), dtype));
    }
    Ok(fields)
}

#[cfg(unix)]
impl<'consumer> CompletedRows<'consumer> {
    pub(super) fn streaming(
        fields: Vec<(String, DType)>,
        memory: &LiveMemoryPool,
        batch_rows: usize,
        cancellation: CancellationToken,
        consume: &'consumer mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<Self> {
        Self::new(fields, memory)?.with_stream(batch_rows, cancellation, consume)
    }

    pub(super) fn streaming_native(
        fields: Vec<(String, DType)>,
        memory: &LiveMemoryPool,
        batch_rows: usize,
        cancellation: CancellationToken,
        float_policy: shardloom_core::FloatPolicy,
        consume: &'consumer mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<Self> {
        let mut result = Self::new_native(fields, (memory, &cancellation))?;
        result.float_policy = float_policy;
        result.with_stream(batch_rows, cancellation, consume)
    }

    fn with_stream(
        mut self,
        batch_rows: usize,
        cancellation: CancellationToken,
        consume: &'consumer mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<Self> {
        if batch_rows == 0 || batch_rows > 8192 {
            return Err(failed("native stream batch rows must be in 1..=8192"));
        }
        self.delivery = Delivery::Stream {
            batch_rows,
            cancellation,
            consume,
        };
        Ok(self)
    }

    pub(super) fn new_native<'scope>(
        fields: Vec<(String, DType)>,
        scope: impl Into<crate::native_payload_schema::Scope<'scope>>,
    ) -> Result<Self> {
        let scope = scope.into();
        scope.check_cancelled()?;
        let memory = scope.memory();
        if !Self::needs_native_schema(&fields) {
            return Self::new(fields, memory);
        }
        let mut ownership = crate::native_payload_schema::reserve_fields(&fields, scope)?;
        validate_names(&fields)?;
        ownership.resize(
            ownership
                .bytes()
                .checked_add(64 * 1024)
                .ok_or_else(|| failed("native schema metadata overflow"))?,
        )?;
        Ok(Self {
            fields,
            memory: memory.clone(),
            array: None,
            ownership,
            delivery: Delivery::Collect,
            finished: false,
            float_policy: shardloom_core::FloatPolicy::Strict,
        })
    }

    /// Reuse the ordered relation gather for selected file payloads. The
    /// consumer's admitted field types remain authoritative for the copy.
    pub(super) fn push_ordered(
        &mut self,
        table: &super::native_relational_batch::Table,
        positions: &[usize],
        context: &crate::resident_session::NativeExecutionContext<'_>,
    ) -> Result<()> {
        let gather = table.gather_ordered(
            super::native_relational_order::Rows::Positions(positions),
            context,
        )?;
        let array = super::native_relational_sort::gather_with_prefix(
            &gather,
            &self.fields,
            super::native_payload::CopyPolicy::ValidateValues,
            &[],
            None,
            context,
        )?;
        self.push_native(array, context)
    }

    pub(super) fn push_native(
        &mut self,
        array: ArrayRef,
        context: &crate::resident_session::NativeExecutionContext<'_>,
    ) -> Result<()> {
        use vortex::array::dtype::DType;
        context.check_cancelled()?;
        let dtype = DType::struct_(self.fields.clone(), Nullability::NonNullable);
        if self.finished || array.dtype() != &dtype {
            return Err(failed(
                "native array differs from its admitted schema or completed stream",
            ));
        }
        match &mut self.delivery {
            Delivery::Collect => {
                if array.len() > MAX_ROWS
                    || array.nbytes() > MAX_BYTES as u64
                    || self.array.is_some()
                {
                    return Err(failed(
                        "native collection exceeds its complete output bound",
                    ));
                }
                self.array = Some(array);
            }
            Delivery::Stream {
                batch_rows,
                cancellation,
                consume,
            } => {
                if array.len() <= *batch_rows && array.nbytes() <= MAX_BYTES as u64 {
                    cancellation.check()?;
                    consume(array)?;
                    cancellation.check()?;
                } else {
                    let mut start = 0;
                    while start < array.len() {
                        let mut count = (array.len() - start).min(*batch_rows);
                        let batch = loop {
                            cancellation.check()?;
                            let view = array.slice(start..start + count).map_err(vortex_error)?;
                            let batch = super::native_payload::detach(&view, context)?;
                            if batch.nbytes() <= MAX_BYTES as u64 || count == 1 {
                                // A complete large value is already native and
                                // credited. The terminal consumer admits its
                                // own representation; never truncate the value.
                                break batch;
                            }
                            count = count.div_ceil(2);
                        };
                        consume(batch)?;
                        cancellation.check()?;
                        start += count;
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn push_empty_native(
        &mut self,
        columns: &[String],
        context: &crate::resident_session::NativeExecutionContext<'_>,
    ) -> Result<()> {
        if Self::needs_native_schema(&self.fields) {
            let dtype = DType::struct_(self.fields.clone(), Nullability::NonNullable);
            let array = super::native_payload::empty_record(&dtype, context)?;
            self.push_native(array, context)
        } else {
            self.push_values(columns, 0, |_, _| {
                Err(failed("empty result requested a value"))
            })
        }
    }

    fn needs_native_schema(fields: &[(String, DType)]) -> bool {
        fields.iter().any(|(_, dtype)| {
            super::native_payload::is_nested(dtype)
                || matches!(
                    dtype,
                    DType::Binary(_) | DType::Decimal(..) | DType::Extension(_)
                )
        })
    }
}

fn validate_names(fields: &[(String, DType)]) -> Result<()> {
    if fields.is_empty() {
        return Err(failed("requires at least one output column"));
    }
    for (name, _) in fields {
        if name.is_empty() || name.len() > 256 {
            return Err(failed("invalid or duplicate output field name"));
        }
    }
    Ok(())
}

impl CompletedRows<'_> {
    pub(super) fn column_names(&self) -> Vec<String> {
        self.fields.iter().map(|(name, _)| name.clone()).collect()
    }

    pub(super) fn is_streaming(&self) -> bool {
        matches!(self.delivery, Delivery::Stream { .. })
    }

    pub(super) fn finish_values<'a>(
        &mut self,
        columns: &[String],
        rows: usize,
        value: impl FnMut(usize, usize) -> Result<super::result_batch::Value<'a>>,
    ) -> Result<()> {
        self.push_values(columns, rows, value)?;
        self.finished = true;
        Ok(())
    }

    pub(super) fn finish_stream(&mut self) -> Result<()> {
        if !self.is_streaming() || self.finished {
            return Err(failed("stream already finished or not admitted"));
        }
        self.finished = true;
        Ok(())
    }

    pub(super) fn push_values<'a>(
        &mut self,
        columns: &[String],
        rows: usize,
        mut value: impl FnMut(usize, usize) -> Result<super::result_batch::Value<'a>>,
    ) -> Result<()> {
        if (!self.is_streaming() && rows > MAX_ROWS)
            || self.finished
            || !columns.iter().eq(self.fields.iter().map(|(name, _)| name))
        {
            return Err(failed(
                "completed native rows or schema differ from admission",
            ));
        }
        let allocator = std::sync::Arc::new(crate::owned_buffers::ReservedHostAllocator::new(
            self.memory.clone(),
        )) as vortex::array::memory::HostAllocatorRef;
        match &mut self.delivery {
            Delivery::Collect => {
                self.array = Some(super::result_batch::build(
                    &self.fields,
                    rows,
                    MAX_BYTES,
                    &allocator,
                    &self.memory,
                    self.float_policy,
                    value,
                )?);
            }
            Delivery::Stream {
                batch_rows,
                cancellation,
                consume,
            } => {
                let mut start = 0;
                loop {
                    cancellation.check()?;
                    let mut count = (rows - start).min(*batch_rows);
                    while super::result_batch::buffer_bytes(
                        &self.fields,
                        count,
                        &mut |row, column| value(start + row, column),
                    )? > MAX_BYTES
                    {
                        if count <= 1 {
                            return Err(failed(
                                "one complete output row exceeds the native batch byte bound",
                            ));
                        }
                        count = count.div_ceil(2);
                    }
                    let array = super::result_batch::build(
                        &self.fields,
                        count,
                        MAX_BYTES,
                        &allocator,
                        &self.memory,
                        self.float_policy,
                        |row, column| value(start + row, column),
                    )?;
                    cancellation.check()?;
                    consume(array)?;
                    cancellation.check()?;
                    start += count;
                    if start == rows {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn admit_group_count(&self, limit: Option<usize>, groups: usize) -> Result<usize> {
        if self.is_streaming() {
            return Ok(limit.map_or(groups, |limit| groups.min(limit)));
        }
        if limit.is_none() && groups > MAX_ROWS {
            return Err(failed(
                "grouped output without a limit exceeds 65536 groups",
            ));
        }
        let rows = limit.map_or(groups, |limit| groups.min(limit));
        if rows > MAX_ROWS || self.fields.len().saturating_mul(rows).saturating_mul(32) > MAX_BYTES
        {
            return Err(failed("grouped output exceeds 8 MiB output admission"));
        }
        Ok(rows)
    }

    pub(super) fn has_utf8(&self) -> bool {
        self.fields
            .iter()
            .any(|(_, dtype)| matches!(dtype, DType::Utf8(_)))
    }

    /// Compact keys may store a nonnegative derived integer independently of
    /// its declared signedness. Preserve the already-bound output dtype.
    pub(super) fn integer_column_is_signed(&self, column: usize) -> Result<bool> {
        match self.fields.get(column).map(|(_, dtype)| dtype) {
            Some(DType::Primitive(ptype, _))
                if ptype.is_signed_int() || ptype.is_unsigned_int() =>
            {
                Ok(ptype.is_signed_int())
            }
            _ => Err(failed(
                "compact integer result requires a declared integer column",
            )),
        }
    }

    /// Admit and reserve the scalar-row bridge before its JSON/StatValue clones.
    /// The string bound is conservative across retained candidates, before HAVING
    /// and final selection. Native builders acquire their own overlapping lease.
    pub(super) fn reserve_finalization(
        &self,
        rows: usize,
        max_utf8_len: usize,
    ) -> Result<MemoryLease> {
        let utf8_fields = self
            .fields
            .iter()
            .filter(|(_, dtype)| matches!(dtype, DType::Utf8(_)))
            .count();
        let string_bytes = rows
            .saturating_mul(utf8_fields)
            .saturating_mul(max_utf8_len);
        let cells = rows.saturating_mul(self.fields.len());
        if rows > MAX_ROWS || cells.saturating_mul(32).saturating_add(string_bytes) > MAX_BYTES {
            return Err(failed(
                "completed values exceed 8 MiB output admission before finalization",
            ));
        }
        // Per cell: two scalar/map representations plus BTreeMap node slack.
        // Names may be 256 bytes and are copied into each result row. Per row:
        // vector/map headers and growth; strings allow overlapping value clones.
        let name_bytes: usize = self.fields.iter().map(|(name, _)| name.len()).sum();
        let bytes = cells
            .saturating_mul(256)
            .saturating_add(rows.saturating_mul(name_bytes).saturating_mul(2))
            .saturating_add(rows.saturating_mul(1024))
            .saturating_add(string_bytes.saturating_mul(4))
            .saturating_add(64 * 1024);
        self.memory
            .reserve(u64::try_from(bytes).map_err(vortex_error)?)
    }

    /// Candidate identities, order values and selected references remain live
    /// while batches are delivered. They are separate from payload buffers.
    pub(super) fn reserve_selection(
        &self,
        groups: usize,
        order_fields: usize,
        max_utf8_len: usize,
    ) -> Result<MemoryLease> {
        let per_group = 256_usize
            .checked_add(
                order_fields
                    .checked_mul(128_usize.saturating_add(max_utf8_len))
                    .ok_or_else(|| failed("selection reservation overflow"))?,
            )
            .ok_or_else(|| failed("selection reservation overflow"))?;
        let bytes = groups
            .checked_mul(per_group)
            .and_then(|n| n.checked_add(64 * 1024))
            .ok_or_else(|| failed("selection reservation overflow"))?;
        self.memory
            .reserve(u64::try_from(bytes).map_err(vortex_error)?)
    }

    pub(super) fn new(fields: Vec<(String, DType)>, memory: &LiveMemoryPool) -> Result<Self> {
        let mut ownership =
            crate::native_payload_schema::reserve_names(memory, fields.len(), |index| {
                fields[index].0.as_str()
            })?;
        validate_names(&fields)?;
        for (_, dtype) in &fields {
            if !matches!(
                dtype,
                DType::Bool(_)
                    | DType::Utf8(_)
                    | DType::Variant(_)
                    | DType::Primitive(
                        PType::I8
                            | PType::I16
                            | PType::I32
                            | PType::I64
                            | PType::U8
                            | PType::U16
                            | PType::U32
                            | PType::U64
                            | PType::F16
                            | PType::F32
                            | PType::F64,
                        _
                    )
            ) {
                return Err(failed("unsupported or duplicate output field"));
            }
        }
        ownership.resize(
            ownership
                .bytes()
                .checked_add(64 * 1024)
                .ok_or_else(|| failed("result metadata overflow"))?,
        )?;
        Ok(Self {
            fields,
            memory: memory.clone(),
            array: None,
            ownership,
            delivery: Delivery::Collect,
            finished: false,
            float_policy: shardloom_core::FloatPolicy::Strict,
        })
    }

    pub(super) fn into_array(self) -> Result<(ArrayRef, MemoryLease)> {
        Ok((
            self.array
                .ok_or_else(|| failed("result was not completed"))?,
            self.ownership,
        ))
    }
}

#[cfg(unix)]
/// Keep the producer's scan, policy and side effects with the artifact. The
/// format adapter owns the checksum and serialization evidence.
impl super::VortexLocalPrimitiveRowExportReport {
    pub(super) fn record_producer(&mut self, source: &super::VortexLocalPrimitiveExecutionReport) {
        self.rows_scanned = source.rows_scanned;
        self.arrays_read_count = source.arrays_read_count;
        self.max_chunk_rows = source.max_chunk_rows;
        self.source_order_limit_requested = source.source_order_limit_requested;
        self.evidence.upstream_scan_called |= source.upstream_scan_called;
        self.evidence.materialization_boundary_reported |= source.materialization_boundary_reported;
        self.evidence.pushdown = super::VortexLocalPrimitiveRowExportPushdownEvidence {
            filter_pushdown_applied: source.filter_pushdown_applied,
            projection_pushdown_applied: source.projection_pushdown_applied,
            source_order_limit_applied: source.source_order_limit_applied,
        };
        self.record_effects(&super::local_primitive_native_io_side_effect_report(
            source,
            &source.diagnostics,
        ));
    }

    /// Union the operator certificate with any effects of the writer itself.
    pub(super) fn record_effects(&mut self, source: &shardloom_core::NativeIoSideEffectReport) {
        let output = &mut self.evidence.side_effects;
        output.data_read |= source.data_read;
        output.data_decoded |= source.data_decoded;
        output.data_materialized |= source.data_materialized;
        output.row_read |= source.row_read;
        output.arrow_converted |= source.arrow_converted;
        output.object_store_io |= source.object_store_io;
        output.write_io |= source.write_io;
        output.spill_io_performed |= source.spill_io_performed;
        output.external_effects_executed |= source.external_effects_executed;
        output.fallback_attempted |= source.fallback_attempted;
        output.fallback_execution_allowed |= source.fallback_execution_allowed;
    }

    /// Owned results can transfer their state and policy without copying.
    #[cfg(feature = "vortex-write")]
    pub(super) fn with_producer(
        mut self,
        source: super::VortexLocalPrimitiveExecutionReport,
    ) -> Self {
        self.record_producer(&source);
        self.state_budget = source.state_budget;
        self.physical_policy = source.physical_policy;
        self
    }
}

#[cfg(all(test, feature = "vortex-write", unix))]
#[allow(clippy::too_many_arguments)]
pub(super) fn write_stream(
    plan: super::native_sink::NativeSinkPlan,
    request: &VortexQueryPrimitiveRequest,
    path: &std::path::Path,
    format: super::VortexLocalPrimitiveRowExportFormat,
    overwrite: bool,
    policy: super::VortexLocalPrimitiveExecutionPolicy,
    producer: &mut super::native_sink::ArrayProducer<'_>,
    cancellation: &CancellationToken,
) -> Result<super::VortexLocalPrimitiveRowExportReport> {
    stage_stream(
        plan,
        request,
        path,
        format,
        overwrite,
        policy,
        producer,
        cancellation,
        None,
    )?
    .publish()
}

#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
pub(super) fn stage_stream(
    plan: super::native_sink::NativeSinkPlan,
    request: &VortexQueryPrimitiveRequest,
    path: &std::path::Path,
    format: super::VortexLocalPrimitiveRowExportFormat,
    overwrite: bool,
    policy: super::VortexLocalPrimitiveExecutionPolicy,
    producer: &mut super::native_sink::ArrayProducer<'_>,
    cancellation: &CancellationToken,
    admitted: Option<&crate::resident_session::NativeExecutionContext<'_>>,
) -> Result<super::native_sink::PendingOutput<super::VortexLocalPrimitiveRowExportReport>> {
    prepare_stream(plan, request, format, policy, cancellation)?.stage(
        request,
        path,
        overwrite,
        policy,
        Some(producer),
        cancellation,
        admitted,
    )
}

/// Admit every adapter before consuming a single-use source or creating outputs.
#[cfg(unix)]
pub(super) enum PreparedStreamWriter {
    #[cfg(feature = "vortex-write")]
    Native(super::native_sink::NativeSinkPlan),
    Text(
        super::native_sink::NativeSinkPlan,
        super::VortexLocalPrimitiveRowExportFormat,
    ),
    #[cfg(feature = "universal-format-io")]
    Compatibility(super::columnar_compat_sink::PreparedCompatibilityExport),
}

#[cfg(unix)]
pub(super) fn prepare_stream(
    plan: super::native_sink::NativeSinkPlan,
    request: &VortexQueryPrimitiveRequest,
    format: super::VortexLocalPrimitiveRowExportFormat,
    policy: super::VortexLocalPrimitiveExecutionPolicy,
    cancellation: &CancellationToken,
) -> Result<PreparedStreamWriter> {
    cancellation.check()?;
    #[cfg(not(feature = "universal-format-io"))]
    let _ = (request, policy);
    #[cfg(feature = "vortex-write")]
    if format == super::VortexLocalPrimitiveRowExportFormat::Vortex {
        return Ok(PreparedStreamWriter::Native(plan));
    }
    if matches!(
        format,
        super::VortexLocalPrimitiveRowExportFormat::Json
            | super::VortexLocalPrimitiveRowExportFormat::Jsonl
            | super::VortexLocalPrimitiveRowExportFormat::Csv
    ) {
        super::native_text_sink::validate_schema(
            &plan.dtype,
            (plan.session.memory(), cancellation).into(),
        )?;
        return Ok(PreparedStreamWriter::Text(plan, format));
    }
    #[cfg(feature = "universal-format-io")]
    if format.is_compatibility_binary() {
        let limits = super::columnar_compat_sink::CompatibilityLimits::streaming(
            plan.row_count,
            cancellation,
        );
        let plan =
            super::columnar_compat_sink::prepare_plan(request, plan, format, policy, limits)?
                .ok_or_else(|| failed("result schema is outside compatibility output admission"))?;
        return Ok(PreparedStreamWriter::Compatibility(plan));
    }
    Err(failed("result stream format is not admitted"))
}

#[cfg(unix)]
impl PreparedStreamWriter {
    #[cfg(all(feature = "universal-format-io", feature = "vortex-write"))]
    pub(super) fn observations(&self) -> crate::writer_physical::Observation {
        match self {
            Self::Native(plan) => plan.observations(),
            Self::Compatibility(export) => export.observations(),
            Self::Text(..) => crate::writer_physical::Observation::None,
        }
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn bind_replay(
        &mut self,
        rows: u64,
        #[cfg(feature = "universal-format-io")] profile: Option<
            &std::sync::Arc<crate::writer_physical::ReplayProfile>,
        >,
    ) -> Result<()> {
        #[cfg(feature = "universal-format-io")]
        let request = self.observations();
        let plan = match self {
            Self::Native(plan) | Self::Text(plan, _) => plan,
            #[cfg(feature = "universal-format-io")]
            Self::Compatibility(export) => export.replay_plan(rows),
        };
        if rows > plan.row_count {
            return Err(failed("replay exceeded its admitted output extent"));
        }
        plan.row_count = rows.max(1);
        #[cfg(feature = "universal-format-io")]
        if request != crate::writer_physical::Observation::None {
            plan.replay_profile = profile.cloned();
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn stage(
        self,
        request: &VortexQueryPrimitiveRequest,
        path: &std::path::Path,
        overwrite: bool,
        policy: super::VortexLocalPrimitiveExecutionPolicy,
        producer: Option<&mut super::native_sink::ArrayProducer<'_>>,
        cancellation: &CancellationToken,
        admitted: Option<&crate::resident_session::NativeExecutionContext<'_>>,
    ) -> Result<super::native_sink::PendingOutput<super::VortexLocalPrimitiveRowExportReport>> {
        match self {
            #[cfg(feature = "vortex-write")]
            Self::Native(plan) => plan.stage(
                request,
                path,
                overwrite,
                policy,
                producer,
                cancellation,
                admitted,
            ),
            Self::Text(plan, format) => super::native_text_sink::stage(
                plan,
                request,
                path,
                format,
                overwrite,
                policy,
                producer,
                cancellation,
                admitted,
            ),
            #[cfg(feature = "universal-format-io")]
            Self::Compatibility(plan) => {
                plan.stage(path, overwrite, producer, cancellation, admitted)
            }
        }
    }
}

#[cfg(all(feature = "vortex-write", unix))]
pub(super) fn write(
    result: crate::resident_session::OwnedVortexResultBatch,
    request: &VortexQueryPrimitiveRequest,
    path: &std::path::Path,
    format: super::VortexLocalPrimitiveRowExportFormat,
    overwrite: bool,
    policy: super::VortexLocalPrimitiveExecutionPolicy,
) -> Result<super::VortexLocalPrimitiveRowExportReport> {
    write_completed_controlled(
        result,
        request,
        path,
        format,
        overwrite,
        policy,
        &CancellationToken::default(),
    )
}

#[cfg(all(feature = "vortex-write", unix))]
pub(crate) fn write_completed_controlled(
    result: crate::resident_session::OwnedVortexResultBatch,
    request: &VortexQueryPrimitiveRequest,
    path: &std::path::Path,
    format: super::VortexLocalPrimitiveRowExportFormat,
    overwrite: bool,
    policy: super::VortexLocalPrimitiveExecutionPolicy,
    cancellation: &CancellationToken,
) -> Result<super::VortexLocalPrimitiveRowExportReport> {
    stage_completed(
        result,
        request,
        path,
        format,
        overwrite,
        policy,
        cancellation,
    )?
    .publish()
}

/// Completed values and streams use one adapter selection and publication owner.
#[cfg(all(feature = "vortex-write", unix))]
pub(super) fn stage_completed(
    result: crate::resident_session::OwnedVortexResultBatch,
    request: &VortexQueryPrimitiveRequest,
    path: &std::path::Path,
    format: super::VortexLocalPrimitiveRowExportFormat,
    overwrite: bool,
    policy: super::VortexLocalPrimitiveExecutionPolicy,
    cancellation: &CancellationToken,
) -> Result<super::native_sink::PendingOutput<super::VortexLocalPrimitiveRowExportReport>> {
    let plan = super::native_sink::NativeSinkPlan::completed(result)?;
    prepare_stream(plan, request, format, policy, cancellation)?.stage(
        request,
        path,
        overwrite,
        policy,
        None,
        cancellation,
        None,
    )
}

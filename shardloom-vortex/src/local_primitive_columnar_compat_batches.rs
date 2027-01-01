//! Width-aware conversion and pre-admitted file-unit accumulation.

use super::*;
use crate::resident_session::NativeExecutionContext;
use shardloom_exec::live_memory::MemoryLease;
use vortex::array::dtype::PType;
use vortex::arrow::ExecuteArrowExt as _;

fn orc_encoder_overhead(dtype: &DType) -> Result<u64> {
    // The pinned provider reserves 512 literals per variable integer-RLE run.
    // A node also needs its encoder object, presence/byte staging and pointers.
    // Timestamp columns own two integer encoders; list containers own lengths;
    // structs own only presence and children. Growing payload is charged by
    // the separate eight-times converted-input envelope. Provider memory_size
    // omits pending integer literals, so do not substitute that observation.
    let mut total = 0_u64;
    let mut stack = vec![dtype.clone()];
    while let Some(current) = stack.pop() {
        let base = match &current {
            DType::Struct(fields, _) => {
                stack.extend(fields.fields());
                1024
            }
            DType::List(child, _) | DType::FixedSizeList(child, _, _) => {
                stack.push(child.as_ref().clone());
                5120
            }
            DType::Bool(_) | DType::Primitive(PType::F32 | PType::F64 | PType::I8, _) => 1024,
            DType::Extension(_) => 9216,
            _ => 5120,
        };
        total = total
            .checked_add(base)
            .ok_or_else(|| error("ORC encoder admission overflow"))?;
    }
    Ok(total)
}

impl PreparedCompatibilityExport {
    pub(super) fn writer_overhead(&self) -> Result<u64> {
        let field_bytes = match self.format {
            // Page targets require the translated schema. Pending::prepare
            // admits them before requesting any producer input.
            VortexLocalPrimitiveRowExportFormat::Parquet => 0,
            VortexLocalPrimitiveRowExportFormat::Orc => orc_encoder_overhead(&self.plan.dtype)?,
            _ => usize_to_u64(self.schema_fields)?
                .checked_mul(4096)
                .ok_or_else(|| error("writer overhead admission overflow"))?,
        };
        field_bytes
            .checked_add(64 * 1024)
            .ok_or_else(|| error("writer overhead admission overflow"))
    }

    pub(super) fn footer_metadata(
        &self,
        writer: &Writer<'_>,
        batches: u64,
        rows: usize,
    ) -> Result<u64> {
        let units = writer.pending_units(batches, rows)?;
        if let CodecWriter::Parquet { leaves, .. } = &writer.codec {
            // The pinned writer shares one SchemaDescPtr and ColumnDescPtrs.
            // Pending::prepare already charged the translated schema. Each row
            // group retains one chunk per physical leaf and borrows its path.
            return CompatibilityLimits::metadata_for_batches(*leaves, units);
        }
        let base = CompatibilityLimits::metadata_for_batches(self.schema_fields, units)?;
        // Names and nested paths are resource-admitted, not capped at 256 bytes.
        // Retained file-unit descriptors can repeat those paths.
        let schema = self.schema_metadata.bytes();
        base.checked_add(
            schema
                .checked_mul(usize_to_u64(units)?)
                .ok_or_else(|| error("footer schema admission overflow"))?,
        )
        .ok_or_else(|| error("footer schema admission overflow"))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn write_native_batch(
        &self,
        array: Option<&ArrayRef>,
        execution: &NativeExecutionContext<'_>,
        ctx: &mut ExecutionCtx,
        writer: &mut Writer<'_>,
        work: &mut CompatibilityWork,
        owner: &mut MemoryLease,
        metadata: &mut u64,
        rows: &mut u64,
        after_batch: &mut impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        let mut limits = self.limits.clone();
        if limits.streaming {
            // First measure the native expansion. Arrow allocation is admitted
            // only after selecting a fitting slice below. Native decoding still
            // uses the same allocator, validation and cancellation contract.
            limits.arrow_batch_bytes = u64::MAX;
        }
        let current = if let Some(array) = array {
            if array.is_empty() {
                return Ok(());
            }
            // Preserve the original field-major validation window before changing
            // physical conversion geometry. Its metadata and native arrays remain
            // owned until every selected part has completed its writer operation.
            let metadata_owner = execution
                .memory()
                .reserve(sizing::canonical_metadata(&self.plan.dtype, execution)?)?;
            let (validated, validated_bytes) =
                admitted_canonical(array, &self.plan.dtype, ctx, &limits, execution.memory())?;
            if writer.defer_prefix(self, &validated, validated_bytes, execution)? {
                return Ok(());
            }
            Some((validated, validated_bytes, metadata_owner))
        } else {
            None
        };
        let first = current.as_ref().map(|(array, bytes, _)| (array, *bytes));
        if let Some(mut held) = writer.bind(self, first, owner, work)? {
            for prior in held.values.drain(..) {
                self.write_validated(
                    &prior.array,
                    prior.bytes,
                    &limits,
                    execution,
                    ctx,
                    writer,
                    work,
                    owner,
                    metadata,
                    rows,
                    after_batch,
                )?;
            }
        }
        if let Some((array, bytes, _metadata_owner)) = current {
            self.write_validated(
                &array,
                bytes,
                &limits,
                execution,
                ctx,
                writer,
                work,
                owner,
                metadata,
                rows,
                after_batch,
            )?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn write_validated(
        &self,
        validated: &ArrayRef,
        validated_bytes: u64,
        limits: &CompatibilityLimits,
        execution: &NativeExecutionContext<'_>,
        ctx: &mut ExecutionCtx,
        writer: &mut Writer<'_>,
        work: &mut CompatibilityWork,
        owner: &mut MemoryLease,
        metadata: &mut u64,
        rows: &mut u64,
        after_batch: &mut impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        let nested_values = validated
            .dtype()
            .as_struct_fields_opt()
            .is_some_and(|fields| {
                fields
                    .fields()
                    .any(|dtype| super::super::native_payload::is_nested(&dtype))
            });
        let window = sizing::ConversionWindow::new(self, writer, validated.len(), execution)?;
        let mut width = validated_bytes.div_ceil(validated.len() as u64).max(1);
        let mut start = 0;
        while start < validated.len() {
            self.limits.check()?;
            execution.check_cancelled()?;
            let maximum = self.limits.batch_rows.min(validated.len() - start);
            let mut selected = if self.limits.streaming {
                Some(window.select(writer, work, owner.bytes(), maximum, width, execution)?)
            } else {
                None
            };
            let mut count = selected.map_or(Ok(maximum), |shape| {
                usize::try_from(shape.units()).map_err(vortex_error)
            })?;
            loop {
                self.limits.check()?;
                let (canonical, expanded, subset_metadata) = if count == validated.len() {
                    (validated.clone(), validated_bytes, None)
                } else {
                    let metadata =
                        crate::native_payload_schema::reserve_schema(&self.plan.dtype, execution)?;
                    let subset = validated
                        .slice(start..start + count)
                        .map_err(vortex_error)?;
                    // List views can retain the entire producer child domain.
                    // Compact selected values before Arrow conversion, without
                    // changing logical types, validity or lazy value policy.
                    let subset = if nested_values {
                        super::super::native_payload::detach_with_policy(
                            &subset,
                            super::super::native_payload::CopyPolicy::PreserveUnobserved,
                            execution,
                        )?
                    } else {
                        subset
                    };
                    let (canonical, expanded) = admitted_canonical(
                        &subset,
                        &self.plan.dtype,
                        ctx,
                        limits,
                        execution.memory(),
                    )?;
                    (canonical, expanded, Some(metadata))
                };
                if self.limits.streaming && expanded > self.limits.arrow_batch_bytes && count > 1 {
                    width = width.max(expanded.div_ceil(count as u64));
                    // The measured pre-write failure narrows the next finite
                    // candidate set. No write or callback has occurred.
                    drop((canonical, subset_metadata));
                    let shape = window.select(
                        writer,
                        work,
                        owner.bytes(),
                        count.div_ceil(2),
                        width,
                        execution,
                    )?;
                    count = usize::try_from(shape.units()).map_err(vortex_error)?;
                    selected = Some(shape);
                    add(&mut work.conversion_splits, 1)?;
                    continue;
                }
                let arrow_bound = if self.limits.streaming {
                    expanded.max(self.limits.arrow_batch_bytes)
                } else {
                    self.limits.arrow_batch_bytes
                };
                let view_target = if self.format == VortexLocalPrimitiveRowExportFormat::Parquet {
                    nested::immediate_parquet_target(
                        &canonical,
                        &self.schema,
                        expanded,
                        arrow_bound,
                    )?
                } else {
                    None
                };
                let conversion_bytes = view_target.as_ref().map_or(expanded, |(_, bytes)| *bytes);
                if writer.buffered_input_bytes > 0
                    && writer.buffered_input_bytes.saturating_add(conversion_bytes)
                        > writer.target_bytes
                {
                    writer.flush(work, false)?;
                }
                if self.limits.streaming {
                    *metadata = self.footer_metadata(writer, work.arrow_batches, count)?;
                }
                let snapshot = execution.memory().snapshot();
                let capacity = snapshot
                    .limit_bytes
                    .saturating_sub(snapshot.reserved_bytes)
                    .saturating_add(owner.bytes());
                let mut admitted =
                    window.required(writer.buffered_input_bytes, conversion_bytes, *metadata)?;
                if admitted > capacity && writer.buffered_input_bytes > 0 {
                    writer.flush(work, true)?;
                    if self.limits.streaming {
                        *metadata = self.footer_metadata(writer, work.arrow_batches, count)?;
                    }
                    admitted = window.required(0, conversion_bytes, *metadata)?;
                }
                if self.limits.streaming && admitted > capacity && count > 1 {
                    width = width.max(conversion_bytes.div_ceil(count as u64));
                    drop((canonical, view_target, subset_metadata));
                    let shape = window.select(
                        writer,
                        work,
                        owner.bytes(),
                        count.div_ceil(2),
                        width,
                        execution,
                    )?;
                    count = usize::try_from(shape.units()).map_err(vortex_error)?;
                    selected = Some(shape);
                    add(&mut work.conversion_splits, 1)?;
                    continue;
                }
                if work.arrow_batches >= usize_to_u64(self.limits.batches)? {
                    return Err(error("writer batch count exceeds admission"));
                }
                // One large value takes one fully admitted conversion. A real
                // grant/format failure propagates; no truncated value or second
                // execution route is substituted.
                if admitted > owner.bytes() {
                    owner.resize(admitted)?;
                }
                work.writer_reserved_bytes = work.writer_reserved_bytes.max(owner.bytes());
                let batch_schema = view_target
                    .as_ref()
                    .map_or(&self.schema, |(schema, _)| schema);
                let target = Field::new("", DataType::Struct(batch_schema.fields().clone()), false);
                let export_options =
                    ArrowExportOptions::default().with(CompactBuffers(view_target.is_none()));
                let arrow = canonical
                    .execute_arrow_with_options(Some(&target), &export_options, ctx)
                    .map_err(vortex_error)?;
                let structure = arrow
                    .as_any()
                    .downcast_ref::<ArrowStructArray>()
                    .ok_or_else(|| error("Arrow provider did not return the admitted struct"))?;
                let batch =
                    RecordBatch::try_new(Arc::clone(batch_schema), structure.columns().to_vec())
                        .map_err(vortex_error)?;
                if batch.num_rows() != count {
                    return Err(error("Arrow provider changed row count"));
                }
                let actual = usize_to_u64(batch.get_array_memory_size())?;
                if actual > arrow_bound.max(conversion_bytes) {
                    return Err(error("Arrow retained buffers exceed batch admission"));
                }
                add(&mut work.admitted_arrow_expansion_bytes, expanded)?;
                work.max_arrow_batch_bytes = work.max_arrow_batch_bytes.max(actual);
                if count == 1 && actual > self.limits.arrow_batch_bytes {
                    add(&mut work.large_value_batches, 1)?;
                }
                writer.write(&batch, conversion_bytes, work)?;
                if let Some(shape) = selected {
                    writer.sizing.complete(shape, None);
                    execution.record_adaptive_work(
                        crate::native_work_sizing::Owner::CompatibilityWriter,
                        shape,
                    );
                }
                add(&mut work.arrow_batches, 1)?;
                add(rows, usize_to_u64(count)?)?;
                after_batch(*rows)?;
                start += count;
                width = width.max(conversion_bytes.div_ceil(count as u64));
                break;
            }
        }
        Ok(())
    }
}

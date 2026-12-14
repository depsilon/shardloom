//! Two-stage key-first Parquet filtering for runtime join filters.
//!
//! Stage 1 decodes only key/filter columns for a row group, validates their
//! native intake, and evaluates runtime key predicates plus Bloom filters.
//! Zero-survivor row groups skip payload column chunks completely; positive
//! survivors use `RowSelection` on infallible payload-only columns and compose
//! filtered native keys with surviving payload batches under ordinary credit.

#[path = "early_filter_keys.rs"]
mod keys;
use keys::KeyBatch;
pub(super) use keys::StagedKeyStream;

use super::{
    ColumnarReader, NativeExecutionContext, PreparedColumnarSource, ResidentMemorySource,
    ResidentVortexSession, Result, SourceFilterSatisfaction, SourceGroup, failed,
    parquet_decoder::{Decoder, Read},
    predicate_columns,
    source::PhysicalParquetFile,
};
use crate::{
    local_primitives::{
        native_capacity::ReservedVec,
        native_relational_batch::{index_array, take_column},
        native_relational_probe_filter::{ProbeRuntimeFilter, ProbeSelection, apply_bloom_mask},
        predicate_to_vortex_expr,
    },
    query_primitive::VortexQueryPrimitiveKind,
    vortex_ingest::arrow_ownership::ArrowOwnershipPolicy,
};
use arrow_schema::DataType;
use shardloom_core::{FloatPolicy, PredicateExpr};
use std::{collections::BTreeSet, ops::Range};
use vortex::{
    array::{
        ArrayRef, VortexSessionExecute as _,
        arrays::{Struct, struct_::StructArrayExt as _},
        dtype::{DType, Nullability, PType},
    },
    mask::{AllOr, Mask},
};

enum ColumnSlot {
    Key(usize),
    Payload(usize),
    PartitionValue(Option<String>),
    MissingNull(DType),
}

pub(super) struct EarlyFilterPlan {
    key_indices: Vec<usize>,
    payload_indices: Vec<usize>,
    retained_keys: Vec<usize>,
    slots: Vec<ColumnSlot>,
    projected_names: Vec<String>,
    mandatory_predicate_evaluated: bool,
}

pub(super) struct Stage1Result {
    pub(super) payload_indices: Vec<usize>,
    pub(super) survivors: u64,
    pub(super) surviving_ranges: super::GroupRanges,
    pub(super) staged: StagedKeyStream,
}

fn is_infallible_arrow_key(field: &arrow_schema::Field) -> bool {
    field.metadata().is_empty()
        && matches!(
            field.data_type(),
            DataType::Boolean
                | DataType::Int8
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
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
        )
        || (field.metadata().is_empty()
            && matches!(
                field.data_type(),
                DataType::Dictionary(key, val)
                    if matches!(key.as_ref(), DataType::Int32)
                        && matches!(val.as_ref(), DataType::Utf8 | DataType::LargeUtf8)
            ))
}

fn is_infallible_payload_field(field: &arrow_schema::Field, float_policy: FloatPolicy) -> bool {
    if !field.metadata().is_empty()
        || !crate::native_payload_schema::arrow_field_metadata_admitted(field)
    {
        return false;
    }
    match field.data_type() {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => true,
        DataType::Dictionary(key, val)
            if matches!(key.as_ref(), DataType::Int32)
                && matches!(val.as_ref(), DataType::Utf8 | DataType::LargeUtf8) =>
        {
            true
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            float_policy == FloatPolicy::Extended
        }
        _ => false,
    }
}

fn missing_null_vortex_dtype(dtype: &DataType) -> Option<DType> {
    let n = Nullability::Nullable;
    Some(match dtype {
        DataType::Boolean => DType::Bool(n),
        DataType::Int8 => DType::Primitive(PType::I8, n),
        DataType::Int16 => DType::Primitive(PType::I16, n),
        DataType::Int32 => DType::Primitive(PType::I32, n),
        DataType::Int64 => DType::Primitive(PType::I64, n),
        DataType::UInt8 => DType::Primitive(PType::U8, n),
        DataType::UInt16 => DType::Primitive(PType::U16, n),
        DataType::UInt32 => DType::Primitive(PType::U32, n),
        DataType::UInt64 => DType::Primitive(PType::U64, n),
        DataType::Float16 => DType::Primitive(PType::F16, n),
        DataType::Float32 => DType::Primitive(PType::F32, n),
        DataType::Float64 => DType::Primitive(PType::F64, n),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DType::Utf8(n),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => DType::Binary(n),
        _ => return None,
    })
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn plan(
    prepared: &PreparedColumnarSource,
    file: PhysicalParquetFile<'_>,
    group_rows: u64,
    mandatory_predicate: Option<(&PredicateExpr, bool)>,
    runtime_predicate: Option<&PredicateExpr>,
    probe_filters: &[ProbeRuntimeFilter],
    residual_present: bool,
    float_policy: FloatPolicy,
) -> Option<EarlyFilterPlan> {
    enum RawSlot {
        KeyPhys(usize),
        PayloadPhys(usize),
        PartitionValue(Option<String>),
        MissingNull(DType),
    }

    if !prepared.is_parquet()
        || prepared.max_rows.is_some()
        || (mandatory_predicate.is_none()
            && runtime_predicate.is_none()
            && probe_filters.is_empty())
        || (probe_filters.is_empty() && group_rows < 4_096)
    {
        return None;
    }
    let mut key_names = BTreeSet::new();
    if let Some((predicate, _)) = mandatory_predicate {
        predicate_columns(predicate, &mut key_names);
    }
    if let Some(predicate) = runtime_predicate {
        predicate_columns(predicate, &mut key_names);
    }
    for filter in probe_filters {
        if filter.probe_columns.is_empty() {
            return None;
        }
        if filter.empty_build && residual_present {
            return None;
        }
        for column in &filter.probe_columns {
            key_names.insert(column.as_str());
        }
    }
    if key_names.is_empty() {
        return None;
    }
    let logical_schema = prepared.source.schema();
    let physical_schema = file.metadata.schema();
    let decode_schema = file.encoded_metadata.unwrap_or(file.metadata).schema();

    // Wrapped collections can evaluate predicates over virtual/missing columns;
    // require every active Stage-1 key column to exist physically with matching
    // logical type/nullability on this file.
    let mut key_phys_set = BTreeSet::new();
    for name in &key_names {
        let Ok(logical_field) = logical_schema.field_with_name(name) else {
            return None;
        };
        let Ok(phys_idx) = physical_schema.index_of(name) else {
            return None;
        };
        let physical_field = physical_schema.field(phys_idx);
        let decode_field = decode_schema.field(phys_idx);
        if physical_field.data_type() != logical_field.data_type()
            || physical_field.is_nullable() != logical_field.is_nullable()
            || !is_infallible_arrow_key(physical_field)
            || !is_infallible_arrow_key(decode_field)
        {
            return None;
        }
        key_phys_set.insert(phys_idx);
    }

    let mut payload_phys_set = BTreeSet::new();
    let mut raw_slots = Vec::with_capacity(prepared.projection.len());
    let mut projected_names = Vec::with_capacity(prepared.projection.len());
    let mut key_name_set = BTreeSet::new();

    for &col_idx in &prepared.projection {
        let logical_field = logical_schema.field(col_idx);
        let name = logical_field.name();
        if key_names.contains(name.as_str()) {
            let phys_idx = physical_schema.index_of(name).ok()?;
            raw_slots.push(RawSlot::KeyPhys(phys_idx));
            key_name_set.insert(name.as_str());
        } else if let Ok(phys_idx) = physical_schema.index_of(name) {
            let physical_field = physical_schema.field(phys_idx);
            let decode_field = decode_schema.field(phys_idx);
            if physical_field.data_type() != logical_field.data_type()
                || physical_field.is_nullable() != logical_field.is_nullable()
                || !is_infallible_payload_field(physical_field, float_policy)
                || !is_infallible_payload_field(decode_field, float_policy)
            {
                return None;
            }
            payload_phys_set.insert(phys_idx);
            raw_slots.push(RawSlot::PayloadPhys(phys_idx));
        } else if let Some((_, value)) = file.partitions.iter().find(|(part, _)| part == name) {
            raw_slots.push(RawSlot::PartitionValue(value.clone()));
        } else {
            if !logical_field.is_nullable() {
                return None;
            }
            let null_dtype = missing_null_vortex_dtype(logical_field.data_type())?;
            raw_slots.push(RawSlot::MissingNull(null_dtype));
        }
        projected_names.push(name.clone());
    }

    let key_indices: Vec<usize> = key_phys_set.into_iter().collect();
    let payload_indices: Vec<usize> = payload_phys_set.into_iter().collect();
    if key_indices.is_empty() || payload_indices.is_empty() {
        return None;
    }
    // Runtime predicates can use a key which no consumer returns.
    let mut retained_keys = Vec::with_capacity(key_name_set.len());
    let slots = raw_slots
        .into_iter()
        .map(|slot| match slot {
            RawSlot::KeyPhys(phys_idx) => {
                let position = retained_keys.len();
                retained_keys.push(
                    key_indices
                        .binary_search(&phys_idx)
                        .expect("key phys_idx must exist"),
                );
                ColumnSlot::Key(position)
            }
            RawSlot::PayloadPhys(phys_idx) => ColumnSlot::Payload(
                payload_indices
                    .binary_search(&phys_idx)
                    .expect("payload phys_idx must exist"),
            ),
            RawSlot::PartitionValue(value) => ColumnSlot::PartitionValue(value),
            RawSlot::MissingNull(dtype) => ColumnSlot::MissingNull(dtype),
        })
        .collect();
    let mandatory_predicate_evaluated = mandatory_predicate.is_some_and(|(pred, complete)| {
        let mut referenced = BTreeSet::new();
        predicate_columns(pred, &mut referenced);
        complete && referenced.iter().all(|col| key_name_set.contains(col))
    });
    for filter in probe_filters {
        if !filter
            .probe_columns
            .iter()
            .all(|col| key_name_set.contains(col.as_str()))
        {
            return None;
        }
    }
    Some(EarlyFilterPlan {
        key_indices,
        payload_indices,
        retained_keys,
        slots,
        projected_names,
        mandatory_predicate_evaluated,
    })
}

fn bind_filter(
    predicate: Option<&PredicateExpr>,
    dtype: &DType,
) -> Result<Option<vortex::expr::BoundExpression>> {
    predicate
        .map(|p| {
            predicate_to_vortex_expr(p, dtype, VortexQueryPrimitiveKind::FilterAndProject)?
                .bind(dtype)
                .and_then(|bound| bound.optimize_recursive())
                .map_err(failed)
        })
        .transpose()
}

pub(super) fn run_stage1(
    reader: &mut ColumnarReader,
    plan: EarlyFilterPlan,
    source_group: SourceGroup,
    session: &ResidentVortexSession,
    context: &NativeExecutionContext<'_>,
) -> Result<Stage1Result> {
    let mut key_reader =
        Decoder::open(reader, source_group, Read::Keys(&plan.key_indices), context)?;

    let mut predicates = None;
    let allocator = session.native_allocator();
    let mut exec_ctx = context.native_session().create_execution_ctx();
    let mut survivors = 0_u64;
    let mut surviving_ranges = ReservedVec::<Range<usize>>::new(context.memory())?;
    let mut retained = ReservedVec::new(context.memory())?;
    let mut all_filters_satisfied = true;

    while let Some((key_batch, first_row, _)) = key_reader.next(&mut reader.key_sizing, context)? {
        let batch_first = first_row
            .checked_sub(source_group.first_row)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| failed("invalid stage 1 source coordinate"))?;
        let n = key_batch.num_rows();
        if n == 0 {
            continue;
        }
        let key_source = ResidentMemorySource::from_local_arrow_with_ownership(
            session,
            key_batch,
            context,
            ArrowOwnershipPolicy::ControlledParquet,
        )?;
        let key_array = key_source.batch_array(context)?;

        // Bind every obligation before deciding whether the first mask
        // already disproves the entire batch.
        let bound = match &predicates {
            Some(bound) => bound,
            None => predicates.insert([
                bind_filter(
                    reader.mandatory_predicate.as_ref().map(|(p, _)| p),
                    key_array.dtype(),
                )?,
                bind_filter(reader.runtime_predicate.as_ref(), key_array.dtype())?,
            ]),
        };
        let mut pred_mask: Option<Mask> = None;
        for filter in bound.iter().flatten() {
            if pred_mask.as_ref().is_some_and(Mask::all_false) {
                break;
            }
            pred_mask = Some(crate::native_mask::bound_predicate(
                key_array,
                filter,
                pred_mask.as_ref(),
                &mut exec_ctx,
                &allocator,
                failed,
            )?);
        }

        let selection = apply_bloom_mask(key_array, &reader.probe_filters, pred_mask, context)?;
        all_filters_satisfied &= matches!(selection, ProbeSelection::Complete(_));
        let selected = selection.into_mask();
        let count = selected.true_count();
        if selected.len() != n {
            return Err(failed("Stage 1 selection changed the key batch extent"));
        }
        if count != 0 {
            let columns = retain_keys(
                key_array,
                &selected,
                &plan.retained_keys,
                batch_first,
                &mut surviving_ranges,
                context,
            )?;
            let metadata_bytes = if columns.values.is_empty() {
                0
            } else {
                key_source.columnar_metadata_bytes()
            };
            retained.push(KeyBatch {
                rows: count,
                columns,
                metadata_bytes,
            })?;
            survivors = survivors
                .checked_add(count as u64)
                .ok_or_else(|| failed("Stage 1 survivor count overflow"))?;
        }
    }
    let staged = StagedKeyStream::new(
        retained,
        plan.slots,
        plan.projected_names,
        SourceFilterSatisfaction {
            mandatory_predicate_satisfied: plan.mandatory_predicate_evaluated,
            probe_filters_satisfied: all_filters_satisfied,
        },
    );

    let (ranges, lease) = surviving_ranges.into_parts();
    Ok(Stage1Result {
        payload_indices: plan.payload_indices,
        survivors,
        surviving_ranges: super::GroupRanges::new(ranges, lease),
        staged,
    })
}

fn retain_keys(
    array: &ArrayRef,
    selected: &Mask,
    keys: &[usize],
    batch_first: usize,
    surviving_ranges: &mut ReservedVec<Range<usize>>,
    context: &NativeExecutionContext<'_>,
) -> Result<ReservedVec<ArrayRef>> {
    let key_struct = array
        .as_opt::<Struct>()
        .ok_or_else(|| failed("Stage 1 key batch is not a native struct array"))?;
    let n = array.len();
    let count = selected.true_count();
    let end = batch_first
        .checked_add(n)
        .ok_or_else(|| failed("Stage 1 batch row offset overflow"))?;
    let mut filtered_cols = ReservedVec::new(context.memory())?;
    filtered_cols.reserve(keys.len())?;
    let mut append = |range: Range<usize>| -> Result<()> {
        if let Some(last) = surviving_ranges.values.last_mut()
            && last.end == range.start
        {
            last.end = range.end;
        } else {
            surviving_ranges.push(range)?;
        }
        Ok(())
    };
    // Record original row-group offsets even across key batches.
    // Only a disjoint mask needs a gather, built directly from bits.
    if let AllOr::Some(bits) = selected.bit_buffer() {
        let mut contiguous = None;
        for (index, (start, stop)) in bits.set_slices().enumerate() {
            if index.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            append(batch_first + start..batch_first + stop)?;
            if stop - start == count {
                contiguous = Some(start..stop);
            }
        }
        if let Some(range) = contiguous {
            for &k in keys {
                filtered_cols.push(
                    key_struct
                        .unmasked_field(k)
                        .slice(range.clone())
                        .map_err(failed)?,
                )?;
            }
        } else if !keys.is_empty() {
            let mut positions = bits.set_indices();
            let indices = index_array(count, false, context, |row| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                positions
                    .next()
                    .map(Some)
                    .ok_or_else(|| failed("Stage 1 mask ended early"))
            })?;
            for &k in keys {
                let col = key_struct.unmasked_field(k);
                filtered_cols.push(take_column(col, &indices, col.dtype(), context)?)?;
            }
        }
    } else {
        append(batch_first..end)?;
        for &k in keys {
            filtered_cols.push(key_struct.unmasked_field(k).clone())?;
        }
    }
    Ok(filtered_cols)
}

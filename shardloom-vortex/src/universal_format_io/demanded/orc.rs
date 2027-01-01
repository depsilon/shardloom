//! Held ORC metadata supplies exact totals and conservative early stripe exclusion.
//! ORC remains a codec: residual evaluation belongs to native operators.

use super::{OwnedLocalRead, Result, failed};
use crate::native_work_sizing::ReaderCost;
use arrow_schema::{DataType, Schema};
use orc_rust::{
    reader::metadata::FileMetadata,
    statistics::{ColumnStatistics, TypeStatistics},
};
use shardloom_core::{SegmentStats, ShardLoomError, StatValue, StatisticsExactness};
use shardloom_exec::{
    compute_pool::CancellationToken,
    live_memory::{LiveMemoryPool, MemoryLease},
};
use std::sync::Arc;

#[cfg(test)]
#[path = "orc_statistics_tests.rs"]
mod tests;

pub(super) fn admit(
    mut input: OwnedLocalRead,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<(Arc<FileMetadata>, MemoryLease)> {
    let mut credit = memory.reserve(0)?;
    let metadata = orc_rust::reader::metadata::read_metadata_with_memory(
        &mut input,
        &mut |bytes| {
            cancellation.check().map_err(std::io::Error::other)?;
            credit.resize(bytes).map_err(std::io::Error::other)
        },
        super::generic::decoder::orc_memory(memory, cancellation),
    )
    .map_err(source_error)?;
    cancellation.check()?;
    Ok((Arc::new(metadata), credit))
}

fn source_error(error: orc_rust::error::OrcError) -> ShardLoomError {
    super::generic::decoder::source_error(error.into())
}

/// Both pricing and opening use the same physical root projection.
pub(super) fn projection(
    file: &FileMetadata,
    schema: &Schema,
    columns: &[usize],
) -> orc_rust::projection::ProjectionMask {
    let names = columns
        .iter()
        .map(|&i| schema.field(i).name())
        .collect::<Vec<_>>();
    orc_rust::projection::ProjectionMask::named_roots(file.root_data_type(), &names)
}

/// A stripe total proves neither a projected cost nor permissions to skip
/// validation. Only aligned, optional integer roots can use this operation.
pub(super) fn can_price(prepared: &super::PreparedColumnarSource) -> bool {
    let source = &prepared.source;
    prepared.evidence().unrestricted()
        && prepared.projection.iter().all(|&i| {
            let field = source.schema.field(i);
            field.is_nullable()
                && field.metadata().is_empty()
                && matches!(
                    field.data_type(),
                    DataType::Int16 | DataType::Int32 | DataType::Int64
                )
        })
        && source.files.iter().enumerate().all(|(index, file)| {
            file.orc.is_some() && super::batch_work::fixed_projection(prepared, index).is_some()
        })
}

/// The existing demand lease covers the physical root masks and ordinal
/// scratch. Footer input, parsed storage and decompression have their own
/// provider leases. Count actual I/O even if a later optional lease declines.
pub(super) fn price(
    prepared: &super::PreparedColumnarSource,
    keys: &[usize],
    context: &super::NativeExecutionContext<'_>,
    mut group_cost: impl FnMut(u64, u64, u64) -> Result<()>,
    directory_bytes: &mut u64,
) -> Result<()> {
    let source = &prepared.source;
    source.validate_generation_controlled(context.cancellation())?;
    let metrics = Arc::new(super::LocalReadMetrics::default());
    let memory = super::generic::decoder::orc_memory(context.memory(), context.cancellation());
    let mut payload = Vec::new();
    payload
        .try_reserve_exact(prepared.projection.len())
        .map_err(failed)?;
    payload.extend(
        prepared
            .projection
            .iter()
            .copied()
            .filter(|index| !keys.contains(index)),
    );
    for groups in prepared.row_groups.chunk_by(|a, b| a.file == b.file) {
        let file = &source.files[groups[0].file];
        let metadata = file
            .orc
            .as_ref()
            .ok_or_else(|| failed("ORC pricing lost its metadata"))?;
        let mut input =
            context.local_source_reader(Arc::clone(&file.identity), Arc::clone(&metrics))?;
        let masks = [keys, &payload, &prepared.projection]
            .map(|indices| projection(metadata, &file.schema, indices));
        for group in groups {
            context.check_cancelled()?;
            let stripe = metadata
                .stripe_metadatas()
                .get(group.index)
                .filter(|stripe| stripe.number_of_rows() == group.rows)
                .ok_or_else(|| failed("ORC stripe changed its bound extent"))?;
            let prices = stripe.projected_read_bytes(&mut input, metadata, &masks, &memory);
            *directory_bytes = metrics.bytes.load(std::sync::atomic::Ordering::Relaxed);
            let [keys, payload, complete] = prices.map_err(source_error)?;
            group_cost(keys, payload, complete)?;
        }
        file.identity.validate()?;
    }
    Ok(())
}

/// Estimate a reader's largest surviving stripe plus one decoded batch.
/// Stream selection happens inside the provider. Charge the entire physical
/// stripe here, including indexes and footer, without reading it to plan.
/// This only narrows admission. Decoder and output leases remain authoritative.
pub(super) fn range_workspace(
    prepared: &super::PreparedColumnarSource,
    cancellation: &CancellationToken,
) -> Result<ReaderCost> {
    let source = &prepared.source;
    let mut peak = super::batch_work::RegionCosts::default();
    for groups in prepared.row_groups.chunk_by(|a, b| a.file == b.file) {
        let index = groups[0].file;
        let file = &source.files[index];
        let metadata = file
            .orc
            .as_ref()
            .ok_or_else(|| failed("ORC metadata owner missing"))?;
        let fixed = super::batch_work::fixed_projection(prepared, index);
        let cost = if let Some(cost) = fixed {
            cost
        } else if let Ok(cost) = super::batch_work::cost(
            &file.schema,
            &source.schema,
            &source.collection.files[index].partitions,
        ) {
            cost
        } else {
            cancellation.check()?;
            return Ok(u64::MAX.into());
        };
        for group in groups {
            cancellation.check()?;
            let stripe = &metadata.stripe_metadatas()[group.index];
            let bytes = stripe
                .data_length()
                .saturating_add(stripe.index_length())
                .saturating_add(stripe.footer_length());
            if fixed.is_some() {
                peak.include(bytes, cost, group.rows);
            } else {
                // Unproven retention keeps the entire old envelope per owner.
                let rows = group.rows.min(super::batch_work::MAX_ROWS as u64);
                peak.opaque(
                    bytes
                        .saturating_add(cost.fixed_bytes)
                        .saturating_add(rows.saturating_mul(cost.bytes_per_unit)),
                );
            }
        }
    }
    Ok(peak.finish())
}

pub(super) fn stripe_stats(
    metadata: &FileMetadata,
    index: usize,
    physical: &Schema,
    name: &str,
) -> Option<SegmentStats> {
    let stripe = metadata.stripe_metadatas().get(index)?;
    let field = metadata
        .root_data_type()
        .children()
        .iter()
        .find(|field| field.name() == name)?;
    let stats = stripe
        .column_statistics()
        .get(field.data_type().column_index())?;
    primitive_stats(
        stats,
        stripe.number_of_rows(),
        physical.field_with_name(name).ok()?.data_type(),
    )
}

/// A file total alone cannot prove agreement across physical stripes.
/// Missing, truncated or contradictory records leave the decoder in charge.
pub(super) fn integer_facts(
    metadata: &FileMetadata,
    field: &arrow_schema::Field,
    cancellation: &CancellationToken,
) -> Result<Option<super::IntegerFacts>> {
    let Some(column) = metadata
        .root_data_type()
        .children()
        .iter()
        .find(|column| column.name() == field.name())
    else {
        return Ok(None);
    };
    let index = column.data_type().column_index();
    let read = |stats: &[ColumnStatistics], rows: u64| {
        let record = stats.get(index)?;
        let count = record.number_of_values_opt()?;
        if record.has_null_opt()? != (count < rows) {
            return None;
        }
        let (range, sum) = match record.type_statistics() {
            Some(TypeStatistics::Integer { min, max, sum }) => (Some((*min, *max)), *sum),
            None if count == 0 => (None, None),
            _ => return None,
        };
        super::IntegerFacts::checked(field, rows, count, range, sum)
    };
    let Some(footer) = read(metadata.column_file_statistics(), metadata.number_of_rows()) else {
        return Ok(None);
    };
    let mut stripes = super::IntegerFacts::default();
    for stripe in metadata.stripe_metadatas() {
        cancellation.check()?;
        let Some(part) = read(stripe.column_statistics(), stripe.number_of_rows()) else {
            return Ok(None);
        };
        if stripes.merge(part).is_none() {
            return Ok(None);
        }
    }
    Ok((footer == stripes).then_some(footer))
}

fn primitive_stats(value: &ColumnStatistics, rows: u64, dtype: &DataType) -> Option<SegmentStats> {
    if !matches!(
        dtype,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Date32
            | DataType::Int64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    ) {
        return None;
    }
    let count = value.number_of_values_opt();
    if count.is_some_and(|count| count > rows)
        || count
            .zip(value.has_null_opt())
            .is_some_and(|(count, nulls)| nulls != (count < rows))
    {
        return None;
    }
    let mut result = SegmentStats::with_row_count(rows);
    result.exactness = StatisticsExactness::Exact;
    result.null_count = count
        .map(|count| rows - count)
        .or_else(|| (value.has_null_opt() == Some(false)).then_some(0));
    if let Some((min, max)) = bounds(value, dtype) {
        result.min_value = Some(min);
        result.max_value = Some(max);
    }
    Some(result)
}

fn bounds(value: &ColumnStatistics, dtype: &DataType) -> Option<(StatValue, StatValue)> {
    match (value.type_statistics()?, dtype) {
        (
            TypeStatistics::Integer { min, max, .. },
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
        ) => {
            let valid = match dtype {
                DataType::Int8 => i8::try_from(*min).is_ok() && i8::try_from(*max).is_ok(),
                DataType::Int16 => i16::try_from(*min).is_ok() && i16::try_from(*max).is_ok(),
                DataType::Int32 => i32::try_from(*min).is_ok() && i32::try_from(*max).is_ok(),
                _ => true,
            };
            (valid && min <= max).then_some((StatValue::Int64(*min), StatValue::Int64(*max)))
        }
        (TypeStatistics::Date { min, max }, DataType::Date32) if min <= max => Some((
            StatValue::Int64(i64::from(*min)),
            StatValue::Int64(i64::from(*max)),
        )),
        (TypeStatistics::Bucket { true_count }, DataType::Boolean) => {
            let total = value.number_of_values_opt()?;
            (total > 0 && *true_count <= total).then_some((
                StatValue::Boolean(*true_count == total),
                StatValue::Boolean(*true_count > 0),
            ))
        }
        (
            TypeStatistics::String {
                lower_bound,
                upper_bound,
                is_exact_min: true,
                is_exact_max: true,
                ..
            },
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) if lower_bound <= upper_bound => Some((
            StatValue::Utf8(lower_bound.clone()),
            StatValue::Utf8(upper_bound.clone()),
        )),
        _ => None,
    }
}

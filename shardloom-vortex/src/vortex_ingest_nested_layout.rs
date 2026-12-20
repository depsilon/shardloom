//! Preserve nested validity and full-domain timestamps at the provider writer seam.

use shardloom_exec::live_memory::LiveMemoryPool;
use std::sync::Arc;

use vortex::{
    array::dtype::{DType, FieldPath, PType},
    compressor::BtrBlocksCompressorBuilder,
    layout::{
        LayoutStrategy,
        layouts::{
            chunked::writer::ChunkedLayoutStrategy, compressed::CompressingStrategy,
            flat::writer::FlatLayoutStrategy,
        },
    },
    session::VortexSession,
};

#[path = "vortex_ingest_nested_offsets.rs"]
mod offsets;

fn is_nested(dtype: &DType) -> bool {
    matches!(
        dtype,
        DType::List(..) | DType::FixedSizeList(..) | DType::Struct(..)
    )
}

pub(super) fn has_fields(dtype: &DType) -> bool {
    dtype
        .as_struct_fields_opt()
        .is_some_and(|fields| fields.fields().any(|dtype| preserve_field(&dtype)))
}

fn is_full_domain_timestamp(dtype: &DType) -> bool {
    crate::native_temporal::temporal_storage(dtype) == Some(PType::I64)
}

fn preserve_field(dtype: &DType) -> bool {
    is_nested(dtype) || is_full_domain_timestamp(dtype)
}

fn preserved_writer() -> Arc<dyn LayoutStrategy> {
    // Vortex 0.90 validates every serialized ID against the file writer's
    // edition-bound ArrayContext before the flat leaf publishes a segment.
    Arc::new(ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()))
}

fn timestamp_writer(session: &VortexSession) -> Arc<dyn LayoutStrategy> {
    let compressor = BtrBlocksCompressorBuilder::from_session(session).build();
    Arc::new(
        CompressingStrategy::new(preserved_writer(), compressor)
            // Retain the source-chunk and parent-validity boundary. Compression
            // executes on the supplied session, with one outstanding task per
            // field; no extra runtime or independent memory owner is created.
            .with_concurrency(1)
            // The compressor computes the statistics it uses, and the file
            // writer accumulates pruning statistics before this layout stage.
            .with_stats(&[]),
    )
}

pub(crate) fn root_writer(
    dtype: &DType,
    session: &VortexSession,
) -> Option<Arc<dyn LayoutStrategy>> {
    is_full_domain_timestamp(dtype).then(|| timestamp_writer(session))
}

pub(crate) fn field_writers(
    dtype: &DType,
    session: &VortexSession,
    memory: Option<&LiveMemoryPool>,
) -> Vec<(FieldPath, Arc<dyn LayoutStrategy>)> {
    let Some(fields) = dtype.as_struct_fields_opt().filter(|_| has_fields(dtype)) else {
        return Vec::new();
    };
    let writer = preserved_writer();
    let mut timestamp = None;
    let mut compact = None;
    fields
        .names()
        .iter()
        .zip(fields.fields())
        .filter(|(_, dtype)| preserve_field(dtype))
        .map(|(name, dtype)| {
            // Compression visits every compatible child of this top-level
            // field, including non-timestamp siblings in its nested subtree.
            let selected: &Arc<dyn LayoutStrategy> = if contains_full_domain_timestamp(&dtype) {
                timestamp.get_or_insert_with(|| timestamp_writer(session))
            } else if let Some(pool) = memory.filter(|_| offsets::supports(&dtype)) {
                compact.get_or_insert_with(|| offsets::writer(Arc::clone(&writer), pool))
            } else {
                &writer
            };
            (FieldPath::from_name(name.clone()), Arc::clone(selected))
        })
        .collect()
}

fn contains_full_domain_timestamp(dtype: &DType) -> bool {
    let mut stack = vec![dtype.clone()];
    while let Some(current) = stack.pop() {
        match &current {
            DType::Struct(fields, _) => stack.extend(fields.fields()),
            DType::List(child, _) | DType::FixedSizeList(child, _, _) => {
                stack.push(child.as_ref().clone());
            }
            _ if is_full_domain_timestamp(&current) => return true,
            _ => {}
        }
    }
    false
}

pub(super) fn append_evidence(
    dtype: &DType,
    budgeted: bool,
    layout: &mut String,
    coalescing: &mut String,
    compression: &mut String,
) {
    if dtype
        .as_struct_fields_opt()
        .is_some_and(|fields| fields.fields().any(|child| is_nested(&child)))
    {
        layout.push_str(";nested_field_layout=chunked_flat_preserving_validity");
        if budgeted
            && dtype
                .as_struct_fields()
                .fields()
                .any(|child| offsets::supports(&child) && !contains_full_domain_timestamp(&child))
        {
            layout.push_str(";nested_offset_policy=budgeted_resident_width");
        }
        coalescing.push_str(";scope=scalar_fields;nested_fields=source_chunks");
        if dtype.as_struct_fields_opt().is_some_and(|fields| {
            fields
                .fields()
                .any(|child| is_nested(&child) && contains_full_domain_timestamp(&child))
        }) {
            compression.push_str(";nested_fields=timestamp_bearing_top_level_subtrees_native_btrblocks;other_top_level_nested_fields=preserved_uncompressed");
        } else {
            compression.push_str(";scope=scalar_fields;nested_fields=preserved_uncompressed");
        }
    }
    if contains_full_domain_timestamp(dtype) {
        layout.push_str(";timestamp_layout=chunked_flat_native_compressed;file_min_max=provider_exact_when_present;file_other_pruning_stats=retained;timestamp_provider=vortex_array_");
        layout.push_str(crate::UPSTREAM_VORTEX_PROVIDER_VERSION.trim_start_matches('='));
        layout.push_str("_full_domain_microsecond_patch");
        coalescing.push_str(";timestamp_fields=source_chunks");
        compression.push_str(
            ";timestamp_fields=native_btrblocks;timestamp_compression_concurrency_per_field=1",
        );
    }
}

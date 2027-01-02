//! Completed operation evidence in the opt-in observation build. The execution
//! context owns every counter. A worker returns its local values once, with its
//! normal completion delta. No member can select an execution strategy.

use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use vortex::array::{
    ArrayRef,
    arrays::{Bool, Chunked, Constant, Decimal, Dict, Extension, Filter, Primitive, Slice},
    arrays::{decimal::StoredDecimal, dict::DictArraySlotsExt as _},
    dtype::DType,
    validity::Validity,
};
use vortex::encodings::{
    decimal_byte_parts::DecimalByteParts,
    fastlanes::{BitPacked, BitPackedArrayExt as _, BitWidthsView, FoR},
    runend::RunEnd,
};

// Row counts and event counts have different units. Omit no fields on merge.
macro_rules! counters {
    ($name:ident { $($field:ident),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, Default, serde::Serialize)]
        pub(crate) struct $name {
            $(pub(crate) $field: u64,)+
        }
        impl $name {
            fn merge(&mut self, other: Self) {
                $(self.$field = self.$field.saturating_add(other.$field);)+
            }
        }
    };
}

// The collector and its increments are absent from ordinary builds.
mod computation;
pub(crate) use computation::{Scope, record, record_probe, short_input};

counters!(Computation {
    aggregate_states_created,
    aggregate_batches,
    aggregate_range_deliveries,
    aggregate_range_rows,
    aggregate_column_resolutions,
    aggregate_validity_preparations,
    aggregate_value_preparations,
    aggregate_column_reuses,
    aggregate_inputs_retained,
    aggregate_integer_segments,
    aggregate_input_credit_declines,
    aggregate_numeric_bound_batches,
    aggregate_numeric_bound_rows,
    aggregate_integer_total_rows,
    aggregate_numeric_state_reuses,
    aggregate_numeric_reused_rows,
    aggregate_calculated_total_rows,
    aggregate_calculated_column_rows,
    match_frame_batches,
    match_frame_rows,
    matched_group_ordinal_rows,
    group_key_preparations,
    group_input_batches,
    short_group_prepared_spans,
    short_group_prepared_rows,
    grouped_additive_blocks,
    grouped_additive_rows,
    grouped_count_traversals_saved,
    typed_measure_merges,
    general_measure_merges,
    short_group_direct_spans,
    short_group_direct_rows,
    short_group_dictionary_rows,
    short_group_rebindings,
    short_group_allocations,
    short_group_rows,
    short_group_hits,
    short_group_tiles,
    group_ordinal_rows,
    raw_cell_requests,
    matched_key_segment_lookups,
    matched_key_binary_searches,
    row_location_searches,
    row_location_binary_searches,
    expression_results,
    expression_result_rows,
    expression_output_reuses,
    expression_decimal_passes,
    expression_decimal_rows,
    expression_bounded_product_rows,
    expression_decimal_literal_rows,
    expression_decimal_tile_rows,
    expression_decimal_direct_rows,
    decimal_operand_loads,
    expression_numeric_binary_batches,
    expression_numeric_binary_rows,
    expression_numeric_scalar_batches,
    expression_numeric_scalar_rows,
    decimal_block_merges,
    decimal_block_rows,
    decimal_block_values,
    decimal_sequential_adds,
    aggregate_output_batches,
    aggregate_output_rows,
    partial_measure_capacity_bytes,
    merge_mapping_entries,
    merge_mapping_capacity_bytes,
    existing_group_matches,
    group_mapping_capacity_bytes,
    numeric_arrays_built,
    numeric_value_bytes_built,
    numeric_copied_value_bytes,
    publication_batches,
    publication_rows,
});

// A task can return no array. A predicate attached to a task does not
// establish that every row was compared. Only the comparison provider
// counts actual encoded dispatches.
counters!(FileScan {
    preparations,
    projection_bindings,
    projection_reuses,
    predicate_bindings,
    predicate_reuses,
    executions,
    predicate_pages,
    empty_pages,
    requested_rows,
    delivered_rows,
});

impl FileScan {
    pub(crate) fn bound(
        &mut self,
        expressions: &crate::local_primitives::BoundScanExpressions,
        prepared: bool,
        narrowed: bool,
    ) {
        if expressions.projection.is_some() {
            let count = if prepared {
                &mut self.projection_reuses
            } else {
                &mut self.projection_bindings
            };
            *count = count.saturating_add(1);
        }
        if expressions.filter.is_some() {
            let count = if prepared && !narrowed {
                &mut self.predicate_reuses
            } else {
                &mut self.predicate_bindings
            };
            *count = count.saturating_add(1);
        }
    }

    pub(crate) fn page(&mut self, rows: u64, predicate: bool, delivered: u64) {
        self.executions = self.executions.saturating_add(1);
        self.predicate_pages = self.predicate_pages.saturating_add(u64::from(predicate));
        self.empty_pages = self.empty_pages.saturating_add(u64::from(delivered == 0));
        self.requested_rows = self.requested_rows.saturating_add(rows);
        self.delivered_rows = self.delivered_rows.saturating_add(delivered);
    }
}

counters!(Projected {
    considered,
    admitted,
    measure,
    source,
    origins,
    frames,
    shape,
    restricted,
    covered,
    projection,
    credit,
    build,
    carry,
});
// Connected orders actually compared by the binder. Row and byte estimates
// are separate from the execution populations recorded below.
counters!(ProductSearch {
    graphs,
    candidates,
    changed,
    greedy_build_rows,
    estimated_build_rows,
    greedy_build_bytes,
    estimated_build_bytes,
    greedy_probes,
    estimated_probes,
});
// Probe rows follow their actual dispatch. Pipeline refusals are range
// counts. A prefix contributes to ordinary index rows, never to lookahead.
counters!(Probe {
    membership_rows,
    directory_rows,
    signed_summary_rows,
    index_rows,
    matched_rows,
    pipeline_rows,
    directory_lookups,
    ordinal_lookups,
    sealed_hash_lookups,
    sealed_hash_rejections,
    pipeline_heads,
    pipeline_lookups,
    short_range,
    unfinished,
    summary,
    shape,
    index,
    representation,
    sparse_prefix,
});
// Physical input values are counted once for each distinct bound field.
// Repetitions are a subset of codes. Completed logical rows are per range.
counters!(IntegerInput {
    ranges,
    rows,
    cells,
    valid,
    dictionary_entries,
    codes,
    repeated,
    plain,
    to_plain,
});
// These are decisions on the original join inputs. Build and probe are
// counts of mapped filters, not counts of rows subsequently eliminated.
counters!(JoinFilters {
    considered,
    probe,
    build,
    after_match,
    unproved_probe,
    unproved_build_text,
    unproved_build_other,
    unproved_build_filter,
    dictionary_build_inputs,
    dictionary_build_selected,
    dictionary_build_labels,
    dictionary_build_declined,
    checked_build_inputs,
    checked_build_selected,
    sealed_build_inputs,
    sealed_build_selected,
    sealed_probe,
    sealed_intervals,
    forwarded_probe,
    membership_inputs,
    membership_selected,
});

// Count only rows entering and leaving the ordinary sealed probe. Index
// zero is the terminal join, bucket eight also includes deeper predecessors.
// Post-join steps and direct contributions have their own observations.
counters!(ProbeStage {
    input_rows,
    output_rows
});

counters!(Counts {
    workers_completed,
    fact_binding_declined,
    fact_group_declined,
    unsupported_storage,
    nonresident_storage,
    ordinary_join_batches,
    ordinary_join_rows,
    carried_reused,
    carried_prepared,
    carried_selected,
    selected_decimal_group_rows,
    position_membership_probes,
    position_membership_rows,
    position_restriction_inputs,
    position_restriction_rows,
    position_writes_avoided,
    carried_unavailable,
    carried_credit,
    equality_probe_rows,
    retained_build_rows,
    sealed_builds,
    encoded_integer_blocks,
    encoded_integer_rows,
    aggregate_value_rows,
    finalized_groups,
    partial_merges,
    partial_groups,
});

const PRIMITIVE: u32 = 1 << 0;
const CONSTANT: u32 = 1 << 1;
const DICTIONARY: u32 = 1 << 2;
const RUN_END: u32 = 1 << 3;
const BIT_PACKED: u32 = 1 << 4;
const FRAME: u32 = 1 << 5;
const SLICE: u32 = 1 << 6;
const CHUNKED: u32 = 1 << 7;
const FILTER: u32 = 1 << 8;
const TEMPORAL: u32 = 1 << 9;
const DECIMAL: u32 = 1 << 10;
const VARIABLE: u32 = 1 << 11;
const BOOLEAN: u32 = 1 << 12;
const OTHER: u32 = 1 << 13;
const NULLABLE: u32 = 1 << 14;
const HOST_PRIMITIVE: u32 = 1 << 15;
const SEQUENCE: u32 = 1 << 16;
const SHARED: u32 = 1 << 17;
const ZIGZAG: u32 = 1 << 18;
const RLE: u32 = 1 << 19;
const MASKED: u32 = 1 << 20;
const STORED_DECIMAL: u32 = 1 << 21;
const WIDEN: u32 = 1 << 22;
const DECIMAL_PARTS: u32 = 1 << 23;
const DEFERRED: u32 = 1 << 24;
const PATCHED: u32 = 1 << 25;
const FIELD: u32 = 1 << 26;
const CAST: u32 = 1 << 27;
const MASK: u32 = 1 << 28;
const PAIR_TOKENS: u32 = 1 << 29;
const SYMBOLS: u32 = 1 << 30;
const RETAINED: u32 = 1 << 31;

/// Flags compose across segments. Widths occupy bit positions 1, 2, 4, 8,
/// 16 and 32 by physical byte width. Absence of a width is unknown.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub(crate) struct Layout {
    pub(crate) visible: u64,
    underlying: u64,
    // Independent maxima, never a distinct count or a population proof.
    dictionary_codes: u64,
    dictionary_labels: u64,
    token_widths: u64,
    widths: u64,
    // Primitive logical types use the pinned PType discriminants. Additional
    // positions denote temporal, decimal, text, binary, bool and other roots.
    logical_types: u32,
    packed_min_bits: Option<u8>,
    packed_max_bits: Option<u8>,
    validity: u8,
    flags: u32,
    pub(crate) segments: u64,
    // Only report a backing population when every observed value buffer
    // carries an identifiable lease from the current execution pool.
    value_owners: Option<usize>,
    pinned_value_bytes: Option<u64>,
    incomplete: bool,
}

impl Layout {
    pub(crate) fn merge(&mut self, other: Self) {
        if other.visible == 0 {
            return;
        }
        if self.visible == 0 {
            *self = other;
            return;
        }
        self.visible = self.visible.max(other.visible);
        self.underlying = self.underlying.max(other.underlying);
        self.dictionary_codes = self.dictionary_codes.max(other.dictionary_codes);
        self.dictionary_labels = self.dictionary_labels.max(other.dictionary_labels);
        self.widths |= other.widths;
        self.token_widths |= other.token_widths;
        self.logical_types |= other.logical_types;
        self.packed_min_bits = self
            .packed_min_bits
            .into_iter()
            .chain(other.packed_min_bits)
            .min();
        self.packed_max_bits = self.packed_max_bits.max(other.packed_max_bits);
        self.validity |= other.validity;
        self.flags |= other.flags;
        self.segments = self.segments.max(other.segments);
        // These are maxima per domain, never sums across aliases.
        self.value_owners = self
            .value_owners
            .zip(other.value_owners)
            .map(|(a, b)| a.max(b));
        self.pinned_value_bytes = self
            .pinned_value_bytes
            .zip(other.pinned_value_bytes)
            .map(|(a, b)| a.max(b));
        self.incomplete |= other.incomplete;
    }
}

#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub(crate) struct Work {
    pub(crate) file_scan: FileScan,
    pub(crate) scan_output: Layout,
    pub(crate) projected: Projected,
    pub(crate) product_search: ProductSearch,
    pub(crate) probes: Probe,
    pub(crate) join_filters: JoinFilters,
    pub(crate) ordinary_stages: [ProbeStage; 9],
    pub(crate) counts: Counts,
    pub(crate) computation: Computation,
    pub(crate) integer_input: IntegerInput,
    pub(crate) carried: Layout,
    pub(crate) declined: Layout,
    pub(crate) unbound: Layout,
    pub(crate) rejected_storage: Layout,
    pub(crate) fact_group: Layout,
    pub(crate) short_group_input: Layout,
    pub(crate) reduced: Layout,
}

impl Work {
    pub(crate) fn mapped_filters(&mut self, bindings: JoinFilters) {
        self.join_filters.merge(bindings);
    }

    pub(crate) fn ordinary_stage(&mut self, remaining: usize, input: usize, output: u64) {
        let index = remaining.min(self.ordinary_stages.len() - 1);
        self.ordinary_stages[index].merge(ProbeStage {
            input_rows: input as u64,
            output_rows: output,
        });
    }

    pub(crate) fn merge(&mut self, delta: Self) {
        self.file_scan.merge(delta.file_scan);
        self.scan_output.merge(delta.scan_output);
        self.projected.merge(delta.projected);
        self.product_search.merge(delta.product_search);
        self.probes.merge(delta.probes);
        self.join_filters.merge(delta.join_filters);
        for (stage, worker) in self.ordinary_stages.iter_mut().zip(delta.ordinary_stages) {
            stage.merge(worker);
        }
        self.counts.merge(delta.counts);
        self.computation.merge(delta.computation);
        self.integer_input.merge(delta.integer_input);
        self.counts.workers_completed = self.counts.workers_completed.saturating_add(1);
        self.carried.merge(delta.carried);
        self.declined.merge(delta.declined);
        self.unbound.merge(delta.unbound);
        self.rejected_storage.merge(delta.rejected_storage);
        self.fact_group.merge(delta.fact_group);
        self.short_group_input.merge(delta.short_group_input);
        self.reduced.merge(delta.reduced);
    }

    pub(crate) fn scan(&mut self, pages: FileScan, output: Layout) {
        self.file_scan.merge(pages);
        self.scan_output.merge(output);
    }

    pub(crate) fn ordinary(&mut self, rows: usize) {
        self.counts.ordinary_join_batches = self.counts.ordinary_join_batches.saturating_add(1);
        self.counts.ordinary_join_rows = self.counts.ordinary_join_rows.saturating_add(rows as u64);
    }

    pub(crate) fn carried(&mut self, layout: Layout, admitted: bool) {
        if admitted {
            self.carried.merge(layout);
            self.counts.carried_prepared = self.counts.carried_prepared.saturating_add(1);
        } else {
            self.declined.merge(layout);
            self.counts.carried_unavailable = self.counts.carried_unavailable.saturating_add(1);
        }
    }

    pub(crate) fn unbound(&mut self, layout: Layout, rejected: Layout, supported: bool) {
        self.unbound.merge(layout);
        self.rejected_storage.merge(rejected);
        let count = if supported {
            &mut self.counts.nonresident_storage
        } else {
            &mut self.counts.unsupported_storage
        };
        *count = count.saturating_add(1);
    }

    pub(crate) fn reduced(&mut self, layout: Layout) {
        self.counts.encoded_integer_blocks = self.counts.encoded_integer_blocks.saturating_add(1);
        self.counts.encoded_integer_rows = self
            .counts
            .encoded_integer_rows
            .saturating_add(layout.visible);
        self.reduced.merge(layout);
    }
}

// Track identities transiently while the observed root is alive. Never store
// a pointer, path, source identifier or value in the returned evidence.
#[derive(Default)]
struct Inventory<'a> {
    owners: [Option<&'a MemoryLease>; 32],
    count: usize,
    bytes: u64,
    unknown: bool,
    nodes: usize,
}

impl<'a> Inventory<'a> {
    fn owner(&mut self, lease: Option<&'a MemoryLease>) {
        let Some(lease) = lease else {
            self.unknown = true;
            return;
        };
        if self.owners[..self.count]
            .iter()
            .flatten()
            .any(|other| std::ptr::eq(*other, lease))
        {
            return;
        }
        let Some(slot) = self.owners.get_mut(self.count) else {
            self.unknown = true;
            return;
        };
        *slot = Some(lease);
        self.count += 1;
        self.bytes = self.bytes.saturating_add(lease.bytes());
    }

    #[allow(clippy::too_many_lines)]
    fn inspect(
        &mut self,
        array: &'a ArrayRef,
        depth: usize,
        layout: &mut Layout,
        pool: &LiveMemoryPool,
    ) {
        if depth >= 16 || self.nodes >= 4096 {
            layout.incomplete = true;
            self.unknown = true;
            return;
        }
        self.nodes += 1;
        if array.has_retained_owner() {
            layout.flags |= RETAINED;
        }
        layout.underlying = layout.underlying.max(array.len() as u64);
        if let DType::Primitive(ptype, _) = array.dtype() {
            layout.widths |= 1 << ptype.byte_width();
        }
        if array.dtype().is_nullable() {
            layout.flags |= NULLABLE;
        }
        if let Some(primitive) = array.as_opt::<Primitive>() {
            layout.flags |= PRIMITIVE;
            if let Some(buffer) = primitive.data().buffer_handle().as_host_opt() {
                layout.flags |= HOST_PRIMITIVE;
                self.owner(crate::owned_buffers::value_lease(buffer, pool));
            } else {
                self.unknown = true;
            }
        } else if array.is::<vortex::encodings::sequence::Sequence>() {
            layout.flags |= SEQUENCE;
        } else if array.is::<vortex::layout::arrays::shared::Shared>() {
            layout.flags |= SHARED;
        } else if array.is::<vortex::encodings::zigzag::ZigZag>() {
            layout.flags |= ZIGZAG;
        } else if array.is::<vortex::encodings::fastlanes::RLE>() {
            layout.flags |= RLE;
        } else if array.is::<vortex::array::arrays::Masked>() {
            layout.flags |= MASKED;
        } else if let Some(storage) = array.as_opt::<StoredDecimal>() {
            layout.flags |= DECIMAL | STORED_DECIMAL;
            layout.widths |= 1 << storage.data().values_type().byte_width();
        } else if array.is::<DecimalByteParts>() {
            layout.flags |= DECIMAL | DECIMAL_PARTS;
        } else if array.is::<vortex::array::arrays::Widen>() {
            layout.flags |= WIDEN;
        } else if array.is::<Constant>() {
            layout.flags |= CONSTANT;
        } else if let Some(dict) = array.as_opt::<Dict>() {
            layout.flags |= DICTIONARY;
            layout.dictionary_codes = layout.dictionary_codes.max(dict.codes().len() as u64);
            layout.dictionary_labels = layout.dictionary_labels.max(dict.values().len() as u64);
        } else if let Some(expression) = array.as_opt::<vortex::array::arrays::ScalarFn>() {
            use vortex::array::{arrays::scalar_fn::ScalarFnArrayExt as _, scalar_fn::builtin};
            let function = expression.scalar_fn();
            layout.flags |= DEFERRED;
            if function.is::<builtin::get_item::GetItem>() {
                layout.flags |= FIELD;
            } else if function.is::<builtin::cast::Cast>() {
                layout.flags |= CAST;
            } else if function.is::<builtin::mask::Mask>() {
                layout.flags |= MASK;
            }
        } else if array.is::<vortex::array::arrays::Patched>() {
            layout.flags |= PATCHED;
        } else if array.is::<RunEnd>() {
            layout.flags |= RUN_END;
        } else if let Some(bits) = array.as_opt::<BitPacked>() {
            layout.flags |= BIT_PACKED;
            if let BitWidthsView::Global(width) = bits.bit_widths() {
                layout.packed_min_bits =
                    Some(layout.packed_min_bits.map_or(width, |old| old.min(width)));
                layout.packed_max_bits =
                    Some(layout.packed_max_bits.map_or(width, |old| old.max(width)));
            }
        } else if array.is::<FoR>() {
            layout.flags |= FRAME;
        } else if array.is::<Slice>() {
            layout.flags |= SLICE;
        } else if array.is::<Chunked>() {
            layout.flags |= CHUNKED;
        } else if array.is::<Filter>() {
            layout.flags |= FILTER;
        } else if array.is::<Extension>()
            && crate::native_temporal::temporal_storage(array.dtype()).is_some()
        {
            layout.flags |= TEMPORAL;
        } else if let Some(decimal) = array.as_opt::<Decimal>() {
            layout.flags |= DECIMAL;
            layout.widths |= 1 << decimal.data().values_type().byte_width();
        } else if matches!(array.dtype(), DType::Utf8(_) | DType::Binary(_)) {
            layout.flags |= VARIABLE;
            if let Some(tokens) = array.as_opt::<vortex_onpair::OnPair>() {
                use vortex_onpair::OnPairArraySlotsExt as _;
                layout.flags |= PAIR_TOKENS;
                if let DType::Primitive(width, _) = tokens.codes().dtype() {
                    layout.token_widths |= 1 << width.byte_width();
                }
            } else if array.is::<vortex::encodings::fsst::FSST>() {
                layout.flags |= SYMBOLS;
            }
        } else if array.is::<Bool>() {
            layout.flags |= BOOLEAN;
        } else {
            layout.flags |= OTHER;
        }

        if array.is::<Primitive>()
            || array.is::<Decimal>()
            || array.is::<StoredDecimal>()
            || array.is::<Constant>()
            || array.is::<BitPacked>()
            || array.is::<vortex::encodings::sequence::Sequence>()
            || array.is::<Bool>()
        {
            layout.validity |= match array.validity() {
                Ok(Validity::NonNullable) => 1,
                Ok(Validity::AllValid) => 2,
                Ok(Validity::AllInvalid) => 4,
                Ok(Validity::Array(_)) => 8,
                Err(_) => 16,
            };
            layout.segments += 1;
            self.unknown |= !array.is::<Primitive>();
            return;
        }
        if !array.is::<Chunked>()
            && !array.is::<Slice>()
            && !array.is::<Filter>()
            && !array.is::<Extension>()
        {
            self.unknown = true;
        }
        // Cumulative chunk offsets describe the directory, never a key.
        if array.is::<Chunked>() {
            use vortex::array::arrays::chunked::ChunkedSlots;
            for child in array
                .slots()
                .iter()
                .skip(ChunkedSlots::CHUNKS_OFFSET)
                .flatten()
            {
                self.inspect(child, depth + 1, layout, pool);
                if layout.incomplete {
                    break;
                }
            }
            return;
        }
        for child in array.children_iter() {
            self.inspect(child, depth + 1, layout, pool);
            if layout.incomplete {
                break;
            }
        }
    }
}

pub(crate) fn describe(array: &ArrayRef, pool: &LiveMemoryPool) -> Layout {
    let mut inventory = Inventory::default();
    let mut layout = Layout {
        visible: array.len() as u64,
        logical_types: 1
            << match array.dtype() {
                DType::Primitive(ptype, _) => *ptype as u32,
                DType::Extension(_)
                    if crate::native_temporal::temporal_storage(array.dtype()).is_some() =>
                {
                    11
                }
                DType::Decimal(..) => 12,
                DType::Utf8(_) => 13,
                DType::Binary(_) => 14,
                DType::Bool(_) => 15,
                _ => 16,
            },
        ..Layout::default()
    };
    inventory.inspect(array, 0, &mut layout, pool);
    if !inventory.unknown && inventory.count > 0 {
        layout.value_owners = Some(inventory.count);
        layout.pinned_value_bytes = Some(inventory.bytes);
    }
    layout
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex::array::{
        IntoArray as _,
        arrays::{ChunkedArray, PrimitiveArray, SliceArray},
    };

    #[test]
    fn completed_domains_keep_wrappers_distinct_from_chunk_offsets() {
        let values = PrimitiveArray::from_option_iter([Some(8_i32), None, Some(5)]).into_array();
        let chunks =
            ChunkedArray::try_new([values.clone(), values.clone()], values.dtype().clone())
                .unwrap()
                .into_array();
        let part = SliceArray::try_new(chunks, 2..4).unwrap().into_array();
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let shape = describe(&part, &memory);
        assert_eq!(shape.segments, 2);
        assert_eq!(shape.underlying, 6);
        assert_eq!(shape.visible, 2);
        assert_eq!(shape.widths, 1 << 4);
        assert_eq!(
            shape.logical_types,
            1 << vortex::array::dtype::PType::I32 as u32
        );
        assert_eq!(shape.validity, 8);
        assert_eq!(
            shape.flags,
            PRIMITIVE | SLICE | CHUNKED | NULLABLE | HOST_PRIMITIVE
        );
        assert_eq!(shape.value_owners, None);
        let mut main = Work::default();
        let mut worker = Work::default();
        let codes = PrimitiveArray::from_iter([2_u16, 0]).into_array();
        let taken = values.take(codes).unwrap();
        let rejected = describe(&taken, &memory);
        assert_eq!(rejected.dictionary_labels, 3);
        assert_eq!(rejected.dictionary_codes, 2);
        worker.unbound(shape, rejected, false);
        worker.reduced(shape);
        worker.ordinary(7);
        worker.join_filters.unproved_build_text = 1;
        worker.ordinary_stage(0, 5, 7);
        worker.ordinary_stage(8, 11, 0);
        worker.ordinary_stage(usize::MAX, 17, 3);
        worker.carried(shape, false);
        worker.projected.carry = 1;
        main.merge(worker);
        main.merge(worker);
        assert_eq!(main.counts.workers_completed, 2);
        assert_eq!(main.counts.encoded_integer_rows, 4);
        assert_eq!(main.counts.ordinary_join_rows, 14);
        assert_eq!(main.join_filters.unproved_build_text, 2);
        assert_eq!(main.ordinary_stages[0].input_rows, 10);
        assert_eq!(main.ordinary_stages[0].output_rows, 14);
        assert_eq!(main.ordinary_stages[8].input_rows, 56);
        assert_eq!(main.ordinary_stages[8].output_rows, 6);
        assert_eq!(main.counts.ordinary_join_batches, 2);
        assert_eq!(main.projected.carry, 2);
        assert_eq!(main.counts.unsupported_storage, 2);
        assert_eq!(main.counts.nonresident_storage, 0);
        assert_eq!(main.rejected_storage.dictionary_labels, 3);
        assert_eq!(main.rejected_storage.dictionary_codes, 2);
        assert_eq!(main.unbound.segments, 2);
        assert_eq!(main.declined.underlying, 6);
        assert_eq!(main.carried.visible, 0);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

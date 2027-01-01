//! Completed operation evidence in the opt-in observation build. The execution
//! context owns every counter. A worker returns its local values once, with its
//! normal completion delta. No member can select an execution strategy.

use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use vortex::array::{
    ArrayRef,
    arrays::decimal::StoredDecimal,
    arrays::{Bool, Chunked, Constant, Decimal, Dict, Extension, Filter, Primitive, Slice},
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
    projection,
    credit,
    build,
    carry,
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
counters!(Counts {
    workers_completed,
    fact_binding_declined,
    fact_group_declined,
    ordinary_join_batches,
    ordinary_join_rows,
    carried_reused,
    carried_prepared,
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

/// Flags compose across segments. Widths occupy bit positions 1, 2, 4, 8,
/// 16 and 32 by physical byte width. Absence of a width is unknown.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub(crate) struct Layout {
    pub(crate) visible: u64,
    underlying: u64,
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
        self.widths |= other.widths;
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
    pub(crate) probes: Probe,
    pub(crate) counts: Counts,
    pub(crate) integer_input: IntegerInput,
    pub(crate) carried: Layout,
    pub(crate) declined: Layout,
    pub(crate) unbound: Layout,
    pub(crate) fact_group: Layout,
    pub(crate) reduced: Layout,
}

impl Work {
    pub(crate) fn merge(&mut self, delta: Self) {
        self.file_scan.merge(delta.file_scan);
        self.scan_output.merge(delta.scan_output);
        self.projected.merge(delta.projected);
        self.probes.merge(delta.probes);
        self.counts.merge(delta.counts);
        self.integer_input.merge(delta.integer_input);
        self.counts.workers_completed = self.counts.workers_completed.saturating_add(1);
        self.carried.merge(delta.carried);
        self.declined.merge(delta.declined);
        self.unbound.merge(delta.unbound);
        self.fact_group.merge(delta.fact_group);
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

    pub(crate) fn unbound(&mut self, layout: Layout) {
        self.unbound.merge(layout);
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
        } else if array.is::<Dict>() {
            layout.flags |= DICTIONARY;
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
        worker.reduced(shape);
        worker.ordinary(7);
        worker.carried(shape, false);
        worker.projected.carry = 1;
        main.merge(worker);
        main.merge(worker);
        assert_eq!(main.counts.workers_completed, 2);
        assert_eq!(main.counts.encoded_integer_rows, 4);
        assert_eq!(main.counts.ordinary_join_rows, 14);
        assert_eq!(main.counts.ordinary_join_batches, 2);
        assert_eq!(main.projected.carry, 2);
        assert_eq!(main.declined.underlying, 6);
        assert_eq!(main.carried.visible, 0);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

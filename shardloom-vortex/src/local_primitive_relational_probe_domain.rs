//! For a filtered probe and a nested build, finish the smaller scan
//! first. Its signed keys may restrict the earlier join, while its
//! original records still probe the final build in encounter order.

use super::{
    ArrayRef, DType, MemoryLease, Metrics, NativeExecutionContext, Node, NodeKind, Nullability,
    PreparedVortexRelational, Result, ScanSource, batch_input,
    group_domain::{column, plain},
    join_stage::Execution,
    native_relational_join::{self, Spec},
    native_relational_probe_filter::ProbeRuntimeFilter,
    replay,
    source_path::{self, Step},
};
use crate::relational_query::{VortexRelationalJoinKind as Kind, VortexRelationalSide as Side};
use vortex::array::dtype::PType;

pub(super) struct Captured {
    records: replay::Completed,
    dtype: DType,
    _metadata: MemoryLease,
}

impl Captured {
    pub(super) fn run(
        self,
        metrics: &Metrics<'_>,
        context: &NativeExecutionContext<'_>,
        accept: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        self.records
            .run(&self.dtype, metrics, context, &mut |array| {
                accept(array.clone())
            })
    }
}

fn signed(input: &Node, key: &str) -> bool {
    matches!(column(input, key), Some(DType::Primitive(PType::I64, _)))
}

// An effect, ordered prefix or computed projection must stay at its
// declared position. The physical scan predicate and a row-local residual
// are applied exactly once by the ordinary input owner.
pub(super) fn scan(input: &Node, filtered: bool) -> Option<&ScanSource> {
    Some(scan_source(input, Some(filtered))?.source)
}

// The aggregate consumes rows after all original predicates, including
// row-local filters outside the physical scan. It doesn't require a
// second pushed predicate to supply selectivity.
pub(super) fn group_input(input: &Node) -> Option<&ScanSource> {
    Some(unrestricted(input)?.source)
}

/// Facts about the physical scan behind any infallible row filters.
/// A residual outside that scan is evidence of possible selectivity,
/// never evidence that the storage reader already applied it.
pub(super) struct Input<'a> {
    pub(super) source: &'a ScanSource,
    pub(super) leaf: source_path::Source<'a>,
    pub(super) filtered: bool,
}

pub(super) fn unrestricted(input: &Node) -> Option<Input<'_>> {
    scan_source(input, None)
}

fn scan_source(input: &Node, filtered: Option<bool>) -> Option<Input<'_>> {
    let mut row_filter = false;
    let source = source_path::walk(&input.kind, &input.fields, |step| match step {
        Step::ProjectionKernel(_) => Some(()),
        Step::Filter(_, predicate)
            if filtered != Some(false) && predicate.is_infallible_for_join_pushdown(true) =>
        {
            row_filter = true;
            Some(())
        }
        _ => None,
    })?;
    let leaf = source;
    let NodeKind::Scan {
        source,
        plan,
        residual: None,
        ..
    } = leaf.kind
    else {
        return None;
    };
    if plan.source_order_offset != 0
        || plan.source_order_limit.is_some()
        || plan.residual_predicate.is_some()
        || !plan.embedded_derived_column_rewrites.is_empty()
        || filtered.is_some_and(|want| want != plan.pushdown_predicate.is_some())
        || !matches!(source, ScanSource::File(_) | ScanSource::Batch { .. })
    {
        return None;
    }
    Some(Input {
        source,
        leaf,
        filtered: row_filter || plan.pushdown_predicate.is_some() || plan.filter.is_some(),
    })
}

pub(super) fn extent(prepared: &PreparedVortexRelational, source: &ScanSource) -> Option<u64> {
    match source {
        ScanSource::File(index) => Some(prepared.sources.get(*index)?.file().row_count()),
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        ScanSource::Batch { index, .. } => {
            let local = prepared.batch_sources.get(*index)?.local.as_ref()?;
            local.bound_extent()
        }
        _ => None,
    }
}

/// Require a real right-side origin. A matching display name, a value
/// from the other child or a key from another equality is insufficient.
pub(super) fn candidates<'a>(
    left: &'a Node,
    right: &'a Node,
    outer: &Spec,
) -> Option<[&'a ScanSource; 3]> {
    let NodeKind::Join {
        left: child,
        right: build,
        spec: inner,
    } = &right.kind
    else {
        return None;
    };
    if !plain(outer, Kind::Inner)
        || !plain(inner, Kind::Inner)
        || !signed(left, &outer.left_keys[0])
        || !signed(right, &outer.right_keys[0])
        || !signed(child, &inner.left_keys[0])
        || !signed(build, &inner.right_keys[0])
        || left.fields.iter().any(|(_, t)| {
            !matches!(t, DType::Primitive(p, _) if p.is_int())
                && !matches!(t, DType::Bool(_) | DType::Utf8(_))
        })
    {
        return None;
    }
    let (_, side, name) = inner
        .visible_columns()
        .find(|(output, _, _)| *output == outer.right_keys[0])?;
    if side != Side::Right || !signed(build, name) {
        return None;
    }
    Some([scan(left, true)?, scan(child, false)?, scan(build, false)?])
}

pub(super) fn eligible(
    prepared: &PreparedVortexRelational,
    left: &Node,
    right: &Node,
    outer: &Spec,
) -> Option<u64> {
    let [probe, smaller, larger] = candidates(left, right, outer)?;
    let rows = extent(prepared, probe)?;
    let build_rows = extent(prepared, larger)?;
    let child_rows = extent(prepared, smaller)?;
    // Stay within one validation regime and avoid changing which use
    // establishes a shared producer. Both child inputs must be independent
    // of the captured scan. They may already be backed by native replay.
    let independent = match (probe, smaller, larger) {
        (ScanSource::File(a), ScanSource::File(b), ScanSource::File(c)) => a != b && a != c,
        (
            ScanSource::Batch { index: a, .. },
            ScanSource::Batch { index: b, .. },
            ScanSource::Batch { index: c, .. },
        ) => a != b && a != c && !prepared.batch_sources[*a].usage.requires_replay(),
        _ => false,
    };
    (independent && rows <= build_rows / 2 && child_rows <= build_rows).then_some(rows)
}

impl Execution<'_, '_, '_> {
    pub(super) fn capture_probe(
        &self,
        left: &Node,
        right: &Node,
        spec: &Spec,
        build_filters: &mut Vec<ProbeRuntimeFilter>,
    ) -> Result<Option<Captured>> {
        let Some(rows) = eligible(self.prepared, left, right, spec) else {
            return Ok(None);
        };
        let context = self.context;
        // Size before the first row, including signed keys, hash slots and
        // their resize overlap. Actual buffers and copies debit the same pool.
        let Ok(cost) = crate::native_work_sizing::fields_cost(&left.fields, 2, context) else {
            return Ok(None);
        };
        let required = cost
            .fixed_bytes
            .saturating_mul(rows.div_ceil(self.batch_rows.max(1) as u64).max(1))
            .saturating_add(rows.saturating_mul(cost.bytes_per_unit.saturating_add(96)));
        if !crate::owned_buffers::has_headroom(context.memory(), required) {
            return Ok(None);
        }
        let metadata = crate::native_payload_schema::reserve_fields(&left.fields, context)?;
        let dtype = DType::struct_(left.fields.clone(), Nullability::NonNullable);
        let schema = replay::Schema::new(&dtype, context)?;
        let mut recorder =
            replay::Recorder::with_batch_rows(&schema, self.metrics, context, self.batch_rows)?;
        let mut copied = replay::CopyStats::default();
        self.prepared.run(
            left,
            context,
            self.metrics,
            self.batch_rows,
            None,
            &mut |array| recorder.build(&array, &mut copied, context),
        )?;
        let records = recorder.finish(context)?;
        batch_input::record_replay_capture(&copied, context)?;
        let arrays = match &records {
            replay::Completed::Resident(arrays) => &arrays.values,
            #[cfg(feature = "vortex-write")]
            replay::Completed::Stored(_) => {
                return Err(super::failed("join probe capture requires resident replay"));
            }
        };
        let mut filters = native_relational_join::probe_domain(spec, arrays, context)?;
        filters.retain(ProbeRuntimeFilter::selective_for_build);
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|c| {
            c.captured_probe_rows += copied.rows;
            c.captured_probe_filters += filters.len() as u64;
        });
        build_filters.extend(filters);
        Ok(Some(Captured {
            records,
            dtype,
            _metadata: metadata,
        }))
    }
}

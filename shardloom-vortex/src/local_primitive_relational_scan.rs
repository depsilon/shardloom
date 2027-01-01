//! Ordered source delivery preserves native payload until an operator consumes it.

use super::super::BoundScanExpressions;
use super::super::native_relational_probe_filter::{
    ProbeRuntimeFilter, apply_membership_mask, exact_probe_interval, is_infallible_payload_dtype,
};
use super::{
    ArrayRef, DType, LocalSelection, LocalVortexScanPlan, MaterializedPredicateEvaluator, Metrics,
    NativeExecutionContext, PreparedVortexSource, Result, ScanSource, add, failed, vortex_error,
};
use crate::native_work_sizing::{Owner, Rows};
use shardloom_core::{
    PredicateExpr,
    native_io_decisions::{
        NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason, NativeIoObservedWork,
    },
};
use shardloom_exec::adaptive_work::WorkCost;
use std::sync::Arc;
use vortex::io::runtime::BlockingRuntime as _;

pub(super) const SCAN_ROWS: usize = 8192;

impl super::PreparedVortexRelational {
    /// An exact blocking reduction owns its entire input before emitting the
    /// first result. Read a full admitted source unit without widening public
    /// output, explicit smaller pages, or a fallible intermediate expression.
    pub(super) fn aggregate_scan_rows(
        &self,
        input: &super::Node,
        batch_rows: usize,
        exact: bool,
        context: &NativeExecutionContext<'_>,
    ) -> usize {
        if batch_rows != super::BATCH_ROWS {
            return batch_rows;
        }
        let scan = input.before_column_projections();
        let super::NodeKind::Scan {
            source,
            plan,
            residual,
            ..
        } = scan.semantic_kind()
        else {
            return batch_rows;
        };
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        let _ = self;
        let dictionary = match source {
            ScanSource::File(_) => false,
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            ScanSource::Batch { index, .. } => {
                let Some(reader) = self
                    .batch_sources
                    .get(*index)
                    .and_then(|s| s.local.as_ref())
                else {
                    return batch_rows;
                };
                reader.prefers_dictionary()
            }
            _ => return batch_rows,
        };
        // A hidden predicate column can have a larger or fallible representation
        // than the projected fields. Only lend a batch when its inputs are known.
        let fixed = || {
            exact
                && plan.source_order_limit.is_none()
                && plan.source_order_offset == 0
                && residual.is_none()
                && plan.residual_predicate.is_none()
                && scan
                    .fields
                    .iter()
                    .all(|(_, dtype)| matches!(dtype, DType::Primitive(p, _) if p.is_int()))
                && match &plan.pushdown_predicate {
                    Some(predicate) => predicate.column().is_some_and(|column| {
                        scan.fields.iter().any(|(name, _)| name == column.as_str())
                    }),
                    None => plan.filter.is_none(),
                }
        };
        if (dictionary || fixed())
            && has_batch_headroom(&scan.fields, context)
            && (std::ptr::eq(scan, input) || has_batch_headroom(&input.fields, context))
        {
            SCAN_ROWS
        } else {
            batch_rows
        }
    }
}

/// Optional wider input ownership must leave room for every active lane.
/// The adaptive reader and the individual allocations still enforce the grant.
pub(super) fn has_batch_headroom(
    fields: &[(String, DType)],
    context: &NativeExecutionContext<'_>,
) -> bool {
    let Ok(cost) = crate::native_work_sizing::fields_cost(fields, 2, context) else {
        return false;
    };
    let bytes = cost
        .fixed_bytes
        .saturating_add(cost.bytes_per_unit.saturating_mul(SCAN_ROWS as u64))
        .saturating_mul(context.cpu_lanes() as u64);
    crate::owned_buffers::has_headroom(context.memory(), bytes)
}

pub(super) fn scan_batch_rows(metrics: &Metrics<'_>, batch_rows: usize) -> usize {
    match metrics.file_scan_batching.get() {
        super::FileScanBatching::Native => SCAN_ROWS,
        super::FileScanBatching::Output => batch_rows.min(SCAN_ROWS),
    }
}

#[derive(Default, Clone, Copy)]
pub(super) struct ScanBatchCounts {
    pub(super) scan_rows: u64,
    pub(super) scan_batches: u64,
    pub(super) scans_started: u64,
    pub(super) data_scans: u64,
    pub(super) residual_batches: u64,
}

impl ScanBatchCounts {
    pub(super) fn merge(&mut self, other: Self) -> Result<()> {
        fn credit(total: &mut u64, value: u64) -> Result<()> {
            *total = total
                .checked_add(value)
                .ok_or_else(|| failed("scan counter overflow"))?;
            Ok(())
        }
        credit(&mut self.scan_rows, other.scan_rows)?;
        credit(&mut self.scan_batches, other.scan_batches)?;
        credit(&mut self.scans_started, other.scans_started)?;
        credit(&mut self.data_scans, other.data_scans)?;
        credit(&mut self.residual_batches, other.residual_batches)
    }

    pub(super) fn merge_into(&self, metrics: &Metrics<'_>) -> Result<()> {
        add(&metrics.scan_rows, self.scan_rows)?;
        add(&metrics.scan_batches, self.scan_batches)?;
        add(&metrics.scans_started, self.scans_started)?;
        add(&metrics.data_scans, self.data_scans)?;
        add(&metrics.residual_batches, self.residual_batches)
    }
}

/// The physical reader can discharge the original predicate and the probe
/// separately. All consumers apply exactly the obligations still outstanding.
#[derive(Clone, Copy)]
pub(super) struct Delivery<'a> {
    pub(super) fields: &'a [(String, DType)],
    pub(super) columns: &'a [String],
    pub(super) residual: Option<&'a MaterializedPredicateEvaluator>,
    pub(super) probes: &'a [ProbeRuntimeFilter],
    pub(super) batch_rows: usize,
}

impl Delivery<'_> {
    pub(super) fn accept(
        self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        counts: &mut ScanBatchCounts,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let Self {
            fields,
            columns,
            residual,
            probes: probe_filters,
            batch_rows,
        } = self;
        if array.len() > SCAN_ROWS {
            return Err(failed("scan exceeded its admitted batch size"));
        }
        counts.scan_rows = counts
            .scan_rows
            .checked_add(array.len() as u64)
            .ok_or_else(|| failed("scan row counter overflow"))?;
        counts.scan_batches = counts
            .scan_batches
            .checked_add(1)
            .ok_or_else(|| failed("scan batch counter overflow"))?;
        let mask = apply_membership_mask(array, probe_filters, None, context)?.into_mask();
        if mask.all_false() {
            return Ok(());
        }
        let selection = if let Some(predicate) = residual {
            counts.residual_batches = counts
                .residual_batches
                .checked_add(1)
                .ok_or_else(|| failed("residual batch counter overflow"))?;
            let mut values =
                super::super::prepared_unary::values::NativeBatch::new(array, columns, context)?;
            LocalSelection::from_predicate(array.len(), context, |row| {
                if !mask.value(row) {
                    return Ok(false);
                }
                predicate.matches_with(&mut |column| values.stat(column, row))
            })?
        } else {
            LocalSelection::from_mask(&mask, context)?
        };
        selection.for_each_batch(array, fields, batch_rows, context, consume)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn accept_input(
        mut self,
        projection: &crate::resident_memory_source::PreparedMemoryProjection,
        status: super::batch_input::SourceFilterSatisfaction,
        source: &ArrayRef,
        sizing: &mut Rows,
        context: &NativeExecutionContext<'_>,
        counts: &mut ScanBatchCounts,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if status.probe_filters_satisfied {
            self.probes = &[];
        }
        if status.mandatory_predicate_satisfied {
            self.residual = None;
        }
        let execute = |range: std::ops::Range<usize>,
                       counts: &mut ScanBatchCounts,
                       consume: &mut dyn FnMut(ArrayRef) -> Result<()>| {
            let projected = if status.mandatory_predicate_satisfied {
                projection.execute_batch_array_without_filter(source, range, context)?
            } else {
                projection.execute_batch_array(source, range, context)?
            };
            self.accept(&projected, context, counts, consume)
        };
        counts.scans_started = counts
            .scans_started
            .checked_add(1)
            .ok_or_else(|| failed("scan counter overflow"))?;
        if source.is_empty() {
            return execute(0..0, counts, consume);
        }
        counts.data_scans = counts
            .data_scans
            .checked_add(1)
            .ok_or_else(|| failed("data scan counter overflow"))?;
        let mut start = 0;
        while start < source.len() {
            let selected = sizing.select((source.len() - start) as u64, context)?;
            let end = start + selected.rows;
            execute(start..end, counts, consume)?;
            sizing.complete(selected, None, context);
            start = end;
        }
        Ok(())
    }
}

pub(super) fn has_infallible_empty_build(
    probe_filters: &[ProbeRuntimeFilter],
    field_dtype: &mut impl FnMut(&str) -> Option<DType>,
) -> bool {
    probe_filters.iter().any(|filter| {
        filter.empty_build
            && !filter.probe_columns.is_empty()
            && filter.probe_columns.iter().all(|name| {
                field_dtype(name).is_some_and(|dtype| is_infallible_payload_dtype(&dtype))
            })
    })
}

/// A validated held batch can use the very same admission, binding and
/// mask application as the source. A declined optional filter has no effect.
pub(super) fn filter_checked_build(
    probe: &ProbeRuntimeFilter,
    input: ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    use vortex::array::{VortexSessionExecute as _, memory::HostMemorySessionExt as _};

    let Some(runtime) = RuntimePredicate::admit(std::slice::from_ref(probe), input.dtype()) else {
        return Ok(input);
    };
    let filter = super::super::scan_plan::bind_expression(input.dtype(), &runtime.expression)
        .map_err(vortex_error)?;
    crate::resident_memory_source::filter_bound_array(
        &input,
        &filter,
        &mut context.native_session().create_execution_ctx(),
        &context.native_session().host_allocator(),
    )
}

/// A runtime key predicate and its admitted Vortex expression are one fact.
/// Retain the compiled expression while checking file statistics.
struct RuntimePredicate {
    predicate: PredicateExpr,
    expression: vortex::expr::Expression,
}

impl RuntimePredicate {
    fn compile(predicate: &PredicateExpr, dtype: &DType) -> Result<vortex::expr::Expression> {
        super::super::predicate_to_vortex_expr(
            predicate,
            dtype,
            super::super::VortexQueryPrimitiveKind::FilterAndProject,
        )
    }

    fn admit(probes: &[ProbeRuntimeFilter], dtype: &DType) -> Option<Self> {
        let mut combined = None;
        let expressions = probes.iter().filter_map(|probe| {
            let predicate = probe.key_predicate.as_ref()?;
            if !super::provider::predicate_preserves_typed_semantics(predicate, dtype) {
                return None;
            }
            let expression = Self::compile(predicate, dtype).ok()?;
            combined = Some(super::provider::conjoin(combined.take(), predicate.clone()));
            Some(expression)
        });
        let expression = vortex::expr::and_collect(expressions)?;
        Some(Self {
            predicate: combined?,
            expression,
        })
    }

    fn apply_probe(
        self,
        plan: &LocalVortexScanPlan,
        probes: &[ProbeRuntimeFilter],
        dtype: &DType,
    ) -> ProbePlan {
        // Check the admitted runtime expression before conjoining the
        // scan's own predicate. A declined range proves nothing.
        let exact = exact_probe_interval(probes, Some(&self.predicate), dtype).is_some();
        ProbePlan {
            plan: self.apply(plan),
            exact,
        }
    }

    fn apply(self, plan: &LocalVortexScanPlan) -> LocalVortexScanPlan {
        let mut updated = plan.clone();
        updated.filter = Some(match updated.filter.take() {
            Some(prior) => vortex::expr::and_collect(
                vortex::expr::forms::conjuncts(&prior)
                    .into_iter()
                    .chain(std::iter::once(self.expression)),
            )
            .expect("runtime filter conjunction always contains an expression"),
            None => self.expression,
        });
        updated.pushdown_predicate = Some(super::provider::conjoin(
            updated.pushdown_predicate.take(),
            self.predicate,
        ));
        updated
    }
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) fn admitted_runtime_predicate(
    probes: &[ProbeRuntimeFilter],
    dtype: &DType,
) -> Option<PredicateExpr> {
    RuntimePredicate::admit(probes, dtype).map(|admitted| admitted.predicate)
}

#[cfg(feature = "vortex-write")]
fn plan_with_runtime_predicate(
    plan: &LocalVortexScanPlan,
    predicate: PredicateExpr,
    dtype: &DType,
) -> Result<LocalVortexScanPlan> {
    let expression = RuntimePredicate::compile(&predicate, dtype)?;
    Ok(RuntimePredicate {
        predicate,
        expression,
    }
    .apply(plan))
}

pub(super) fn empty_probe(
    dtype: &DType,
    residual_present: bool,
    probes: &[ProbeRuntimeFilter],
) -> bool {
    !residual_present
        && has_infallible_empty_build(probes, &mut |name| {
            dtype.as_struct_fields_opt()?.field(name)
        })
}

/// The reduced set of delivery obligations is valid only for this scan.
pub(super) struct ProbePlan {
    plan: LocalVortexScanPlan,
    exact: bool,
}

impl ProbePlan {
    fn remaining<'p>(&self, probes: &'p [ProbeRuntimeFilter]) -> &'p [ProbeRuntimeFilter] {
        if self.exact { &[] } else { probes }
    }
}

pub(super) enum FileProbe {
    Unchanged,
    Exclude,
    Membership,
    Narrow(Box<ProbePlan>),
}

impl FileProbe {
    pub(super) fn remaining<'p>(
        &self,
        probes: &'p [ProbeRuntimeFilter],
    ) -> &'p [ProbeRuntimeFilter] {
        match self {
            Self::Narrow(applied) => applied.remaining(probes),
            _ => probes,
        }
    }

    pub(super) fn assess(
        source: &PreparedVortexSource,
        plan: &LocalVortexScanPlan,
        residual_present: bool,
        probes: &[ProbeRuntimeFilter],
    ) -> Self {
        if probes.is_empty() {
            return Self::Unchanged;
        }
        if empty_probe(source.dtype(), residual_present, probes) {
            return Self::Exclude;
        }
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.source_probe_assessments += 1;
        });
        if let Some(runtime) = RuntimePredicate::admit(probes, source.dtype()) {
            use super::super::file_pruning::{RuntimePredicateUse, runtime_predicate_use};
            match runtime_predicate_use(source.file(), &runtime.predicate) {
                RuntimePredicateUse::Exclude => return Self::Exclude,
                RuntimePredicateUse::Filter => {
                    return Self::Narrow(Box::new(runtime.apply_probe(
                        plan,
                        probes,
                        source.dtype(),
                    )));
                }
                RuntimePredicateUse::Decline => {}
            }
        }
        if probes
            .iter()
            .any(|probe| probe.admitted_membership(source.dtype()).is_some())
        {
            Self::Membership
        } else {
            Self::Unchanged
        }
    }
}

#[cfg(feature = "vortex-write")]
pub(super) fn owned_plan<'p>(
    source: &crate::owned_array_source::OwnedArraySource,
    plan: &LocalVortexScanPlan,
    probes: &'p [ProbeRuntimeFilter],
) -> (Option<LocalVortexScanPlan>, &'p [ProbeRuntimeFilter]) {
    let Some(runtime) = RuntimePredicate::admit(probes, source.dtype()) else {
        return (None, probes);
    };
    let applied = runtime.apply_probe(plan, probes, source.dtype());
    let pending = applied.remaining(probes);
    (Some(applied.plan), pending)
}

// Relational binding sets a physical range only when no predicate or
// intervening operator can change the meaning of a source position.
fn requested_rows(plan: &LocalVortexScanPlan, available: u64) -> std::ops::Range<u64> {
    let start = (plan.source_order_offset as u64).min(available);
    let end = plan.source_order_limit.map_or(available, |count| {
        start.saturating_add(count as u64).min(available)
    });
    start..end
}

pub(super) fn run(
    path: &super::source_path::ScanPath<'_, '_>,
    prepared: &super::PreparedVortexRelational,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    let delivery = Delivery {
        fields: path.fields,
        columns: path.columns,
        residual: path.residual,
        probes: path.file_probe.remaining(&path.probes),
        batch_rows,
    };
    let fields = path.fields;
    let plan = path.plan;
    let mut apply = |array| {
        super::source_path::apply(path.steps.iter().rev().copied(), array, context, consume)
    };
    let mut accept = |array: ArrayRef, probes: &[ProbeRuntimeFilter]| {
        let mut counts = ScanBatchCounts::default();
        let result =
            Delivery { probes, ..delivery }.accept(&array, context, &mut counts, &mut apply);
        counts.merge_into(metrics)?;
        result
    };
    let scan_batches = scan_batch_rows(metrics, batch_rows);
    match path.source {
        ScanSource::File(index) => with_file(
            &prepared.sources[*index],
            path,
            context,
            metrics,
            0,
            |scan, range, context| {
                read_file_range(
                    &scan,
                    fields,
                    [Ok(range)],
                    context,
                    scan_batches,
                    &mut |array| accept(array, delivery.probes),
                )
            },
        ),
        ScanSource::Memory(projection) => {
            run_memory_scan(projection, plan, delivery, context, metrics, &mut |array| {
                accept(array, delivery.probes)
            })
        }
        #[cfg(feature = "vortex-write")]
        ScanSource::OwnedArray { index, .. } => {
            let owned = &prepared.owned_array_sources[*index].1;
            run_owned_array_with_probe_filters(
                owned,
                plan,
                delivery.residual.is_some(),
                true,
                delivery.probes,
                context,
                metrics,
                scan_batches,
                &mut accept,
            )
        }
        ScanSource::Batch { index, projection } => run_batch_scan(
            *index,
            projection,
            plan.pushdown_predicate.as_ref(),
            delivery,
            context,
            metrics,
            &mut apply,
        ),
    }?;
    path.finish(metrics)
}

fn run_memory_scan(
    projection: &crate::resident_memory_source::PreparedMemoryProjection,
    plan: &LocalVortexScanPlan,
    delivery: Delivery<'_>,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    accept: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    add(&metrics.scans_started, 1)?;
    let rows = requested_rows(plan, projection.source_rows() as u64);
    if rows.is_empty()
        || (delivery.residual.is_none()
            && has_infallible_empty_build(delivery.probes, &mut |name| {
                delivery
                    .fields
                    .iter()
                    .find(|(col, _)| col == name)
                    .map(|(_, dtype)| dtype.clone())
            }))
    {
        return Ok(());
    }
    add(&metrics.data_scans, 1)?;
    let mut sizing = Rows::from_fields(Owner::Scan, delivery.fields, SCAN_ROWS, 2, context)?;
    let mut start = usize::try_from(rows.start).map_err(vortex_error)?;
    let stop = usize::try_from(rows.end).map_err(vortex_error)?;
    while start < stop {
        let selected = sizing.select((stop - start) as u64, context)?;
        let end = start + selected.rows;
        accept(projection.execute_range(start..end, context)?)?;
        sizing.complete(selected, None, context);
        start = end;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_batch_scan(
    index: usize,
    projection: &crate::resident_memory_source::PreparedMemoryProjection,
    pushdown_predicate: Option<&PredicateExpr>,
    delivery: Delivery<'_>,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    let input = metrics
        .input
        .ok_or_else(|| super::batch_input::failed("streaming scan has no input provider"))?;
    let mandatory = pushdown_predicate.map(|pred| (pred, delivery.residual.is_none()));
    let mut sizing = Rows::from_fields(
        Owner::Scan,
        delivery.fields,
        scan_batch_rows(metrics, delivery.batch_rows),
        2,
        context,
    )?;
    input.run_with_probe_filters(
        index,
        mandatory,
        delivery.probes,
        delivery.residual.is_some(),
        context,
        metrics,
        &mut |status, source| {
            let mut counts = ScanBatchCounts::default();
            let result = delivery.accept_input(
                projection,
                status,
                source,
                &mut sizing,
                context,
                &mut counts,
                consume,
            );
            counts.merge_into(metrics)?;
            result
        },
    )
}

/// Bind a changed runtime predicate only for this scan. The prepared
/// operator keeps the projection and its credit through all joined readers.
fn file_input<'a>(
    source: &PreparedVortexSource,
    path: &'a super::source_path::ScanPath<'_, '_>,
    context: &NativeExecutionContext<'_>,
) -> Result<(&'a LocalVortexScanPlan, Arc<BoundScanExpressions>)> {
    let plan = match &path.file_probe {
        FileProbe::Narrow(updated) => &updated.plan,
        FileProbe::Exclude | FileProbe::Unchanged | FileProbe::Membership => path.plan,
    };
    let expressions = if let Some(first) = path.file_expressions {
        if matches!(path.file_probe, FileProbe::Narrow(_)) {
            let mut narrowed = BoundScanExpressions::bind_parts(
                source.dtype(),
                None,
                plan.filter.as_ref(),
                context.into(),
                vortex_error,
            )?;
            narrowed.projection.clone_from(&first.projection);
            Arc::new(narrowed)
        } else {
            Arc::clone(first)
        }
    } else {
        // A projected file kernel may have changed field order or folded
        // another predicate. Its input declaration still runs below the
        // original transforms, so only the declaration's binding is valid.
        Arc::new(BoundScanExpressions::bind(
            source.dtype(),
            plan,
            context.into(),
        )?)
    };
    #[cfg(feature = "native-plan-observation")]
    context.observe_physical(|work| {
        // A narrowed probe reuses its projection and binds a new predicate.
        work.file_scan.bound(
            &expressions,
            path.file_expressions.is_some(),
            matches!(path.file_probe, FileProbe::Narrow(_)),
        );
    })?;
    Ok((plan, expressions))
}

pub(super) struct FileScan {
    #[cfg(feature = "native-plan-observation")]
    predicate: bool,
    #[cfg(all(test, debug_assertions))]
    pages: Arc<super::super::native_relational_observation::FilePages>,
    scan: vortex::layout::scan::repeated_scan::RepeatedScan<ArrayRef>,
    filtered: Option<WorkCost>,
    chunks: Option<vortex::layout::layouts::chunked::ChunkedLayout>,
}

impl FileScan {
    /// Only an exact consumer can borrow physical groups. The layout
    /// retains its checked offset directory and reads no child payload.
    pub(super) fn align_groups(
        &mut self,
        source: &PreparedVortexSource,
        path: &super::source_path::ScanPath<'_, '_>,
        requested: usize,
        admission: &mut super::ranges::Admission,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        // A visible filter can already have a full page. Hidden inputs
        // require a separate grant before page_rows can return SCAN_ROWS.
        if self.page_rows(requested) != SCAN_ROWS
            || path.residual.is_some()
            || path.plan.residual_predicate.is_some()
            || !path.probes.is_empty()
            || !path.only_column_projections()
        {
            return Ok(());
        }
        let file = source.file();
        let Some(layout) = file
            .footer()
            .layout()
            .as_opt::<vortex::layout::layouts::chunked::Chunked>()
        else {
            return Ok(());
        };
        if admission.rows != layout.row_count() {
            return Ok(());
        }
        let lengths = (0..layout.nchildren()).map(|i| layout.child_row_count(i));
        if admission.align_pages(SCAN_ROWS as u64, lengths, context)? {
            self.chunks = Some(layout.clone());
        }
        Ok(())
    }

    pub(super) fn extents(
        &self,
        units: std::ops::Range<usize>,
        rows: std::ops::Range<u64>,
    ) -> impl Iterator<Item = Result<std::ops::Range<u64>>> + '_ {
        let chunks = self.chunks.as_ref();
        let indices = if chunks.is_some() { units } else { 0..1 };
        indices.map(move |i| {
            let Some(layout) = chunks else {
                return Ok(rows.clone());
            };
            if i >= layout.nchildren() {
                return Err(failed("native scan exceeds its admitted physical groups"));
            }
            let Some(vortex::layout::LayoutChildType::Chunk((_, start))) = layout.slot_type(i)
            else {
                return Err(failed("missing native chunk offset"));
            };
            let end = start
                .checked_add(layout.child_row_count(i))
                .filter(|end| *end <= layout.row_count())
                .ok_or_else(|| failed("native chunk outside the admitted row count"))?;
            Ok(start..end)
        })
    }

    pub(super) fn page_rows(&self, requested: usize) -> usize {
        if self.filtered.is_some() {
            SCAN_ROWS
        } else {
            requested
        }
    }
}

/// Use the provider's already bound projection and predicate dependencies.
/// A hidden input still participates in decode, even when delivery omits it.
/// A range is free to decline a larger page without changing the predicate.
pub(super) fn filtered_cost(
    path: &super::source_path::ScanPath<'_, '_>,
    dtype: &DType,
    pushed: Option<&[String]>,
    slots: u64,
    context: &NativeExecutionContext<'_>,
) -> Option<WorkCost> {
    if slots == 0 {
        return None;
    }
    let names = pushed.filter(|names| !names.is_empty())?;
    let fixed = |dtype: &DType| {
        matches!(dtype, DType::Primitive(p, _) if p.is_int()) || matches!(dtype, DType::Bool(_))
    };
    if path.residual.is_some()
        || path.plan.residual_predicate.is_some()
        || path.plan.source_order_offset != 0
        || path.plan.source_order_limit.is_some()
        || !path.probes.is_empty()
        || !path.only_column_projections()
        || !path.fields.iter().all(|(_, dtype)| fixed(dtype))
    {
        return None;
    }
    let mut cost = crate::native_work_sizing::fields_cost(path.fields, 2, context).ok()?;
    let fields = dtype.as_struct_fields_opt()?;
    for name in names {
        let physical = fields.try_field(name).ok()??;
        if !fixed(&physical) {
            return None;
        }
        if path.fields.iter().any(|(field, _)| field == name) {
            continue;
        }
        let hidden = crate::native_work_sizing::dtype_cost(&physical, 2, context).ok()?;
        cost.fixed_bytes = cost.fixed_bytes.checked_add(hidden.fixed_bytes)?;
        cost.bytes_per_unit = cost.bytes_per_unit.checked_add(hidden.bytes_per_unit)?;
    }
    // This grant covers the active readers and the ordered output they
    // may have to hold. Ordinary scan allocations still reserve separately.
    let bytes = cost
        .bytes_per_unit
        .checked_mul(SCAN_ROWS as u64)?
        .checked_add(cost.fixed_bytes)?
        .checked_mul(slots)?;
    crate::owned_buffers::has_headroom(context.memory(), bytes).then_some(cost)
}

pub(super) fn with_file(
    source: &PreparedVortexSource,
    path: &super::source_path::ScanPath<'_, '_>,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    filtered_slots: u64,
    read: impl FnOnce(FileScan, std::ops::Range<u64>, &NativeExecutionContext<'_>) -> Result<u64>,
) -> Result<()> {
    context.check_cancelled()?;
    let (plan, expressions) = file_input(source, path, context)?;
    let file = source.file();
    let observation = super::super::native_file_scan_evidence::Observation::file_bound_plan(
        file,
        plan,
        &expressions,
        shardloom_core::native_file_scan::NativeFileScanRoute::RelationalScan,
        context,
    )?;
    add(&metrics.scans_started, 1)?;
    let decision = if matches!(path.file_probe, FileProbe::Exclude) {
        Some(true)
    } else {
        expressions.exclusion(file, plan)?
    };
    if let Some(excluded) = decision {
        context.record_capability_decision(
            NativeIoCapability::RegionExclusion,
            if excluded {
                NativeIoDecisionOutcome::Executed
            } else {
                NativeIoDecisionOutcome::Declined
            },
            if excluded {
                NativeIoDecisionReason::ExclusionProved
            } else {
                NativeIoDecisionReason::ExclusionNotProved
            },
            NativeIoObservedWork {
                regions: Some(1),
                excluded_regions: Some(u64::from(excluded)),
                ..NativeIoObservedWork::default()
            },
        )?;
        if excluded {
            add(&metrics.scans_pruned, 1)?;
        }
    }
    let pruning_checks = u64::from(decision.is_some());
    let excluded = decision == Some(true);
    let range = requested_rows(plan, file.row_count());
    if excluded || range.is_empty() {
        // Validate the same file and aliases on both sides of the
        // observation without checking out an unused layout reader.
        return source.retained_session().with_admitted_sources_execution(
            std::slice::from_ref(source),
            context,
            |context| {
                observation.complete(source, context, 0, 0, pruning_checks, u64::from(excluded))
            },
        );
    }
    source.with_admitted_native_execution(context, |file, context| {
        add(&metrics.data_scans, 1)?;
        // Prepare once inside this generation's file lease, after exclusion.
        // All ranges borrow one immutable reader. Keep the bindings and split
        // metadata charged until the last submitted task has drained.
        let _split_metadata = context.memory().reserve(4096 + 2 * 16)?;
        let scan = file
            .scan()
            .map_err(crate::resident_session::native_error)?
            .with_ordered(true)
            .with_concurrency(1)
            .with_natural_splits([0, file.row_count()].into());
        let scan = expressions
            .apply(scan)
            .prepare()
            .map_err(crate::resident_session::native_error)?;
        #[cfg(all(test, debug_assertions))]
        let pages = Arc::new(super::super::native_relational_observation::FilePages::default());
        let filtered = filtered_cost(
            path,
            source.dtype(),
            observation.pushed_columns(),
            filtered_slots,
            context,
        );
        let delivered = read(
            FileScan {
                #[cfg(feature = "native-plan-observation")]
                predicate: expressions.filter.is_some(),
                #[cfg(all(test, debug_assertions))]
                pages: Arc::clone(&pages),
                scan,
                filtered,
                chunks: None,
            },
            range,
            context,
        )?;
        #[cfg(all(test, debug_assertions))]
        pages.publish();
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|work| {
            work.file_scan.preparations = work.file_scan.preparations.saturating_add(1);
        })?;
        observation.complete(source, context, delivered, 1, pruning_checks, 0)
    })
}

/// Drive a single bounded task at a time per admitted lane. Upstream stream
/// concurrency scales with host workers, beyond the request's active grant.
pub(super) fn read_file_range(
    scan: &FileScan,
    fields: &[(String, DType)],
    extents: impl IntoIterator<Item = Result<std::ops::Range<u64>>>,
    context: &NativeExecutionContext<'_>,
    scan_rows: usize,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<u64> {
    use crate::resident_session::native_error;

    let mut sizing = match scan.filtered {
        Some(cost) => Rows::from_cost(Owner::Scan, cost, scan_rows, 2),
        None => Rows::from_fields(Owner::Scan, fields, scan_rows, 2, context)?,
    };
    #[cfg(feature = "native-plan-observation")]
    let mut pages = crate::native_physical_observation::FileScan::default();
    #[cfg(feature = "native-plan-observation")]
    let mut output = crate::native_physical_observation::Layout::default();
    let mut delivered = 0_u64;
    for extent in extents {
        let range = extent?;
        let mut start = range.start;
        while start < range.end {
            context.check_cancelled()?;
            let selected = sizing.select(range.end - start, context)?;
            let end = start + selected.rows as u64;
            let mut tasks = scan.scan.execute(Some(start..end)).map_err(native_error)?;
            if tasks.len() != 1 {
                return Err(failed("native scan range changed its admitted task count"));
            }
            let task = tasks
                .pop()
                .ok_or_else(|| failed("native scan task is absent"))?;
            let page = context.runtime().block_on(task).map_err(native_error)?;
            #[cfg(feature = "native-plan-observation")]
            {
                pages.page(
                    end - start,
                    scan.predicate,
                    page.as_ref().map_or(0, |a| a.len() as u64),
                );
                if let Some(array) = &page {
                    output.merge(crate::native_physical_observation::describe(
                        array,
                        context.memory(),
                    ));
                }
            }
            #[cfg(all(test, debug_assertions))]
            scan.pages
                .page(end - start, page.as_ref().is_none_or(ArrayRef::is_empty));
            if let Some(array) = page {
                delivered = delivered
                    .checked_add(array.len() as u64)
                    .ok_or_else(|| failed("native scan delivered row count overflow"))?;
                consume(array)?;
            }
            sizing.complete_extent(selected, context);
            start = end;
        }
    }
    #[cfg(feature = "native-plan-observation")]
    context.observe_physical(|work| work.scan(pages, output))?;
    Ok(delivered)
}

#[cfg(feature = "vortex-write")]
#[allow(clippy::too_many_arguments)]
fn run_owned_array_with_probe_filters(
    owned: &crate::owned_array_source::OwnedArraySource,
    plan: &LocalVortexScanPlan,
    residual_present: bool,
    count_source_scan: bool,
    probe_filters: &[ProbeRuntimeFilter],
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    scan_batches: usize,
    accept: &mut dyn FnMut(ArrayRef, &[ProbeRuntimeFilter]) -> Result<()>,
) -> Result<()> {
    if empty_probe(owned.dtype(), residual_present, probe_filters) {
        if count_source_scan {
            add(&metrics.scans_started, 1)?;
        }
        return Ok(());
    }
    let (updated, pending) = owned_plan(owned, plan, probe_filters);
    let plan = updated.as_ref().unwrap_or(plan);
    with_owned(owned, plan, count_source_scan, context, metrics, || {
        read_owned_range(
            owned,
            plan,
            requested_rows(plan, owned.row_count()),
            context,
            scan_batches,
            &mut |array| accept(array, pending),
        )
    })
}

#[cfg(feature = "vortex-write")]
fn collect_pushable_conjuncts(
    expr: &super::native_relational_expression::Expression,
    aliases: &std::collections::BTreeMap<String, String>,
    dtype: &DType,
    out: &mut Vec<PredicateExpr>,
) {
    use super::native_relational_expression::Kind as ExprKind;
    if let ExprKind::Binary(left, shardloom_core::BinaryOp::And, right) = &expr.kind {
        collect_pushable_conjuncts(left, aliases, dtype, out);
        collect_pushable_conjuncts(right, aliases, dtype, out);
    } else if let Some((pred, false)) = super::provider::scan_predicate(expr, aliases, dtype, None)
    {
        out.push(pred);
    }
}

#[cfg(feature = "vortex-write")]
#[allow(clippy::too_many_arguments)]
pub(super) fn run_owned_source_pushdown(
    owned: &crate::owned_array_source::OwnedArraySource,
    filter: Option<&super::native_relational_expression::Expression>,
    probe_filters: &[ProbeRuntimeFilter],
    fields: &[(String, DType)],
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(bool, ArrayRef) -> Result<()>,
) -> Result<bool> {
    let mut filter_satisfied = filter.is_none();
    let mut plan = LocalVortexScanPlan::passthrough();
    if let Some(expr) = filter {
        let aliases: std::collections::BTreeMap<String, String> = fields
            .iter()
            .map(|(name, _)| (name.clone(), name.clone()))
            .collect();
        if let Some((pred, false)) =
            super::provider::scan_predicate(expr, &aliases, owned.dtype(), None)
        {
            plan = plan_with_runtime_predicate(&plan, pred, owned.dtype())?;
            filter_satisfied = true;
        } else if expr.is_infallible_for_join_pushdown(true) {
            let mut conjuncts = Vec::new();
            collect_pushable_conjuncts(expr, &aliases, owned.dtype(), &mut conjuncts);
            if let Some(first) = conjuncts
                .into_iter()
                .reduce(|a, b| super::provider::conjoin(Some(a), b))
            {
                plan = plan_with_runtime_predicate(&plan, first, owned.dtype())?;
            }
        }
    }
    if plan.pushdown_predicate.is_none() && probe_filters.is_empty() {
        return Ok(false);
    }
    let scan_batches = scan_batch_rows(metrics, batch_rows);
    let mut accept = |array: ArrayRef, pending: &[ProbeRuntimeFilter]| {
        if array.len() > SCAN_ROWS {
            return Err(failed("scan exceeded its admitted batch size"));
        }
        let mask = apply_membership_mask(&array, pending, None, context)?.into_mask();
        LocalSelection::from_mask(&mask, context)?.for_each_batch(
            &array,
            fields,
            batch_rows,
            context,
            &mut |filtered| consume(filter_satisfied, filtered),
        )
    };
    run_owned_array_with_probe_filters(
        owned,
        &plan,
        !filter_satisfied,
        false,
        probe_filters,
        context,
        metrics,
        scan_batches,
        &mut accept,
    )?;
    Ok(true)
}

#[cfg(feature = "vortex-write")]
pub(super) fn read_owned_range(
    source: &crate::owned_array_source::OwnedArraySource,
    plan: &LocalVortexScanPlan,
    range: std::ops::Range<u64>,
    context: &NativeExecutionContext<'_>,
    scan_rows: usize,
    accept: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<(u64, u64)> {
    use vortex::layout::scan::split_by::SplitBy;
    let (mut scan, scan_stats) = source.scan_with_stats(context.native_session());
    scan = scan
        .with_ordered(true)
        .with_row_range(range)
        .with_concurrency(1)
        .with_split_by(SplitBy::RowCount(scan_rows.max(1)));
    if let Some(filter) = &plan.filter {
        let bound = filter
            .bind(source.dtype())
            .and_then(|expr| expr.optimize_recursive())
            .map_err(vortex_error)?;
        scan = scan.with_filter(bound);
    }
    if let Some(projection) = &plan.projection {
        let bound = projection
            .bind(source.dtype())
            .and_then(|expr| expr.optimize_recursive())
            .map_err(vortex_error)?;
        scan = scan.with_projection(bound);
    }
    let mut delivered = 0_u64;
    let iter = scan
        .into_array_iter(context.runtime())
        .map_err(vortex_error)?;
    for chunk in iter {
        context.check_cancelled()?;
        let array = chunk.map_err(vortex_error)?;
        if !array.is_empty() {
            delivered = delivered
                .checked_add(array.len() as u64)
                .ok_or_else(|| failed("owned array scan delivered row count overflow"))?;
            accept(array)?;
        }
    }
    Ok((delivered, scan_stats.excluded_zones()))
}

#[cfg(feature = "vortex-write")]
pub(super) fn with_owned(
    source: &crate::owned_array_source::OwnedArraySource,
    plan: &LocalVortexScanPlan,
    count_source_scan: bool,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    read: impl FnOnce() -> Result<(u64, u64)>,
) -> Result<()> {
    if count_source_scan {
        add(&metrics.scans_started, 1)?;
    }
    if requested_rows(plan, source.row_count()).is_empty() {
        return Ok(());
    }
    let (delivered, pruned_splits) = read()?;
    if plan.filter.is_some() && source.has_zone_maps() {
        let regions = source.row_count().div_ceil(8192);
        debug_assert!(pruned_splits <= regions);
        context.record_capability_decision(
            NativeIoCapability::RegionExclusion,
            if pruned_splits > 0 {
                NativeIoDecisionOutcome::Executed
            } else {
                NativeIoDecisionOutcome::Declined
            },
            if pruned_splits > 0 {
                NativeIoDecisionReason::ExclusionProved
            } else {
                NativeIoDecisionReason::ExclusionNotProved
            },
            NativeIoObservedWork {
                regions: Some(regions),
                excluded_regions: Some(pruned_splits),
                ..NativeIoObservedWork::default()
            },
        )?;
    }
    if count_source_scan && pruned_splits > 0 {
        add(&metrics.scans_pruned, pruned_splits)?;
    }
    if count_source_scan && (delivered > 0 || pruned_splits == 0) {
        add(&metrics.data_scans, 1)?;
    }
    Ok(())
}

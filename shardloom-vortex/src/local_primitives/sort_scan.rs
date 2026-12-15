//! One source loop from file pruning to ordered payload delivery.

use super::{
    LocalVortexRowsScan, Result, VortexLocalPrimitiveEmbeddedLayoutReport as Layout,
    bind_vortex_scan_expr,
    completed_result::CompletedRows,
    file_pruning,
    parallel_sort_topk::State,
    partition_file::Source,
    result_batch::Rows,
    select_sort_rows_with_tie_policy,
    sort_input::{Plan, failed},
    sort_materialized_rows, sort_memory,
    sort_payload::{self, Delivery},
    sort_report, sort_spill, vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use vortex::{array::ArrayRef, layout::scan::scan_builder::ScanBuilder};

pub(super) struct Observed {
    pub(super) layout: Layout,
    pub(super) filter: bool,
    pub(super) projection: bool,
    pub(super) rewrites: Vec<String>,
    pub(super) splits: &'static str,
}

fn configure(
    mut scan: ScanBuilder<ArrayRef>,
    plan: &Plan<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<(ScanBuilder<ArrayRef>, &'static str)> {
    let mut scan_split_policy = "vortex_layout";
    // Input scheduling and bounded output delivery have separate owners.
    // Reuse the provider's bounded layout splits when the current allocation
    // has scratch headroom; small grants retain the existing 2048-row input.
    // This is a planning estimate. Exact candidate and UTF8 scratch leases
    // below remain authoritative; provider decoding is not an RSS guarantee.
    if plan.streaming {
        let splits = scan.full_file_splits().map_err(vortex_error)?;
        let maximum_rows = splits
            .windows(2)
            .map(|pair| pair[1] - pair[0])
            .max()
            .unwrap_or(0);
        let maximum_rows = usize::try_from(maximum_rows).unwrap_or(usize::MAX);
        let scratch_headroom =
            sort_memory::scalar_scratch_bytes(maximum_rows, plan.keys.columns.len())
                .saturating_mul(4);
        let use_layout = {
            let memory = context.memory().snapshot();
            memory.limit_bytes.saturating_sub(memory.reserved_bytes) >= scratch_headroom
        };
        if use_layout {
            scan = scan.with_natural_splits(splits.into());
            scan_split_policy = "vortex_layout_with_scratch_headroom";
        } else {
            scan = scan.with_split_by(vortex::layout::scan::split_by::SplitBy::RowCount(2048));
            scan_split_policy = "fixed_2048_for_scratch_headroom";
        }
    }
    scan = scan.with_concurrency(plan.policy.scan_concurrency_per_worker());

    Ok((scan, scan_split_policy))
}

fn scan_files(
    sources: &[Source<'_>],
    plan: &Plan<'_>,
    context: &NativeExecutionContext<'_>,
    state: &mut State,
    mut spill: Option<&mut sort_spill::NumericSortSpill>,
) -> Result<Observed> {
    let pool = if plan.workers >= 2 {
        context.shared_compute_pool(plan.workers)?
    } else {
        None
    };
    let mut observed = Observed {
        layout: Layout::partitioned(),
        filter: false,
        projection: false,
        rewrites: Vec::new(),
        splits: "not_scanned",
    };
    for (partition, source) in sources.iter().enumerate() {
        context.check_cancelled()?;
        let file = source.file.as_ref();
        let binding = plan.bind(file.dtype())?;
        observed.filter |= binding.filter.is_some();
        observed.projection |= binding.projection.is_some();
        for name in &binding.embedded_derived_column_rewrites {
            if !observed.rewrites.contains(name) {
                observed.rewrites.push(name.clone());
            }
        }
        let mut layout = Layout::from_file(
            file,
            plan.request.kind,
            binding.filter.is_some(),
            binding.projection.is_some(),
        );
        #[cfg(unix)]
        let observation = super::native_file_scan_evidence::Observation::file_plan(
            file,
            &binding,
            shardloom_core::native_file_scan::NativeFileScanRoute::Sort,
            context,
        )?;
        if let Some(filter) = &binding.filter {
            let pruned = file_pruning::can_prune_file_with_predicate(
                file,
                filter,
                binding.pushdown_predicate.as_ref(),
            )?;
            layout.mark_pruning_consulted(pruned)?;
        }
        let pruned = layout.metadata_pruned_entire_input;
        let rows = if pruned {
            0
        } else {
            let mut scan = file.scan().map_err(vortex_error)?.with_ordered(true);
            if let Some(filter) = &binding.filter {
                scan = scan.with_filter(bind_vortex_scan_expr(file, filter)?);
            }
            if let Some(projection) = &binding.projection {
                scan = scan.with_projection(bind_vortex_scan_expr(file, projection)?);
            }
            let (scan, splits) = configure(scan, plan, context)?;
            observed.splits = match observed.splits {
                "not_scanned" => splits,
                previous if previous == splits => previous,
                _ => "mixed",
            };
            state.scan(
                scan,
                context.runtime(),
                context.native_session(),
                context,
                source.uri,
                partition,
                &plan.keys,
                plan.workers,
                pool.as_ref(),
                spill.as_deref_mut(),
            )?
        };
        #[cfg(unix)]
        observation.complete_path(
            source.path,
            context,
            rows as u64,
            u64::from(!pruned),
            u64::from(layout.metadata_first_pruning_consulted),
            u64::from(pruned),
        )?;
        #[cfg(not(unix))]
        let _ = rows;
        if sources.len() == 1 {
            observed.layout = layout;
        } else {
            observed.layout.merge_partition(&layout)?;
        }
    }
    Ok(observed)
}

#[allow(clippy::too_many_lines)]
pub(super) fn execute(
    plan: Plan<'_>,
    sources: &[Source<'_>],
    context: &NativeExecutionContext<'_>,
    mut spill: Option<sort_spill::NumericSortSpill>,
    output: Option<&mut CompletedRows<'_>>,
) -> Result<LocalVortexRowsScan> {
    #[cfg(unix)]
    let spill_source_generation = spill
        .as_ref()
        .map(|_| {
            context
                .path_source_identity(sources[0].path)?
                .ok_or_else(|| failed("spill requires a held source generation"))
        })
        .transpose()?;
    #[cfg(not(unix))]
    let spill_source_generation: Option<sort_spill::SortSourceGeneration> = None;
    let mut state = State {
        grant: spill
            .is_none()
            .then(|| context.memory().reserve(64 * 1024))
            .transpose()?,
        candidates: Vec::with_capacity(
            spill
                .as_ref()
                .map_or(0, sort_spill::NumericSortSpill::capacity_rows),
        ),
        ..State::default()
    };
    let observed = scan_files(sources, &plan, context, &mut state, spill.as_mut())?;
    context.check_cancelled()?;
    let spill_report = if let Some(spill) = spill {
        if let Some(generation) = &spill_source_generation {
            generation.validate()?;
        }
        let (selected, report) = spill.finish(
            &mut state.candidates,
            plan.sort.offset,
            plan.bounds.limit,
            context.runtime(),
            context.native_session(),
        )?;
        state.candidates = selected;
        Some(report)
    } else {
        sort_materialized_rows(
            &mut state.candidates,
            &plan.sort.order_by,
            &plan.keys.order_indices,
            plan.sort.tie_policy,
        );
        None
    };
    let selected = if spill_report.is_some() {
        state.candidates.iter().collect::<Vec<_>>()
    } else {
        select_sort_rows_with_tie_policy(
            &state.candidates,
            &plan.keys.order_indices,
            plan.sort.offset,
            plan.bounds.limit,
            plan.sort.tie_policy,
        )
    };
    #[cfg(test)]
    if spill_source_generation.is_some() {
        sort_spill::before_materialization_test_hook();
    }
    if let Some(generation) = &spill_source_generation {
        generation.validate()?;
    }
    let native_output = output.is_some();
    let (rows, delivery) = if let Some(indices) = &plan.output_indices {
        let rows = Rows::from_fn(output, &plan.outputs, selected.len(), |row, column| {
            selected[row]
                .values
                .get(indices[column])
                .map(super::result_batch::Value::from)
                .ok_or_else(|| failed("output column is absent"))
        })?;
        (rows, Delivery::default())
    } else {
        sort_payload::deliver(
            sources,
            &plan.outputs,
            &selected,
            context.runtime(),
            plan.policy.scan_concurrency_per_worker(),
            context,
            output,
        )?
    };
    if let Some(generation) = &spill_source_generation {
        generation.validate()?;
    }
    context.check_cancelled()?;
    sort_report::finish(
        plan,
        sources[0].uri,
        state,
        observed,
        rows,
        &delivery,
        spill_report,
        native_output,
    )
}

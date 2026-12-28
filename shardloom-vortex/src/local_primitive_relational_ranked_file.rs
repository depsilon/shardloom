//! File admission and delivery for shared bounded ranking. The key scan
//! carries Vortex's absolute row index through the ordinary range reduction.
//! The second scan only reads non-key columns in increasing source order.

use super::{
    Consumer, DType, NativeExecutionContext, Node, NodeKind, PreparedVortexRelational,
    RankedConsumer, Result, ScanSource, add, failed, native_relational_sort,
    sparse_integer_payload, vortex_error,
};
use crate::local_primitives::{
    LocalVortexScanPlan, native_file_scan_evidence::Observation, scan_plan, sort_payload,
};
use shardloom_core::native_file_scan::NativeFileScanRoute;

pub(super) fn may_defer(plan: &LocalVortexScanPlan, spec: &native_relational_sort::Spec) -> bool {
    plan.filter.is_none()
        && plan.pushdown_predicate.is_none()
        && plan.residual_predicate.is_none()
        && plan.source_order_limit.is_none()
        && plan.source_order_offset == 0
        && plan.embedded_derived_column_rewrites.is_empty()
        && spec
            .fields
            .iter()
            .all(|(_, dtype)| matches!(dtype, DType::Primitive(ptype, _) if ptype.is_int()))
}

/// The sparse-index planner can choose natural splits when neighboring
/// winners are too dense for exact ranges. Bound both choices up front.
fn selection_credit(
    rows: u64,
    winners: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<shardloom_exec::live_memory::MemoryLease>> {
    let chunks = rows.div_ceil(super::super::scan::SCAN_ROWS as u64);
    let bytes = chunks
        .saturating_mul(32)
        .saturating_add((winners as u64).saturating_mul(48))
        .saturating_add(4096);
    if !crate::owned_buffers::has_headroom(context.memory(), bytes) {
        return Ok(None);
    }
    context.memory().try_reserve(bytes)
}

impl Consumer<'_, '_> {
    pub(super) fn read_file(
        &mut self,
        prepared: &PreparedVortexRelational,
        scan: &NodeKind,
        keys: &[String],
        prefix: usize,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<bool> {
        let NodeKind::Scan {
            source: ScanSource::File(index),
            source_uri,
            ..
        } = scan
        else {
            return Err(failed("ranked scan lost its file source"));
        };
        let source = &prepared.sources[*index];
        let fields = source.dtype().as_struct_fields();
        let mut projected = Vec::with_capacity(self.rank_spec.names.len());
        let mut payload = Vec::new();
        for (index, (name, dtype)) in self.output_spec.fields.iter().enumerate() {
            let physical = self.program.physical_at(index)?;
            if fields.field(physical).as_ref() != Some(dtype) {
                return Ok(false);
            }
            if self.output_spec.names.contains(name) {
                projected.push((name.clone(), physical.to_owned()));
            } else if !keys.iter().chain(&payload).any(|column| column == physical) {
                payload.push(physical.to_owned());
            }
        }
        let rows = source.file().row_count();
        if !sparse_integer_payload(
            u128::from(rows),
            keys.len() + payload.len(),
            keys.len(),
            prefix,
        ) {
            return Ok(false);
        }
        // Charge the strict selection, its split directory and temporary
        // ranges. Reject optional metadata before either scan has opened.
        let Some(_selection) = selection_credit(rows, prefix, context)? else {
            return Ok(false);
        };
        let mut plan = scan_plan::bound_projection(source.dtype(), keys.to_vec());
        plan.projection = Some(scan_plan::located_projection(
            projected.into_iter(),
            self.position_name,
        ));
        let input = Node {
            fields: self.rank_spec.fields.clone(),
            kind: NodeKind::Scan {
                source: ScanSource::File(*index),
                source_uri: source_uri.clone(),
                predicate: None,
                finite_float_predicate: false,
                file_expressions: None,
                plan: Box::new(plan),
                columns: self
                    .rank_spec
                    .fields
                    .iter()
                    .map(|(name, _)| name.clone())
                    .collect(),
                residual: None,
            },
        };
        let rank = self
            .rank
            .as_mut()
            .ok_or_else(|| failed("ranked file lost its prefix"))?;
        prepared.build_prefix(&input, context, self.metrics, batch_rows, None, rank)?;
        let selected = self.select(context, true)?;
        if selected.last().is_some_and(|row| *row >= rows) {
            return Err(failed("ranked source position exceeds the file"));
        }
        if selected.is_empty() {
            self.complete()?;
        } else {
            self.read_winners(source, payload, context)?;
        }
        Ok(true)
    }

    fn read_winners(
        &mut self,
        source: &crate::resident_session::PreparedVortexSource,
        payload: Vec<String>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        source.with_admitted_native_execution(context, |file, context| {
            let selected = crate::resident_session::segment_prefetch::SelectedFile::new(
                source.held_file_path()?,
                file,
                context,
            )?;
            let file = selected.select(&payload, &self.positions.values, context)?;
            let plan = scan_plan::bound_projection(file.dtype(), payload);
            let expressions =
                scan_plan::BoundScanExpressions::bind(file.dtype(), &plan, context.into())?;
            let proof = Observation::file_bound_plan(
                file,
                &plan,
                &expressions,
                NativeFileScanRoute::SortPayload,
                context,
            )?;
            add(&self.metrics.scans_started, 1)?;
            let scan = sort_payload::selected_scan(
                file,
                self.positions.values.iter().copied(),
                1,
                super::super::scan::SCAN_ROWS,
            )?;
            let mut iter = expressions
                .apply(scan)
                .into_array_iter(context.runtime())
                .map_err(vortex_error)?;
            add(&self.metrics.data_scans, 1)?;
            loop {
                context.check_cancelled()?;
                let Some(array) = iter.next() else { break };
                context.check_cancelled()?;
                let array = array.map_err(vortex_error)?;
                if array.is_empty() {
                    continue;
                }
                let first = *self
                    .positions
                    .values
                    .get(self.delivered)
                    .ok_or_else(|| failed("ranked file returned extra payload rows"))?;
                self.payload(&array, first, true, context)?;
            }
            self.complete()?;
            proof.complete(source, context, self.delivered as u64, 1, 0, 0)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;

    #[test]
    fn ranked_selection_respects_directory_pressure_and_releases_credits() {
        let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let memory = context.memory();
                let before = memory.snapshot().reserved_bytes;
                let credit = selection_credit(131_089, 34, context)?.expect("sparse directory");
                assert!(memory.snapshot().reserved_bytes > before);
                drop(credit);
                assert_eq!(memory.snapshot().reserved_bytes, before);
                let pressure = memory.reserve(memory.snapshot().limit_bytes - before - 4096)?;
                assert!(selection_credit(131_089, 34, context)?.is_none());
                drop(pressure);
                assert!(selection_credit(u64::MAX, 34, context)?.is_none());
                assert_eq!(memory.snapshot().reserved_bytes, before);
                Ok(())
            })
            .unwrap();
    }
}

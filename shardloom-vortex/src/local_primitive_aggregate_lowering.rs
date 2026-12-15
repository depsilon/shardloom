//! Immutable aggregate rewrite/projection lowering, independent of a runtime.
//! Reuse bound expressions for a matching dtype and check each file's statistics.

use super::{
    AggregateEmbeddedDerivedRewrite, LocalVortexScanPlan, Result, VortexQueryPrimitiveRequest,
    VortexSimpleAggregateRequest, append_predicate_columns, projection_scan_plan,
    required_simple_aggregate, rewrite_simple_aggregate_for_embedded_derived_columns,
};
use shardloom_plan::ProjectionRequest;
use vortex::array::dtype::DType;

pub(super) struct AggregateLowering {
    pub(super) aggregate: VortexSimpleAggregateRequest,
    pub(super) plan: LocalVortexScanPlan,
    pub(super) expressions: super::scan_plan::BoundScanExpressions,
}

impl AggregateLowering {
    /// Admission can inspect a fresh state template without reopening the
    /// source or repeating input rewrites. Kernels still own execution state.
    pub(super) fn worker_states(
        &self,
        limit: Option<usize>,
        envelope: super::VortexLocalPrimitiveResourceEnvelope,
        late_pair: bool,
    ) -> Result<super::GroupedAggregateStates<'_>> {
        super::GroupedAggregateStates::new_with_resource_envelope(
            &self.aggregate,
            limit,
            &self.plan.projected_columns,
            late_pair,
            false,
            envelope,
            None,
        )
    }

    /// File expressions depend on the physical types. Reuse a matching
    /// schema's plan and revalidate every dependency for a different schema.
    pub(super) fn partition_plan<'a>(
        &'a self,
        first: &DType,
        dtype: &DType,
        kind: super::VortexQueryPrimitiveKind,
    ) -> Result<std::borrow::Cow<'a, LocalVortexScanPlan>> {
        use std::borrow::Cow;
        if first == dtype {
            return Ok(Cow::Borrowed(&self.plan));
        }
        let projection = ProjectionRequest::columns(self.aggregate.projected_columns());
        let mut plan = projection_scan_plan(dtype, &projection, kind)?;
        if plan.projected_columns != self.plan.projected_columns {
            return Err(shardloom_core::ShardLoomError::InvalidOperation(
                "partitioned local Vortex aggregate saw inconsistent projected columns; no fallback execution was attempted".into(),
            ));
        }
        plan.bind_file_predicate(self.plan.pushdown_predicate.clone(), dtype, kind)?;
        plan.embedded_derived_column_rewrites
            .clone_from(&self.plan.embedded_derived_column_rewrites);
        Ok(Cow::Owned(plan))
    }

    pub(super) fn annotate_scan(&self, scan: &mut super::LocalVortexAggregateScan) {
        // Report the exact rewritten field contract supplied to this provider,
        // separately from output aliases and observed payload/read counters.
        // Pruning can avoid some/all physical I/O; a field list is not a byte
        // observation or evidence that every listed column was decoded.
        let mut predicate_columns = Vec::new();
        if let Some(predicate) = &self.plan.pushdown_predicate {
            append_predicate_columns(predicate, &mut predicate_columns);
        }
        scan.scan_columns = Some(super::VortexLocalPrimitiveScanColumns {
            projection_columns: self.plan.projected_columns.clone(),
            predicate_columns: predicate_columns
                .iter()
                .map(|column| column.as_str().to_owned())
                .collect(),
            metadata_completed: scan.metadata_completed,
        });
    }

    /// Isolated lowering fixtures have no session or file owner.
    #[cfg(test)]
    pub(super) fn new(
        request: &VortexQueryPrimitiveRequest,
        dtype: &DType,
        envelope: super::VortexLocalPrimitiveResourceEnvelope,
    ) -> Result<Self> {
        let memory =
            shardloom_exec::live_memory::LiveMemoryPool::new(envelope.memory_budget_bytes)?;
        Self::bind(request, dtype, envelope, (&memory).into())
    }

    pub(super) fn bind(
        request: &VortexQueryPrimitiveRequest,
        dtype: &DType,
        envelope: super::VortexLocalPrimitiveResourceEnvelope,
        scope: crate::native_payload_schema::Scope<'_>,
    ) -> Result<Self> {
        let rewrite =
            if super::triple_count_workers::preserve_raw_minute_input(request, dtype, envelope) {
                AggregateEmbeddedDerivedRewrite {
                    aggregate: required_simple_aggregate(request)?.clone(),
                    predicate: request.predicate.clone(),
                    rewritten_columns: Vec::new(),
                }
            } else {
                rewrite_simple_aggregate_for_embedded_derived_columns(
                    dtype,
                    required_simple_aggregate(request)?,
                    request.predicate.as_ref(),
                )?
            };
        let projection = ProjectionRequest::columns(rewrite.aggregate.projected_columns());
        let mut plan = projection_scan_plan(dtype, &projection, request.kind)?;
        plan.bind_file_predicate(rewrite.predicate, dtype, request.kind)?;
        plan.embedded_derived_column_rewrites = rewrite.rewritten_columns;
        let expressions = super::scan_plan::BoundScanExpressions::bind(dtype, &plan, scope)?;
        Ok(Self {
            expressions,
            aggregate: rewrite.aggregate,
            plan,
        })
    }
}

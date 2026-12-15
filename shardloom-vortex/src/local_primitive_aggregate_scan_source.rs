//! Source selection only; all aggregate lowering, updates and finalization stay shared.

use super::{
    Result, VortexLocalPrimitiveEmbeddedLayoutReport, VortexQueryPrimitiveKind, vortex_error,
};
#[cfg(unix)]
use super::{SimpleAggregateStates, VortexQueryPrimitiveRequest, footer_aggregate};
use vortex::{
    array::dtype::DType,
    error::VortexResult,
    expr::{BoundExpression, Expression},
    file::VortexFile,
    session::VortexSession,
};

#[path = "local_primitive_aggregate_scan_evidence.rs"]
mod evidence;
#[cfg(unix)]
pub(super) use evidence::FileEvidence;
use evidence::Scan;

#[derive(Clone, Copy)]
pub(super) enum AggregateScanSource<'a> {
    File(&'a VortexFile),
    #[cfg(unix)]
    ObservedFile(&'a VortexFile, &'a FileEvidence<'a>),
    #[cfg(all(feature = "vortex-write", unix))]
    Owned(&'a crate::owned_array_source::OwnedArraySource),
}

impl<'a> AggregateScanSource<'a> {
    pub(super) fn dtype(&self) -> &DType {
        match self {
            Self::File(file) => file.dtype(),
            #[cfg(unix)]
            Self::ObservedFile(file, _) => file.dtype(),
            #[cfg(all(feature = "vortex-write", unix))]
            Self::Owned(source) => source.dtype(),
        }
    }

    #[cfg(unix)]
    pub(super) fn held(file: &'a VortexFile, evidence: Option<&'a FileEvidence<'a>>) -> Self {
        match evidence {
            Some(evidence) => Self::ObservedFile(file, evidence),
            None => Self::File(file),
        }
    }

    pub(super) fn row_count(self) -> u64 {
        match self {
            Self::File(file) => file.row_count(),
            #[cfg(unix)]
            Self::ObservedFile(file, _) => file.row_count(),
            #[cfg(all(feature = "vortex-write", unix))]
            Self::Owned(source) => source.row_count(),
        }
    }

    pub(super) fn scan(self, session: &VortexSession) -> VortexResult<Scan<'a>> {
        let _ = session; // File-only feature builds use their retained file session.
        let scan = match self {
            Self::File(file) => file.scan(),
            #[cfg(unix)]
            Self::ObservedFile(file, _) => file.scan(),
            #[cfg(all(feature = "vortex-write", unix))]
            Self::Owned(source) => Ok(source.scan(session)),
        }?;
        Ok(Scan::new(scan, self))
    }

    pub(super) fn bind(self, expr: &Expression) -> Result<BoundExpression> {
        super::scan_plan::bind_expression(self.dtype(), expr).map_err(vortex_error)
    }

    /// Reopen the same projection for exact verification. Retained keys
    /// narrow the read only when the provider accepts the full conjunction.
    /// The state still checks membership on every row it receives.
    pub(super) fn rescan(
        self,
        session: &VortexSession,
        lowering: &'a super::aggregate_lowering::AggregateLowering,
        kind: VortexQueryPrimitiveKind,
        concurrency: usize,
        retained: Option<super::PredicateExpr>,
    ) -> Result<Scan<'a>> {
        let plan = &lowering.plan;
        let scan = self.scan(session).map_err(vortex_error)?;
        let narrowed = retained.and_then(|keys| {
            let key_expr = super::predicate_to_vortex_expr(&keys, self.dtype(), kind).ok()?;
            let expr = match (&plan.pushdown_predicate, &plan.filter) {
                (Some(original), Some(filter))
                    if super::predicate_conjunct_cost_rank(&keys)
                        < super::predicate_conjunct_cost_rank(original) =>
                {
                    vortex::expr::and(key_expr, filter.clone())
                }
                (_, Some(filter)) => vortex::expr::and(filter.clone(), key_expr),
                (_, None) => key_expr,
            };
            self.bind(&expr).ok()
        });
        Ok(Self::configure_scan(
            scan,
            plan,
            &lowering.expressions,
            narrowed,
            concurrency,
        ))
    }

    pub(super) fn configure_scan(
        mut scan: Scan<'a>,
        plan: &'a super::LocalVortexScanPlan,
        expressions: &super::scan_plan::BoundScanExpressions,
        selected: Option<BoundExpression>,
        concurrency: usize,
    ) -> Scan<'a> {
        // A changed runtime predicate belongs to its own pass. The
        // ordinary predicate and projection belong to the admitted schema.
        if let Some(filter) = selected.or_else(|| expressions.filter.clone()) {
            scan = scan.with_filter(filter);
        }
        if let Some(projection) = &expressions.projection {
            scan = scan.with_projection(projection.clone());
        }
        scan.with_residual_evidence(plan.residual_predicate.as_ref())
            .with_concurrency(concurrency)
    }

    pub(super) fn scan_reusing_text(
        self,
        session: &VortexSession,
        lowering: &super::aggregate_lowering::AggregateLowering,
        memory: Option<&shardloom_exec::live_memory::LiveMemoryPool>,
        cancellation: Option<&shardloom_exec::compute_pool::CancellationToken>,
    ) -> VortexResult<(
        Scan<'a>,
        Option<std::sync::Arc<super::text_scan_reuse::Stats>>,
    )> {
        let reused = match self {
            Self::File(file) => super::text_scan_reuse::admit(
                file,
                &lowering.plan,
                lowering.plan.pushdown_predicate.as_ref(),
                memory,
                cancellation,
            )?,
            #[cfg(unix)]
            Self::ObservedFile(file, _) => super::text_scan_reuse::admit(
                file,
                &lowering.plan,
                lowering.plan.pushdown_predicate.as_ref(),
                memory,
                cancellation,
            )?,
            #[cfg(all(feature = "vortex-write", unix))]
            Self::Owned(_) => None,
        };
        if let Some((scan, stats)) = reused {
            return Ok((Scan::new(scan, self), Some(stats)));
        }
        Ok((self.scan(session)?, None))
    }

    pub(super) fn can_prune(
        self,
        expr: &BoundExpression,
        predicate: Option<&crate::local_primitives::PredicateExpr>,
    ) -> Result<Option<bool>> {
        match self {
            Self::File(file) => {
                crate::local_primitives::file_pruning::can_prune_file_with_predicate(
                    file, expr, predicate,
                )
                .map(Some)
            }
            #[cfg(unix)]
            Self::ObservedFile(file, evidence) => {
                let excluded =
                    crate::local_primitives::file_pruning::can_prune_file_with_predicate(
                        file, expr, predicate,
                    )?;
                evidence.pruning(excluded).map_err(vortex_error)?;
                Ok(Some(excluded))
            }
            #[cfg(all(feature = "vortex-write", unix))]
            Self::Owned(_) => Ok(None),
        }
    }

    pub(super) fn plan_layout(
        self,
        kind: VortexQueryPrimitiveKind,
        plan: &super::LocalVortexScanPlan,
        expressions: &super::BoundScanExpressions,
    ) -> Result<VortexLocalPrimitiveEmbeddedLayoutReport> {
        let mut layout = self.embedded_layout(
            kind,
            expressions.filter.is_some(),
            expressions.projection.is_some(),
        );
        if let Some(filter) = expressions.footer_filter()
            && let Some(excluded) = self.can_prune(filter, plan.pushdown_predicate.as_ref())?
        {
            layout.mark_pruning_consulted(excluded)?;
        }
        Ok(layout)
    }

    pub(super) fn embedded_layout(
        self,
        kind: VortexQueryPrimitiveKind,
        filter: bool,
        projection: bool,
    ) -> VortexLocalPrimitiveEmbeddedLayoutReport {
        match self {
            Self::File(file) => {
                VortexLocalPrimitiveEmbeddedLayoutReport::from_file(file, kind, filter, projection)
            }
            #[cfg(unix)]
            Self::ObservedFile(file, _) => {
                VortexLocalPrimitiveEmbeddedLayoutReport::from_file(file, kind, filter, projection)
            }
            #[cfg(all(feature = "vortex-write", unix))]
            Self::Owned(_) => {
                let mut report = VortexLocalPrimitiveEmbeddedLayoutReport::not_available();
                report.status = "owned_array_source_no_file_layout".into();
                report
            }
        }
    }

    #[cfg(unix)]
    pub(super) fn complete(
        self,
        request: &VortexQueryPrimitiveRequest,
        states: &mut SimpleAggregateStates,
    ) -> Result<Option<footer_aggregate::Completion>> {
        match self {
            Self::File(file) => footer_aggregate::complete(file, request, states),
            Self::ObservedFile(file, _) => footer_aggregate::complete(file, request, states),
            #[cfg(feature = "vortex-write")]
            // Footer completion carries persisted-file proof fields. An owned
            // array must not fabricate those fields from its in-memory length.
            Self::Owned(_) => Ok(None),
        }
    }

    #[cfg(unix)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn complete_regions(
        self,
        request: &VortexQueryPrimitiveRequest,
        lowering: &super::aggregate_lowering::AggregateLowering,
        states: &mut SimpleAggregateStates,
        session: &VortexSession,
        runtime: &impl vortex::io::runtime::BlockingRuntime,
        cancellation: Option<&shardloom_exec::compute_pool::CancellationToken>,
    ) -> Result<Option<super::regional_aggregate::Plan>> {
        match self {
            Self::File(file) | Self::ObservedFile(file, _) => super::regional_aggregate::admit(
                file,
                request,
                lowering,
                states,
                session,
                runtime,
                cancellation,
            ),
            #[cfg(feature = "vortex-write")]
            Self::Owned(_) => Ok(None),
        }
    }
}

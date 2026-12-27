//! Compile file kernels into the same typed native operator tree as every source.
//!
//! A kernel's semantic declaration is retained for demand/ownership analysis and
//! pre-execution resource-policy changes. Execution never retries that declaration
//! after a kernel error. There is no whole-query provider-or-general dispatcher.

use super::PreparedRoot;
use super::{
    CancellationToken, Metrics, NativeExecutionContext, Node, NodeKind, PreparedVortexRelational,
    PreparedVortexSource, ResidentVortexSession, Result, SubqueryRelation,
    VortexLocalPrimitiveExecutionPolicy, add, failed, provider,
};
use shardloom_core::{
    NativeIoCertificate, NativeIoMaterializationBoundaryReport, NativeIoRepresentationTransition,
};
use shardloom_exec::live_memory::MemoryLease;
use std::cell::{Cell, RefCell};

pub(super) const NAME: &str = "native_operator_pipeline";

pub(super) struct FileKernel {
    pub(super) operation: provider::Prepared,
    pub(super) admission_reason: &'static str,
    pub(super) declaration: Box<NodeKind>,
}

impl FileKernel {
    pub(super) fn uses_finite_float_predicate(&self) -> bool {
        let mut kind = self.declaration.as_ref();
        loop {
            kind = match kind {
                NodeKind::Scan {
                    finite_float_predicate,
                    ..
                } => return *finite_float_predicate,
                NodeKind::Project { input, .. }
                | NodeKind::Filter { input, .. }
                | NodeKind::Limit { input, .. }
                | NodeKind::Sort { input, .. }
                | NodeKind::Aggregate { input, .. }
                | NodeKind::Pipeline { input, .. } => input.semantic_kind(),
                _ => return false,
            };
        }
    }
}

impl Node {
    /// The validated semantics are stable when the physical implementation changes.
    pub(super) fn semantic_kind(&self) -> &NodeKind {
        let mut kind = &self.kind;
        while let NodeKind::FileKernel(kernel) = kind {
            kind = &kernel.declaration;
        }
        kind
    }

    pub(super) fn has_file_kernel(&self) -> bool {
        matches!(self.kind, NodeKind::FileKernel(_))
    }

    /// The whole result consists of bounded native file slices. A projection
    /// somewhere below a join, sort or residual does not prove this property.
    pub(super) fn is_file_projection(&self) -> bool {
        matches!(&self.kind, NodeKind::FileKernel(kernel) if kernel.operation.is_projection())
    }
}

/// A primitive's spill permission belongs only to the equivalent complete
/// kernel. A child must never inherit a parent's run policy.
#[derive(Clone, Copy)]
pub(super) enum FileKernels<'a> {
    Equivalent(Option<&'a crate::VortexQueryPrimitiveRequest>),
    /// A relational spill grant changes stateful providers only. A footer
    /// count needs neither a run buffer nor spill permissions.
    #[cfg(feature = "vortex-write")]
    MetadataOnly,
    Disabled,
}

struct Compiler<'a> {
    sources: &'a [PreparedVortexSource],
    session: &'a ResidentVortexSession,
    policy: VortexLocalPrimitiveExecutionPolicy,
    file_kernels: FileKernels<'a>,
    cancellation: &'a CancellationToken,
    context: Option<&'a NativeExecutionContext<'a>>,
}

/// Compile only after the complete declaration has passed ordinary type binding.
pub(super) fn compile(
    root: &mut Node,
    sources: &[PreparedVortexSource],
    session: &ResidentVortexSession,
    policy: VortexLocalPrimitiveExecutionPolicy,
    file_kernels: FileKernels<'_>,
    cancellation: &CancellationToken,
) -> Result<()> {
    Compiler {
        sources,
        session,
        policy,
        file_kernels,
        cancellation,
        context: None,
    }
    .node(root)
}

impl Compiler<'_> {
    fn bind_file(
        &self,
        index: usize,
        plan: &super::super::LocalVortexScanPlan,
    ) -> Result<std::sync::Arc<super::super::BoundScanExpressions>> {
        let source = self
            .sources
            .get(index)
            .ok_or_else(|| failed("native scan input is absent"))?;
        super::super::BoundScanExpressions::bind(
            source.dtype(),
            plan,
            (self.session.memory(), self.cancellation).into(),
        )
        .map(std::sync::Arc::new)
    }

    fn node(&mut self, node: &mut Node) -> Result<()> {
        self.cancellation.check()?;
        let admitted = self.file_kernels;
        if matches!(admitted, FileKernels::Equivalent(Some(_))) {
            self.file_kernels = FileKernels::Disabled;
        }
        // This is policy compilation before execution, never failure recovery.
        if let NodeKind::FileKernel(ref existing) = node.kind {
            match (admitted, existing.operation.is_metadata_count()) {
                (FileKernels::Equivalent(None), _) => return Ok(()),
                #[cfg(feature = "vortex-write")]
                (FileKernels::MetadataOnly, true) => return Ok(()),
                _ => {}
            }
            let NodeKind::FileKernel(kernel) =
                std::mem::replace(&mut node.kind, NodeKind::Unadmitted)
            else {
                unreachable!("file kernel inspected above")
            };
            node.kind = *kernel.declaration;
        }
        if !matches!(admitted, FileKernels::Disabled) {
            let selection = provider::prepare(
                node,
                self.sources,
                self.policy,
                self.session.memory(),
                self.session.float_policy(),
                self.context,
                admitted,
            )?;
            if let Some(operation) = selection.provider {
                let declaration = Box::new(std::mem::replace(&mut node.kind, NodeKind::Unadmitted));
                node.kind = NodeKind::FileKernel(Box::new(FileKernel {
                    operation,
                    admission_reason: selection.reason,
                    declaration,
                }));
                return Ok(());
            }
        }
        // Each accepted variant has a concrete native implementation. Adding a
        // declaration requires an explicit admission here and an execution arm;
        // an unknown operation cannot enter a generic interpreter.
        match &mut node.kind {
            NodeKind::Unadmitted => Err(failed(
                "native_pipeline_missing_operator: no native implementation was admitted",
            )),
            NodeKind::FileKernel(_) => unreachable!("compiled kernel returned above"),
            NodeKind::Scan {
                source: super::ScanSource::File(index),
                columns,
                plan,
                file_expressions,
                ..
            } => {
                if columns.is_empty() && node.fields.is_empty() {
                    return Err(failed(
                        "column-free Vortex input requires an admitted metadata count",
                    ));
                }
                if file_expressions.is_none() {
                    *file_expressions = Some(self.bind_file(*index, plan)?);
                }
                Ok(())
            }
            NodeKind::Scan { .. }
            | NodeKind::Outer
            | NodeKind::RecursiveInput(_)
            | NodeKind::CompletedPivot { .. } => Ok(()),
            NodeKind::Retained(binding) => self.node(&mut *binding.node()?),
            NodeKind::Recursive { anchor, step, .. } => {
                self.node(anchor)?;
                self.node(step)
            }
            NodeKind::Pipeline { input, .. } | NodeKind::Project { input, .. } => {
                self.node(input)?;
                absorb_output_aliases(node);
                Ok(())
            }
            NodeKind::Unary { input, .. }
            | NodeKind::Aggregate { input, .. }
            | NodeKind::Filter { input, .. }
            | NodeKind::Sort { input, .. }
            | NodeKind::Limit { input, .. }
            | NodeKind::Window { input, .. }
            | NodeKind::GapFill { input, .. } => self.node(input),
            NodeKind::Join { left, right, .. } | NodeKind::Set { left, right, .. } => {
                self.node(left)?;
                self.node(right)
            }
            NodeKind::Subquery {
                input, relation, ..
            } => {
                self.node(input)?;
                match relation {
                    SubqueryRelation::Bound(relation) => self.node(relation),
                    SubqueryRelation::Dynamic(_) => Ok(()),
                }
            }
        }
    }
}

/// These operators already build a named result struct by position. Once
/// binding, demand and kernel admission have finished, let that one struct
/// carry the public names. Leave input keys, masks and expressions untouched.
fn absorb_output_aliases(node: &mut Node) {
    use super::{PipelineKind, PipelineStage, native_relational_expression::Kind};

    let (input, expressions) = match &mut node.kind {
        NodeKind::Project { input, expressions } => (input, expressions),
        NodeKind::Pipeline { input, stages } => {
            let [
                PipelineStage {
                    kind: PipelineKind::Project(expressions),
                    ..
                },
            ] = stages.as_mut_slice()
            else {
                return;
            };
            (input, expressions)
        }
        _ => return,
    };
    if expressions.len() != input.fields.len()
        || node.fields.len() != input.fields.len()
        || !expressions
            .iter()
            .zip(&input.fields)
            .all(|(expression, (source, dtype))| {
                matches!(&expression.kind, Kind::Column(name) if name == source)
                    && &expression.dtype == dtype
            })
    {
        return;
    }
    let (output, retained) = match &mut input.kind {
        NodeKind::Join { spec, .. } => (spec.fields.as_mut_slice(), spec.retained.as_deref()),
        NodeKind::Window { spec, .. } => {
            let Some(spec) = std::sync::Arc::get_mut(spec) else {
                return;
            };
            (spec.fields.as_mut_slice(), None)
        }
        NodeKind::Aggregate {
            input,
            spec,
            expansion: None,
            count_partial: false,
            ..
        } if provider::single_file(input).is_none() => {
            let Some(fields) = spec.unique_output_fields() else {
                return;
            };
            (fields, None)
        }
        _ => return,
    };
    // A masked join field still participates in payload validation. Only
    // visible slots receive an alias. Source lookup uses spec.columns.
    let visible = output
        .iter_mut()
        .enumerate()
        .filter(|(index, _)| retained.is_none_or(|mask| mask[*index]));
    for ((_, (name, _)), (alias, _)) in visible.zip(&node.fields) {
        name.clone_from(alias);
    }
    node.kind = std::mem::replace(&mut input.kind, NodeKind::Unadmitted);
}

impl PreparedVortexRelational {
    pub(super) fn compile_native_node(
        &self,
        node: &mut Node,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        #[cfg(feature = "vortex-write")]
        let file_kernels = if self.spill.is_none() {
            FileKernels::Equivalent(None)
        } else {
            FileKernels::MetadataOnly
        };
        #[cfg(not(feature = "vortex-write"))]
        let file_kernels = FileKernels::Equivalent(None);
        Compiler {
            sources: &self.sources,
            session: &self.session,
            policy: self.policy,
            file_kernels,
            cancellation: context.cancellation(),
            context: Some(context),
        }
        .node(node)
    }

    /// Enforce a metadata-only answer on a complete, statically bound count.
    /// A held compatibility source must still certify its cardinality at use.
    /// # Errors
    /// Rejects deferred, computed and row-reading plans. If a source cannot
    /// prove the answer during execution the operation fails before scanning.
    pub fn require_metadata_count(&mut self) -> Result<()> {
        if self.is_file_metadata_count() {
            return Ok(());
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if let PreparedRoot::Bound(root) = &self.root
            && super::metadata_count::eligible_root(root)
        {
            self.metadata_count_required = true;
            return Ok(());
        }
        Err(failed(
            "zero_decode requires an admitted metadata count; choose bounded materialization",
        ))
    }

    pub(super) fn is_file_metadata_count(&self) -> bool {
        matches!(&self.root, PreparedRoot::Bound(root)
            if matches!(&root.kind, NodeKind::FileKernel(kernel)
                if kernel.operation.is_metadata_count()))
    }

    #[cfg(all(test, feature = "vortex-write"))]
    pub(super) fn root_has_file_kernel(&self) -> bool {
        matches!(&self.root, PreparedRoot::Bound(root) if root.has_file_kernel())
    }

    /// Equivalence oracle only. Production has no alternate-executor switch.
    #[cfg(all(test, feature = "vortex-write"))]
    pub(super) fn remove_file_kernels_for_reference(&mut self) -> Result<()> {
        if let PreparedRoot::Bound(root) = &mut self.root {
            compile(
                root,
                &self.sources,
                &self.session,
                self.policy,
                FileKernels::Disabled,
                &CancellationToken::default(),
            )?;
        }
        Ok(())
    }
}

/// Bounded evidence regardless of correlated invocations or number of inputs.
#[derive(Default)]
pub(super) struct Evidence {
    pub(super) operators: Cell<u64>,
    file_kernels: Cell<u64>,
    projection_scans: Cell<u64>,
    pub(super) finite_float_scans: Cell<u64>,
    pub(super) finite_join_filter: Cell<bool>,
    data_read: Cell<bool>,
    data_decoded: Cell<bool>,
    data_materialized: Cell<bool>,
    row_read: Cell<bool>,
    // Four admitted reporting kernels, independent of invocation/parameter count.
    // Summaries own credit even after a deferred operator has been released.
    summaries: RefCell<[Option<KernelSummary>; 4]>,
    keep_root_report: Cell<bool>,
    pub(super) root_file_projection: Cell<bool>,
    last_kernel: RefCell<Option<provider::Executed>>,
}

struct KernelSummary {
    transitions: Vec<NativeIoRepresentationTransition>,
    boundaries: Vec<NativeIoMaterializationBoundaryReport>,
    metadata: MemoryLease,
}

fn summary_bytes(
    previous: Option<&KernelSummary>,
    certificate: &NativeIoCertificate,
) -> Result<u64> {
    // Credit both vectors before a possible growth and copied boundary strings.
    // Counting an existing matching entry twice is a bounded conservative bound,
    // not a cumulative allocation per correlated invocation.
    let transitions = certificate.representation_transitions.len()
        + previous.map_or(0, |summary| summary.transitions.len());
    let bytes = transitions
        .checked_mul(std::mem::size_of::<NativeIoRepresentationTransition>())
        .ok_or_else(|| failed("native pipeline evidence capacity overflow"))?;
    let bytes = certificate
        .materialization_boundaries
        .iter()
        .chain(
            previous
                .into_iter()
                .flat_map(|summary| summary.boundaries.iter()),
        )
        .try_fold(bytes, |bytes, boundary| {
            [
                boundary.boundary_id.len(),
                boundary.required_by.len(),
                boundary.reason.len(),
                boundary.fidelity_loss.len(),
                std::mem::size_of_val(boundary),
            ]
            .into_iter()
            .try_fold(bytes, usize::checked_add)
        })
        .ok_or_else(|| failed("native pipeline evidence capacity overflow"))?;
    u64::try_from(bytes)
        .ok()
        .and_then(|bytes| bytes.checked_mul(4))
        .and_then(|bytes| bytes.checked_add(8192))
        .ok_or_else(|| failed("native pipeline evidence capacity overflow"))
}

impl Evidence {
    pub(super) fn begin_root(&self, root: &Node) {
        self.keep_root_report.set(root.has_file_kernel());
        self.root_file_projection.set(root.is_file_projection());
    }

    /// The scan executed the declaration in place of a prepared projection.
    /// It owns the physical evidence and there is no provider call to record.
    pub(super) fn record_projection_scan(&self) -> Result<()> {
        add(&self.projection_scans, 1)
    }

    pub(super) fn record(
        &self,
        mut executed: provider::Executed,
        admission_reason: &str,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        add(&self.file_kernels, 1)?;
        if let Some(certificate) = &mut executed.certificate {
            if !certificate.is_certified() {
                return Err(failed(
                    "native_pipeline_uncertified_kernel: native file execution was not certified",
                ));
            }
            certificate
                .source_pushdown_report
                .proof_basis
                .push_str(";native_file_kernel_admission=");
            certificate
                .source_pushdown_report
                .proof_basis
                .push_str(admission_reason);
            let effects = &certificate.side_effects;
            self.data_read
                .set(self.data_read.get() || effects.data_read);
            self.data_decoded
                .set(self.data_decoded.get() || effects.data_decoded);
            self.data_materialized
                .set(self.data_materialized.get() || effects.data_materialized);
            self.row_read.set(self.row_read.get() || effects.row_read);
            if self.keep_root_report.get() {
                *self.last_kernel.borrow_mut() = Some(executed);
                return Ok(());
            }
            let index = match executed.report.as_ref().map(|report| report.primitive_kind) {
                Some(super::super::VortexQueryPrimitiveKind::CountAll) => 0,
                Some(super::super::VortexQueryPrimitiveKind::CountWhere) => 1,
                Some(super::super::VortexQueryPrimitiveKind::SimpleAggregate) => 2,
                Some(super::super::VortexQueryPrimitiveKind::SortRows) => 3,
                _ => {
                    return Err(failed(
                        "native pipeline kernel has no admitted evidence kind",
                    ));
                }
            };
            let mut summaries = self.summaries.borrow_mut();
            let bytes = summary_bytes(summaries[index].as_ref(), certificate)?;
            if let Some(summary) = &mut summaries[index] {
                summary.metadata.resize(bytes)?;
                // Current file kernels have stable boundary identities. Keep
                // varying execution counts, never an unbounded per-call ledger.
                for transition in &certificate.representation_transitions {
                    if !summary.transitions.contains(transition) {
                        summary.transitions.push(*transition);
                    }
                }
                for boundary in &certificate.materialization_boundaries {
                    if let Some(previous) = summary.boundaries.iter_mut().find(|previous| {
                        previous.boundary_id == boundary.boundary_id
                            && previous.from_state == boundary.from_state
                            && previous.to_state == boundary.to_state
                    }) {
                        previous.rows_materialized = previous
                            .rows_materialized
                            .checked_add(boundary.rows_materialized)
                            .ok_or_else(|| {
                                failed("native kernel materialization row count overflow")
                            })?;
                        previous.bytes_decoded = previous
                            .bytes_decoded
                            .checked_add(boundary.bytes_decoded)
                            .ok_or_else(|| failed("native kernel decode byte count overflow"))?;
                    } else {
                        summary.boundaries.push(boundary.clone());
                    }
                }
            } else {
                let metadata = context.memory().reserve(bytes)?;
                summaries[index] = Some(KernelSummary {
                    transitions: certificate.representation_transitions.clone(),
                    boundaries: certificate.materialization_boundaries.clone(),
                    metadata,
                });
            }
        }
        // A composed query has no use for a nested kernel's complete report.
        // Its bounded summary above owns everything retained for certification.
        Ok(())
    }

    pub(super) fn take_root_execution(&self, root: &Node) -> Option<provider::Executed> {
        let last = self.last_kernel.borrow_mut().take();
        root.has_file_kernel().then_some(last).flatten()
    }

    pub(super) fn append_certificate(
        &self,
        certificate: &mut NativeIoCertificate,
    ) -> [Option<MemoryLease>; 4] {
        use std::fmt::Write as _;
        write!(
            certificate.source_pushdown_report.proof_basis,
            " native_execution_pipeline={NAME} native_pipeline_operator_invocations={} native_pipeline_file_kernel_invocations={} native_pipeline_projection_scans={} native_pipeline_catch_all_execution=false source_footer_finite_float_scan_invocations={}",
            self.operators.get(),
            self.file_kernels.get(),
            self.projection_scans.get(),
            self.finite_float_scans.get(),
        )
        .expect("String writes cannot fail");
        if self.finite_join_filter.get() {
            certificate
                .source_pushdown_report
                .accepted_operations
                .push("source_footer_finite_float_join_probe".into());
            certificate.source_pushdown_report.proof_basis.push_str(" source_footer_join_validation=held_generation;direct_fact_field;exact_nan_count_and_finite_extrema_or_empty_valid_domain;probe_admission_only");
        }
        if self.finite_float_scans.get() != 0 {
            certificate
                .source_pushdown_report
                .accepted_operations
                .push("source_footer_finite_float_predicate".into());
            certificate.source_pushdown_report.proof_basis.push_str(" source_footer_float_contract=held_generation;exact_nan_count_and_finite_extrema_or_empty_valid_domain;exact_literal;typed_signed_zero;whole_predicate;admission_not_compressed_dispatch");
        }
        certificate.side_effects.data_read |= self.data_read.get();
        certificate.side_effects.data_decoded |= self.data_decoded.get();
        certificate.side_effects.data_materialized |= self.data_materialized.get();
        certificate.side_effects.row_read |= self.row_read.get();
        certificate.adapter_fidelity_report.materialization_required |=
            self.data_materialized.get();
        let mut metadata = [None, None, None, None];
        for (index, slot) in self.summaries.borrow_mut().iter_mut().enumerate() {
            if let Some(summary) = slot.take() {
                for transition in summary.transitions {
                    if !certificate.representation_transitions.contains(&transition) {
                        certificate.representation_transitions.push(transition);
                    }
                }
                certificate
                    .materialization_boundaries
                    .extend(summary.boundaries);
                metadata[index] = Some(summary.metadata);
            }
        }
        metadata
    }
}

pub(super) fn record_operator(metrics: &Metrics<'_>) -> Result<()> {
    add(&metrics.pipeline.operators, 1)
}

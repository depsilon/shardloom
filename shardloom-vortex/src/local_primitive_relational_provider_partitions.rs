//! Admit a complete UNION ALL of direct native scans only when the bound
//! calculation needs nothing beyond the exact held footers. Each occurrence
//! participates, including multiple references to the same physical file.

use super::{
    ArrayRef, DType, Kind, LiveMemoryPool, NativeExecutionContext, NativeIoCertificate, Node,
    PreparedVortexSource, Report, Request, Result, VortexLocalPrimitiveExecutionPolicy, emit_count,
    failed, native,
};
use native::{
    VortexLocalPrimitiveEmbeddedLayoutReport as Layout,
    native_capacity::ReservedVec,
    prepared_relational::{NodeKind, ScanSource, SetKind},
};
use shardloom_core::{NativeIoRepresentationTransition, RepresentationState};

pub(super) enum Files {
    One(PreparedVortexSource),
    Many(ReservedVec<PreparedVortexSource>),
}

pub(super) fn admit(
    root: &Node,
    request: &Request,
    dtype: &DType,
    sources: &[PreparedVortexSource],
    memory: &LiveMemoryPool,
) -> Result<Option<Files>> {
    if request.kind != Kind::CountAll {
        if !native::footer_aggregate::admitted_shape(request) {
            return Ok(None);
        }
        let rewrite = native::rewrite_simple_aggregate_for_embedded_derived_columns(
            dtype,
            native::required_simple_aggregate(request)?,
            None,
        )?;
        if !rewrite.rewritten_columns.is_empty() {
            return Ok(None);
        }
    }
    let mut files = ReservedVec::new(memory)?;
    if !gather(root, &root.fields, dtype, request, sources, &mut files)? {
        return Ok(None);
    }
    Ok(Some(Files::Many(files)))
}

// The binder bounds set nesting. A projected alias, coercion, residual or
// other computation inside either branch requires its ordinary typed node.
fn gather(
    node: &Node,
    fields: &[(String, DType)],
    dtype: &DType,
    request: &Request,
    sources: &[PreparedVortexSource],
    files: &mut ReservedVec<PreparedVortexSource>,
) -> Result<bool> {
    if node.fields != fields {
        return Ok(false);
    }
    match &node.kind {
        NodeKind::Set {
            left,
            right,
            kind: SetKind::UnionAll,
            ..
        } => Ok(gather(left, fields, dtype, request, sources, files)?
            && gather(right, fields, dtype, request, sources, files)?),
        NodeKind::Scan {
            source: ScanSource::File(index),
            predicate: None,
            residual: None,
            plan,
            ..
        } if plan.filter.is_none()
            && plan.source_order_limit.is_none()
            && plan.residual_predicate.is_none()
            && plan.embedded_derived_column_rewrites.is_empty() =>
        {
            let source = sources
                .get(*index)
                .ok_or_else(|| failed("native partition source is not admitted"))?;
            if source.dtype() != dtype
                || !alignment_is_infallible(source, fields)
                || (request.kind != Kind::CountAll
                    && !native::footer_aggregate::supports_file(source.file(), request)?)
            {
                return Ok(false);
            }
            files.push(source.clone())?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

// UNION ALL aligns and validates the whole bound row before a parent
// consumes it. Even COUNT(*) cannot remove a failure in a hidden field.
fn alignment_is_infallible(source: &PreparedVortexSource, fields: &[(String, DType)]) -> bool {
    fields.iter().all(|(name, dtype)| {
        matches!(dtype, DType::Null)
            || native::native_relational_probe_filter::is_infallible_key_dtype(dtype)
            || super::finite_payload(source.file(), name, dtype)
    })
}

impl Files {
    pub(super) fn consume(
        &self,
        request: &Request,
        policy: VortexLocalPrimitiveExecutionPolicy,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<(Report, NativeIoCertificate)> {
        let sources = match self {
            Self::One(source) => std::slice::from_ref(source),
            Self::Many(files) => &files.values[..],
        };
        for source in sources {
            context.check_cancelled()?;
            source
                .retained_session()
                .validate_execution_context(context)?;
            source.validate_generation()?;
        }
        let count = request.kind == Kind::CountAll;
        let report = if count {
            consume_count(sources, request, policy, context, consume)?
        } else {
            consume_aggregate(sources, request, policy, context, batch_rows, consume)?
        };
        for source in sources {
            context.check_cancelled()?;
            source.validate_generation()?;
        }
        let report = if sources.len() == 1 {
            report
        } else {
            native::partitioned_report(report, sources.len())?
        };
        let mut certificate = native::local_primitive_native_io_certificate(request, &report)?;
        if report.has_errors() || !certificate.is_certified() {
            return Err(failed("retained footer calculation could not be certified"));
        }
        if count {
            // Only this kernel holds the generation proof. Keep its scan evidence,
            // side effects and decisions on the certificate used by every consumer.
            certificate.source_pushdown_report.guarantee = "exact_retained_footer_row_count".into();
            certificate
                .source_pushdown_report
                .proof_basis
                .push_str(concat!(
                    ";provider=VortexFile::row_count",
                    ";source_generation_validation=before_and_after_native_footer_count",
                    ";no_query_answer_cache=true;no_scan_decode_or_row_materialization",
                ));
            certificate.representation_transitions = vec![NativeIoRepresentationTransition::new(
                RepresentationState::MetadataOnly,
                RepresentationState::MetadataOnly,
                false,
            )];
            certificate.sink_requirement_report.backpressure_policy =
                "single_exact_u64_footer_count_no_row_stream".into();
        }
        Ok((report, certificate))
    }
}

fn consume_count(
    sources: &[PreparedVortexSource],
    request: &Request,
    policy: VortexLocalPrimitiveExecutionPolicy,
    context: &NativeExecutionContext<'_>,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<Report> {
    let layout = if let [single] = sources {
        Layout::for_footer_count(single.file())
    } else {
        let mut layout = Layout::partitioned();
        for source in sources {
            context.check_cancelled()?;
            layout.merge_partition(&Layout::for_footer_count(source.file()))?;
        }
        layout
    };
    emit_count(layout.footer_row_count, context, consume)?;
    for source in sources {
        context.check_cancelled()?;
        native::native_file_scan_evidence::Observation::metadata(source, context)?
            .complete(source, context, 0, 0, 0, 0)?;
    }
    let (policy, physical) = policy.with_physical_policy_for_request(request);
    Ok(native::count_all_layout_metadata_report(layout, policy).with_physical_policy(physical))
}

fn consume_aggregate(
    sources: &[PreparedVortexSource],
    request: &Request,
    policy: VortexLocalPrimitiveExecutionPolicy,
    context: &NativeExecutionContext<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<Report> {
    let dtype = sources
        .first()
        .ok_or_else(|| failed("aggregate partitions are absent"))?
        .dtype();
    let aggregate = native::required_simple_aggregate(request)?;
    let rewrite =
        native::rewrite_simple_aggregate_for_embedded_derived_columns(dtype, aggregate, None)?;
    let projection = shardloom_plan::ProjectionRequest::columns(aggregate.projected_columns());
    let plan = native::projection_scan_plan(dtype, &projection, request.kind)?;
    let mut states = native::SimpleAggregateStates::new(aggregate, &plan.projected_columns)?;
    let completion = native::footer_aggregate::complete_partitioned(
        sources.iter().map(PreparedVortexSource::file),
        request,
        &mut states,
    )?
    .ok_or_else(|| failed("admitted partition statistics are no longer exact"))?;
    let mut layout = Layout::partitioned();
    for source in sources {
        context.check_cancelled()?;
        layout.merge_partition(&Layout::from_file(
            source.file(),
            request.kind,
            false,
            false,
        ))?;
        native::native_file_scan_evidence::Observation::plan(
            source,
            &plan,
            shardloom_core::native_file_scan::NativeFileScanRoute::Aggregate,
            context,
        )?
        .complete(source, context, 0, 0, 0, 0)?;
    }
    let mut output = native::aggregate_owned::AggregateOutput::streaming(
        request,
        dtype,
        context.memory(),
        batch_rows,
        context.cancellation().clone(),
        consume,
    )?;
    let (policy, physical) =
        policy.with_physical_policy_for_request_and_dtype(request, Some(dtype));
    let work = native::PartitionedAggregateWork {
        input_rows: usize::try_from(layout.footer_row_count).map_err(native::vortex_error)?,
        metadata_completion: Some(completion),
        scalar_states: Some(states),
        ..Default::default()
    };
    let scan = native::finish_partitioned_aggregate(
        request,
        request
            .source_uri
            .as_ref()
            .ok_or_else(|| failed("aggregate URI is absent"))?,
        &rewrite,
        policy,
        physical,
        layout,
        work,
        Some(&mut output),
    )?;
    native::simple_aggregate_report(request, &scan)
}

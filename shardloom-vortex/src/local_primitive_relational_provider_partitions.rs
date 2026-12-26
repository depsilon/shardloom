//! Direct UNION ALL scans can supply one ordered file sequence. Every branch
//! must preserve the same field semantics. A scalar aggregate with exact
//! statistics can finish before acquiring any scan views.

use super::{
    ArrayRef, DType, Kind, NativeExecutionContext, NativeIoCertificate, Node, PreparedVortexSource,
    Report, Request, Result, VortexLocalPrimitiveExecutionPolicy, emit_count, failed, native,
};
use native::{
    VortexLocalPrimitiveEmbeddedLayoutReport as Layout,
    native_capacity::ReservedVec,
    prepared_relational::{NodeKind, ScanSource, SetKind},
};
use shardloom_core::{NativeIoRepresentationTransition, RepresentationState};

pub(super) enum Files {
    One(PreparedVortexSource),
    Many {
        sources: ReservedVec<PreparedVortexSource>,
        scan: Option<native::partitioned_native::BoundInputs>,
    },
}

pub(super) fn admit(
    root: &Node,
    request: &Request,
    dtype: &DType,
    sources: &[PreparedVortexSource],
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<Option<Files>> {
    let mut exact = match request.kind {
        Kind::CountAll => true,
        Kind::SimpleAggregate if native::footer_aggregate::admitted_shape(request) => {
            let rewrite = native::rewrite_simple_aggregate_for_embedded_derived_columns(
                dtype,
                native::required_simple_aggregate(request)?,
                None,
            )?;
            if !rewrite.rewritten_columns.is_empty() {
                return Ok(None);
            }
            true
        }
        Kind::SortRows
            if request.source_order_limit.is_some_and(|limit| limit > 0)
                && native::required_sort_rows(request)?.spill.is_none() =>
        {
            false
        }
        _ => return Ok(None),
    };
    let mut files = ReservedVec::new(scope.memory())?;
    let mut uris = ReservedVec::new(scope.memory())?;
    if !gather(
        root,
        &root.fields,
        dtype,
        sources,
        &mut files,
        &mut uris,
        scope,
    )? {
        return Ok(None);
    }
    if request.kind == Kind::SimpleAggregate {
        for source in &files.values {
            scope.check_cancelled()?;
            if !super::source_facts::aggregate_inputs_are_safe(source.file(), request) {
                return Ok(None);
            }
            if exact {
                exact = native::footer_aggregate::supports_file(source.file(), request)?;
            }
        }
    }
    let scan = if exact {
        None
    } else {
        if !files
            .values
            .iter()
            .all(PreparedVortexSource::has_file_generation)
        {
            return Ok(None);
        }
        let Some(inputs) =
            native::partitioned_native::BoundInputs::try_bind(request, &uris.values, dtype, scope)?
        else {
            return Ok(None);
        };
        Some(inputs)
    };
    Ok(Some(Files::Many {
        sources: files,
        scan,
    }))
}

// The binder bounds set nesting. A projected alias, coercion, residual or
// other computation inside either branch requires its ordinary typed node.
fn gather<'a>(
    node: &'a Node,
    fields: &[(String, DType)],
    dtype: &DType,
    sources: &[PreparedVortexSource],
    files: &mut ReservedVec<PreparedVortexSource>,
    uris: &mut ReservedVec<&'a shardloom_core::DatasetUri>,
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<bool> {
    scope.check_cancelled()?;
    if node.fields != fields {
        return Ok(false);
    }
    match &node.kind {
        NodeKind::Set {
            left,
            right,
            kind: SetKind::UnionAll,
            ..
        } => Ok(gather(left, fields, dtype, sources, files, uris, scope)?
            && gather(right, fields, dtype, sources, files, uris, scope)?),
        NodeKind::Scan {
            source: ScanSource::File(index),
            source_uri,
            predicate: None,
            residual: None,
            plan,
            ..
        } if plan.filter.is_none()
            && plan.source_order_offset == 0
            && plan.source_order_limit.is_none()
            && plan.residual_predicate.is_none()
            && plan.embedded_derived_column_rewrites.is_empty() =>
        {
            let source = sources
                .get(*index)
                .ok_or_else(|| failed("native partition source is not admitted"))?;
            if source.dtype() != dtype || !alignment_is_infallible(source, fields) {
                return Ok(false);
            }
            files.push(source.clone())?;
            uris.push(source_uri)?;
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
            || native::native_relational_probe_filter::is_infallible_payload_dtype(dtype)
            || super::validated_payload(source.file(), name, dtype)
    })
}

impl Files {
    #[cfg(feature = "native-plan-observation")]
    pub(super) fn scans_files(&self) -> bool {
        matches!(self, Self::Many { scan: Some(_), .. })
    }

    pub(super) fn consume(
        &self,
        request: &Request,
        policy: VortexLocalPrimitiveExecutionPolicy,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<(Report, NativeIoCertificate, u64)> {
        let sources = match self {
            Self::One(source) if request.kind == Kind::SortRows => {
                let (report, _, workers) = native::prepared_dispatch::execute_sort_in_context(
                    request,
                    policy,
                    source,
                    Some(&mut |array, _| consume(array)),
                    context,
                )?;
                let certificate = native::local_primitive_native_io_certificate(request, &report)?;
                return Ok((report, certificate, workers as u64));
            }
            Self::One(source) => std::slice::from_ref(source),
            Self::Many { sources, .. } => &sources.values[..],
        };
        for source in sources {
            context.check_cancelled()?;
            source
                .retained_session()
                .validate_execution_context(context)?;
            source.validate_generation()?;
        }
        if let Self::Many {
            scan: Some(inputs), ..
        } = self
        {
            let executed =
                inputs.consume(request, policy, sources, context, batch_rows, consume)?;
            let workers = if request.kind == Kind::SortRows && executed.report.arrays_read_count > 0
            {
                native::sort_input::worker_limit(
                    executed.report.max_parallelism_requested,
                    context,
                    context.cpu_lanes(),
                )
            } else {
                1
            };
            return Ok((
                executed.report,
                executed.native_io_certificate,
                workers as u64,
            ));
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
        Ok((report, certificate, 1))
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
    let mut output = native::aggregate_owned::AggregateOutput::streaming(
        request,
        dtype,
        context.memory(),
        batch_rows,
        context.cancellation().clone(),
        consume,
    )?;
    let scan = native::aggregate_partitions::read_held(
        sources,
        native::aggregate_partitions::Demand::ExactFooter,
        request,
        policy,
        context,
        &mut output,
    )?;
    native::simple_aggregate_report(request, &scan)
}

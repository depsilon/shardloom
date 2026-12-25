//! Existing primitive providers feed the common once-only native result replay.

use super::{Format, PathBuf, Result, WrittenVortexRelationalFanout};
use crate::local_primitives::{
    self as native, VortexLocalPrimitiveExecutionPolicy as Policy,
    VortexQueryPrimitiveKind as Kind, VortexQueryPrimitiveRequest as Request,
};
use crate::resident_session::PreparedVortexSource;
use shardloom_exec::compute_pool::CancellationToken;

pub(super) fn write(
    request: &Request,
    targets: &[(PathBuf, Format)],
    overwrite: bool,
    policy: Policy,
    source: PreparedVortexSource,
    cancellation: &CancellationToken,
) -> Result<WrittenVortexRelationalFanout> {
    let (policy, _) = policy.with_writer_sink_physical_policy_for_request(request);
    let operation = native::prepared_dispatch::prepare_primitive_from_source(
        request,
        policy,
        source,
        cancellation,
    )?;
    write_prepared_primitive(&operation, request, targets, overwrite, cancellation)
}

/// Deliver a previously bound file primitive through the native sink owner.
/// The request describes the output evidence. Only the prepared operation
/// supplies rows, ordering, effects, quotas and the cancellation owner.
///
/// # Errors
/// Rejects missing file inputs, invalid targets, changed generations, resource
/// pressure, cancellation and failures during execution or publication.
pub fn write_prepared_primitive(
    operation: &native::prepared_relational::PreparedVortexRelational,
    request: &Request,
    targets: &[(PathBuf, Format)],
    overwrite: bool,
    cancellation: &CancellationToken,
) -> Result<WrittenVortexRelationalFanout> {
    cancellation.check()?;
    #[cfg(not(feature = "vortex-write"))]
    super::preflight_targets(targets, overwrite)?;
    let (source_rows, physical) = operation.primitive_writer_metadata(request)?;
    let limit = request
        .source_order_limit
        .map(native::usize_to_u64)
        .transpose()?;
    #[cfg(feature = "vortex-write")]
    let (execution, mut outputs, replay) = {
        let written = operation.write_many_shared_controlled(targets, overwrite, cancellation)?;
        (written.execution, written.outputs, written.replay)
    };
    #[cfg(not(feature = "vortex-write"))]
    let (execution, mut outputs) = {
        let [(path, format)] = targets else {
            return Err(super::failed(
                "multiple targets require native result replay support",
            ));
        };
        let written = operation.write_controlled(path, *format, overwrite, cancellation)?;
        (written.execution, vec![written.output])
    };
    for output in &mut outputs {
        output.primitive_kind = request.kind;
        output.physical_policy = physical.clone();
        if let Some(execution) = &execution.primitive_execution {
            output.record_producer(execution);
            output.state_budget.clone_from(&execution.state_budget);
        } else {
            output.rows_scanned = source_rows;
            let scans = &execution.native_io_certificate.file_scans.contracts;
            output.evidence.pushdown.filter_pushdown_applied = scans.iter().any(|scan| {
                scan.pushed_predicate_columns
                    .as_ref()
                    .is_some_and(|fields| !fields.is_empty())
            });
            output.evidence.pushdown.projection_pushdown_applied =
                scans.iter().any(|scan| scan.projected_columns.is_some());
        }
        output.source_order_limit_requested = limit;
        if let Some(completed) = &execution.unary_completion {
            output.state_budget.clone_from(&completed.state);
            output.pre_limit_result_row_count = completed.before_limit;
            output.evidence.pushdown.source_order_limit_applied =
                request.source_order_limit.is_some();
            if let Some(sink) = &mut output.evidence.native_array_sink {
                sink.pre_limit_result_row_count = completed.before_limit;
                sink.pre_limit_result_row_count_exact = completed.exact;
            }
        }
        if matches!(
            request.kind,
            Kind::ProjectColumns | Kind::FilterPredicate | Kind::FilterAndProject
        ) || (request.kind == Kind::ExpressionProjectRows
            && request.structured_projection.is_some())
        {
            native::prepared_dispatch::annotate_projection_output(request, source_rows, output);
        } else if request.kind == Kind::SimpleAggregate {
            native::prepared_aggregate::annotate_output_count(output, request);
        }
    }
    Ok(WrittenVortexRelationalFanout {
        execution,
        outputs,
        #[cfg(feature = "vortex-write")]
        replay,
    })
}

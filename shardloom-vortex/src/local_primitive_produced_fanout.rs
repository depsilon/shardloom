//! Native primitive producers share the relational result replay and sink owners.
//! This adapter changes delivery only; it never rebinds or reruns a query.

use super::{
    ArrayRef, CancellationToken, DType, Metrics, NativeExecutionContext, Result, failed, replay,
};
use crate::{
    local_primitives::{
        VortexLocalPrimitiveExecutionPolicy, VortexLocalPrimitiveRowExportFormat as Format,
        VortexLocalPrimitiveRowExportReport, VortexQueryPrimitiveRequest, completed_result,
        native_sink::NativeSinkPlan, output_fanout,
    },
    resident_session::{PreparedVortexSource, ResidentVortexSession},
};
use std::{cell::OnceCell, path::PathBuf};

/// The original producer report and each terminal adapter's completed output.
pub struct WrittenNativeProducedFanout<T> {
    pub execution: T,
    pub outputs: Vec<VortexLocalPrimitiveRowExportReport>,
    pub replay: super::VortexRelationalOutputReplay,
}

/// Consume a native producer exactly once and replay its completed result to
/// several writers. Capture and delivery use the producer's existing memory
/// owner. An explicit primitive sort/aggregate spill declaration admits replay
/// under that same live run-byte quota; no other request gains spill permission.
/// Results are not cached across calls.
/// # Errors
/// Rejects unsafe destinations, changed sources, mismatched owners/schemas,
/// resource denial, cancellation, incomplete producers and adapter failures.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub fn write_produced_many_controlled<T>(
    session: &ResidentVortexSession,
    policy: VortexLocalPrimitiveExecutionPolicy,
    request: &VortexQueryPrimitiveRequest,
    sources: &[PreparedVortexSource],
    targets: &[(PathBuf, Format)],
    overwrite: bool,
    cancellation: &CancellationToken,
    produce: impl FnOnce(
        &mut dyn FnMut(ArrayRef, &NativeExecutionContext<'_>) -> Result<()>,
    ) -> Result<T>,
) -> Result<WrittenNativeProducedFanout<T>> {
    super::validate_session_policy(policy, session)?;
    let admission = super::BoundSpill::from_request(request, session)?;
    let cancellation = &super::BoundSpill::token(admission.as_ref(), cancellation);
    let validate = |path: &std::path::Path| {
        cancellation.check()?;
        for source in sources {
            source.validate_generation()?;
            if source.aliases_file(path)? {
                return Err(failed("source and output must be different files"));
            }
        }
        cancellation.check()
    };
    output_fanout::preflight_targets(targets, overwrite)?;
    for (path, _) in targets {
        validate(path)?;
    }
    let dtype = OnceCell::<DType>::new();
    let schema = OnceCell::<replay::Schema>::new();
    let mut metrics = Metrics::default();
    if let Some(admission) = admission {
        metrics.spill = Some(
            session
                .with_native_execution_context(cancellation, |context| admission.start(context))?,
        );
    }
    let mut recorder = None;
    let execution = produce(&mut |array, context| {
        session.validate_execution_context(context)?;
        cancellation.check()?;
        if let Some(dtype) = dtype.get() {
            if array.dtype() != dtype {
                return Err(failed("native output producer changed its schema"));
            }
        } else {
            schema
                .set(replay::Schema::new(array.dtype(), context)?)
                .map_err(|_| failed("native output schema was bound twice"))?;
            dtype
                .set(array.dtype().clone())
                .map_err(|_| failed("native output dtype was bound twice"))?;
        }
        if recorder.is_none() {
            recorder = Some(replay::Output::new(
                schema
                    .get()
                    .ok_or_else(|| failed("native output schema is absent"))?,
                array.dtype(),
                &metrics,
                targets,
                context,
            )?);
        }
        recorder
            .as_mut()
            .ok_or_else(|| failed("native output recorder is absent"))?
            .build(&array, context)
    })?;
    let dtype = dtype
        .get()
        .ok_or_else(|| failed("native producer did not deliver its schema"))?;
    let (staged, replay_report) =
        session.with_native_execution_context(cancellation, |context| {
            session.with_admitted_sources_execution(sources, context, |context| {
                let replay = recorder
                    .take()
                    .ok_or_else(|| failed("native producer did not complete"))?;
                let request = VortexQueryPrimitiveRequest::project(
                    request
                        .source_uri
                        .clone()
                        .ok_or_else(|| failed("native producer source is absent"))?,
                    shardloom_plan::ProjectionRequest::All,
                );
                let mut writers = super::ReservedVec::new(context.memory())?;
                for (_, format) in targets {
                    let plan = NativeSinkPlan::produced_sources(
                        session.clone(),
                        dtype.clone(),
                        replay.rows(),
                        None,
                        sources.to_vec(),
                    )?;
                    writers.push(completed_result::prepare_stream(
                        plan,
                        &request,
                        *format,
                        policy,
                        cancellation,
                    )?)?;
                }
                let (staged, mut report) = replay.stage(
                    writers, dtype, &metrics, context, &request, policy, targets, overwrite,
                    validate,
                )?;
                if let Some(spill) = &metrics.spill {
                    // Verify this execution's owned store before publication.
                    // Other calls using a cloned declaration may still own live
                    // runs or pending writes under the same shared quota.
                    report.spill = Some(spill.finish()?);
                    let quota = spill.shared_quota_snapshot()?;
                    report.shared_spill_peak_disk_bytes = Some(quota.peak_live_bytes);
                }
                Ok((staged, report))
            })
        })?;
    let mut outputs = staged.publish(validate)?;
    for (output, (path, _)) in outputs.iter_mut().zip(targets) {
        output.output_path = path.display().to_string();
        output.evidence.side_effects.spill_io_performed |= replay_report.spilled;
    }
    Ok(WrittenNativeProducedFanout {
        execution,
        outputs,
        replay: replay_report,
    })
}

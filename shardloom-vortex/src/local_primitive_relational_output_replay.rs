//! Capture and stage each real output under its producer's resources.
use super::super::{VortexRelationalOutputReplay, failed};
use super::{
    ArrayRef, CopyStats, DType, Metrics, NativeExecutionContext, Recorder, ReservedVec, Result,
    Schema,
};
use crate::local_primitives::{
    VortexLocalPrimitiveExecutionPolicy, VortexLocalPrimitiveRowExportFormat as Format,
    VortexLocalPrimitiveRowExportReport, VortexQueryPrimitiveRequest,
    completed_result::PreparedStreamWriter, output_fanout,
};
use shardloom_core::native_io_decisions::NativeIoCapabilityDecisions;
use std::path::{Path, PathBuf};

/// One certified capture for both bound relational roots and primitive
/// producers. The admitted projection and this replay's lifetime delimit all
/// observations. Only destinations with a supported prefix objective opt in.
pub(in super::super) struct Output<'p, 's> {
    recorder: Recorder<'p, 's>,
    writers: ReservedVec<PreparedStreamWriter>,
    copied: CopyStats,
    #[cfg(feature = "universal-format-io")]
    samples: Option<crate::writer_physical::ReplaySamples>,
}

pub(in super::super) const OUTPUT_ROWS: usize = 256;

impl<'p, 's> Output<'p, 's> {
    pub(in super::super) fn new(
        schema: &'p Schema,
        dtype: &DType,
        metrics: &'s Metrics<'_>,
        writers: ReservedVec<PreparedStreamWriter>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        #[cfg(not(feature = "universal-format-io"))]
        let _ = dtype;
        let recorder = Recorder::with_batch_rows(schema, metrics, context, OUTPUT_ROWS)?;
        #[cfg(feature = "universal-format-io")]
        let samples = {
            use crate::writer_physical::{Observation, ReplaySamples};
            // Every prepared destination is bound to this producer's
            // projection. The same prefix also covers any complete probe
            // contained in it. Writers can only use their declared scope.
            let request = writers
                .values
                .iter()
                .map(PreparedStreamWriter::observations)
                .max()
                .unwrap_or(Observation::None);
            ReplaySamples::new(dtype, request, context)?
        };
        Ok(Self {
            recorder,
            writers,
            copied: CopyStats::default(),
            #[cfg(feature = "universal-format-io")]
            samples,
        })
    }

    pub(in super::super) fn build(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.recorder.build(array, &mut self.copied, context)?;
        #[cfg(feature = "universal-format-io")]
        if let Some(samples) = self.samples.as_mut() {
            samples.capture(array, context)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in super::super) fn stage(
        self,
        dtype: &DType,
        metrics: &Metrics<'_>,
        context: &NativeExecutionContext<'_>,
        request: &VortexQueryPrimitiveRequest,
        policy: VortexLocalPrimitiveExecutionPolicy,
        targets: &[(PathBuf, Format)],
        overwrite: bool,
        validate: impl FnMut(&Path) -> Result<()>,
    ) -> Result<(
        output_fanout::Staged<VortexLocalPrimitiveRowExportReport>,
        VortexRelationalOutputReplay,
    )> {
        let replay = self.recorder.finish(context)?;
        let copied = self.copied;
        let mut report = VortexRelationalOutputReplay {
            batches_detached: copied.batches,
            rows_detached: copied.rows,
            buffer_bytes_copied: copied.buffer_bytes,
            spilled: replay.is_spilled(),
            replays: targets.len(),
            spill: None,
            shared_spill_peak_disk_bytes: None,
            capability_decisions: NativeIoCapabilityDecisions::default(),
        };
        report.record_capture()?;
        let (mut writers, _writer_metadata) = self.writers.into_parts();
        #[cfg(feature = "universal-format-io")]
        let profile = match self.samples {
            Some(samples) => samples.finish(copied.rows, context)?,
            None => None,
        };
        for writer in &mut writers {
            writer.bind_replay(
                copied.rows,
                #[cfg(feature = "universal-format-io")]
                profile.as_ref(),
            )?;
        }
        let mut writers = writers.into_iter();
        let staged = output_fanout::stage_owned(targets, overwrite, validate, |path, _| {
            let writer = writers
                .next()
                .ok_or_else(|| failed("prepared output adapter is absent"))?;
            let mut invoked = false;
            let mut producer =
                |ctx: &NativeExecutionContext<'_>,
                 batch_rows: usize,
                 consume: &mut dyn FnMut(ArrayRef) -> Result<bool>| {
                    if std::mem::replace(&mut invoked, true) {
                        return Err(failed("output replay was invoked twice"));
                    }
                    // A merged run must not amplify the producer's transient reservation.
                    let rows = batch_rows.min(copied.max_batch_rows.max(1));
                    replay.produce(dtype, metrics, ctx, rows, copied.rows, consume)
                };
            let output = writer.stage(
                request,
                path,
                false,
                policy,
                Some(&mut producer),
                context.cancellation(),
                Some(context),
            )?;
            if !invoked || output.result.rows_written != copied.rows {
                return Err(failed("output adapter did not consume the complete replay"));
            }
            report.record_delivery()?;
            Ok(output)
        })?;
        // Release readers before the producer finalizes the shared spill scope.
        drop(replay);
        Ok((staged, report))
    }
}

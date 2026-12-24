//! Complete the bounded native writer task before returning a fallible result.
//!
//! Vortex 0.90's blocking push writer queues one array and spawns a layout task.
//! Dropping a healthy writer, or returning a sink error from its output future,
//! cancels that task without joining it. On an idle resident runtime its buffers
//! can remain alive. Keep the sequential Flat strategy and native serialization;
//! drain only already accepted input, never the producer, before releasing it.

use crate::native_file_statistics::FileStatisticsReservation;
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use vortex::{
    array::{ArrayRef, dtype::DType},
    error::{VortexResult, vortex_err},
    file::{BlockingWriter, WriteOptionsSessionExt as _, WriteSummary},
    io::runtime::BlockingRuntime,
    layout::LayoutStrategy,
    session::VortexSession,
};

#[derive(Clone, Default)]
struct SinkFailure(Arc<Mutex<Option<io::Error>>>, Arc<AtomicBool>);

impl SinkFailure {
    fn has_error(&self) -> bool {
        self.1.load(Ordering::Acquire)
    }

    fn take(&self) -> Option<io::Error> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    fn record(&self, error: io::Error) {
        let mut failure = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if failure.is_none() {
            *failure = Some(error);
            self.1.store(true, Ordering::Release);
        }
    }
}

pub(super) struct NativeWriter<'runtime, 'sink, B: BlockingRuntime> {
    writer: Option<BlockingWriter<'runtime, 'sink, B>>,
    failure: SinkFailure,
    statistics: Option<FileStatisticsReservation>,
}

pub(super) struct NativeWriteSummary {
    summary: WriteSummary,
    // Keep the completed footer charged until its final consumer releases it.
    _statistics: Option<FileStatisticsReservation>,
}

impl NativeWriteSummary {
    pub(super) fn row_count(&self) -> u64 {
        self.summary.row_count()
    }

    pub(super) fn footer(&self) -> &vortex::file::Footer {
        self.summary.footer()
    }
}

impl<'runtime, 'sink, B: BlockingRuntime> NativeWriter<'runtime, 'sink, B> {
    /// Allow a payload-producing layout to stop its remaining reads while the
    /// native writer still joins/drains already accepted work after sink failure.
    #[cfg(all(feature = "native-binary-objects", unix))]
    pub(super) fn failure_signal(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.failure.1)
    }

    pub(super) fn new(
        session: &VortexSession,
        runtime: &'runtime B,
        sink: impl io::Write + Unpin + Send + 'sink,
        dtype: DType,
        strategy: Arc<dyn LayoutStrategy>,
    ) -> Self {
        Self::with_statistics(session, runtime, sink, dtype, strategy, None)
    }

    #[cfg(all(feature = "vortex-write", unix))]
    pub(super) fn persisted(
        session: &VortexSession,
        runtime: &'runtime B,
        sink: impl io::Write + Unpin + Send + 'sink,
        dtype: DType,
        strategy: Arc<dyn LayoutStrategy>,
        statistics: FileStatisticsReservation,
    ) -> Self {
        Self::with_statistics(session, runtime, sink, dtype, strategy, Some(statistics))
    }

    fn with_statistics(
        session: &VortexSession,
        runtime: &'runtime B,
        sink: impl io::Write + Unpin + Send + 'sink,
        dtype: DType,
        strategy: Arc<dyn LayoutStrategy>,
        statistics: Option<FileStatisticsReservation>,
    ) -> Self {
        let failure = SinkFailure::default();
        let selected_statistics = if statistics.is_some() {
            use vortex::array::stats::Stat;
            [
                Stat::Min,
                Stat::Max,
                Stat::Sum,
                Stat::NullCount,
                Stat::NaNCount,
            ]
            .iter()
            .copied()
            .filter_map(vortex::aggregates::stat_aggregate_fn)
            .collect()
        } else {
            Vec::new()
        };
        let writer = session
            .write_options()
            .with_strategy(strategy)
            .with_file_statistics(selected_statistics)
            .blocking(runtime)
            .writer(
                DrainAfterFailure {
                    sink,
                    failure: failure.clone(),
                },
                dtype,
            );
        Self {
            writer: Some(writer),
            failure,
            statistics,
        }
    }

    pub(super) fn push(&mut self, array: ArrayRef) -> VortexResult<()> {
        let result = self
            .writer
            .as_mut()
            .ok_or_else(|| vortex_err!("native writer is already closed"))?
            .push(array);
        if result.is_err() {
            // A provider/layout error has consumed the fused terminal future.
            // Sink errors are handled below; never finish this future twice.
            self.writer.take();
            self.statistics.take();
        } else if self.failure.has_error() {
            self.drain();
        } else {
            return result;
        }
        match self.failure.take() {
            Some(error) => Err(error.into()),
            None => result,
        }
    }

    pub(super) fn finish(mut self) -> VortexResult<NativeWriteSummary> {
        let result = self
            .writer
            .take()
            .ok_or_else(|| vortex_err!("native writer is already closed"))?
            .finish();
        match self.failure.take() {
            Some(error) => Err(error.into()),
            None => result.map(|summary| NativeWriteSummary {
                summary,
                _statistics: self.statistics.take(),
            }),
        }
    }

    #[cfg(all(test, feature = "vortex-write", unix))]
    pub(super) fn buffered_bytes(&self) -> u64 {
        self.writer
            .as_ref()
            .map_or(0, BlockingWriter::buffered_bytes)
    }

    fn drain(&mut self) {
        if let Some(writer) = self.writer.take() {
            // Closing input joins the layout task; failed output is discarded by
            // the adapter. A producer error remains the caller's original error.
            let _ = writer.finish();
        }
        self.statistics.take();
    }
}

impl<B: BlockingRuntime> Drop for NativeWriter<'_, '_, B> {
    fn drop(&mut self) {
        // The fallible API guarantees cleanup. Do not re-poll a provider future
        // that panicked while unwinding and risk a second panic in destruction.
        if !std::thread::panicking() {
            self.drain();
        }
    }
}

/// Preserve the first real sink error, then consume only pending native output
/// without touching that sink. `NativeWriter` checks after each push and finish,
/// so failure cannot become a successful summary or demand more producer input.
struct DrainAfterFailure<W> {
    sink: W,
    failure: SinkFailure,
}

impl<W: io::Write> io::Write for DrainAfterFailure<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.failure.has_error() {
            return Ok(bytes.len());
        }
        match self.sink.write(bytes) {
            Ok(0) if !bytes.is_empty() => {
                self.failure
                    .record(io::Error::from(io::ErrorKind::WriteZero));
                Ok(bytes.len())
            }
            Ok(written) => Ok(written),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Err(error),
            Err(error) => {
                self.failure.record(error);
                Ok(bytes.len())
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.failure.has_error()
            && let Err(error) = self.sink.flush()
        {
            self.failure.record(error);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "local_primitive_native_writer_tests.rs"]
mod tests;

//! Bounded native admission and logical credits for immutable output.
//! Payload leases remain with their existing Vortex/Arrow owners.

use super::{
    BATCH_ROWS, NodeKind, PreparedRoot, PreparedVortexRelational, ScanSource, failed,
    source_path::{self, Step},
    transform,
};
use shardloom_core::Result;
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use vortex::array::dtype::{DType, PType};

const WINDOW_BYTES: usize = 4 << 20;
const BATCH_BYTES: usize = 2 << 20;
const METADATA_BYTES: u64 = 1024;
// Two full turns of the credit ledger. Do not change the policy after
// one short batch or a transient pause between physical regions.
const READY_STREAK: u8 = 4;

/// The transport declares its actual protocol at first demand. Only an
/// explicit request with ordered acknowledgments and a terminal validation
/// barrier can offer space for an outstanding successor.
#[derive(Clone, Copy)]
pub enum OutputConsumer {
    /// Acknowledge each batch before advancing.
    Direct,
    /// Drain every FIFO acknowledgment before certifying the source.
    Fifo {
        /// Total outstanding owners, including the one under consumption.
        capacity: usize,
        /// Maximum referenced bytes in one batch.
        batch_bytes: u64,
        /// Maximum referenced bytes across all outstanding batches.
        window_bytes: u64,
        /// Accept short batches at arbitrary physical boundaries.
        variable_batches: bool,
    },
}

#[cfg(test)]
impl OutputConsumer {
    pub(super) const TEST_FIFO: Self = Self::Fifo {
        capacity: 2,
        batch_bytes: BATCH_BYTES as u64,
        window_bytes: WINDOW_BYTES as u64,
        variable_batches: true,
    };
}

#[derive(Clone, Copy)]
enum Partition {
    Native,
    Physical,
}

// The producer and the final certification boundary each hold one handle.
// Only the final acknowledgment publishes a batch count. There is no
// synchronization on intermediate enqueues or ordinary delivery.
pub(super) struct Completion {
    expected_rows: usize,
    acknowledged: AtomicUsize,
    metadata: MemoryLease,
}

impl Completion {
    pub(super) fn verify(&self, rows: u64, batches: u64) -> Result<()> {
        let acknowledged = self.acknowledged.load(Ordering::Acquire);
        if acknowledged == 0 || rows != self.expected_rows as u64 || batches != acknowledged as u64
        {
            return Err(failed(
                "output window lacks exact delivery and final acknowledgment",
            ));
        }
        Ok(())
    }
}

/// Two ordered, unacknowledged output slots under the original native grant.
/// Acknowledgment releases only logical credits, never a payload reservation.
pub struct OutputCreditWindow {
    partition: Partition,
    completion: Arc<Completion>,
    produced_rows: usize,
    produced_batches: usize,
    credits: [(usize, usize); 2],
    head: usize,
    count: usize,
    bytes: usize,
    ready_streak: u8,
}

impl OutputCreditWindow {
    fn new(rows: usize, pool: &LiveMemoryPool) -> Result<Self> {
        // Reserve before constructing the fixed ledger. No payload allowance
        // or replacement memory pool is created by this policy.
        Ok(Self::admitted(
            rows,
            Partition::Native,
            pool.reserve(METADATA_BYTES)?,
        ))
    }

    fn admitted(expected_rows: usize, partition: Partition, metadata: MemoryLease) -> Self {
        Self {
            partition,
            completion: Arc::new(Completion {
                expected_rows,
                acknowledged: AtomicUsize::new(0),
                metadata,
            }),
            produced_rows: 0,
            produced_batches: 0,
            credits: [(0, 0); 2],
            head: 0,
            count: 0,
            bytes: 0,
            ready_streak: 0,
        }
    }

    pub(super) fn completion(&self) -> Arc<Completion> {
        Arc::clone(&self.completion)
    }

    #[must_use]
    pub fn expected_rows(&self) -> usize {
        self.completion.expected_rows
    }

    #[must_use]
    pub fn metadata_bytes(&self) -> u64 {
        self.completion.metadata.bytes()
    }

    /// Charge a batch before it can enter the channel. Returns its exact ordinal.
    /// # Errors
    /// Rejects extra/malformed batches, oversized references or exhausted slots.
    pub fn enqueue(&mut self, rows: usize, referenced_bytes: usize) -> Result<usize> {
        let produced = self
            .produced_rows
            .checked_add(rows)
            .ok_or_else(|| failed("output window row count overflowed"))?;
        let batches = self
            .produced_batches
            .checked_add(1)
            .ok_or_else(|| failed("output window batch count overflowed"))?;
        let remaining = self.expected_rows() - self.produced_rows;
        let admitted = if remaining == 0 {
            self.produced_batches == 0 && rows == 0
        } else {
            match self.partition {
                Partition::Native => rows == remaining.min(BATCH_ROWS),
                Partition::Physical => (1..=remaining.min(BATCH_ROWS)).contains(&rows),
            }
        };
        if !admitted {
            return Err(failed("output window changed the admitted batch partition"));
        }
        let bytes = self
            .bytes
            .checked_add(referenced_bytes)
            .ok_or_else(|| failed("output window referenced-byte count overflowed"))?;
        if self.ready_streak == READY_STREAK && self.count != 0 {
            return Err(failed("output window requires the previous acknowledgment"));
        }
        if self.count == 2 || referenced_bytes > BATCH_BYTES || bytes > WINDOW_BYTES {
            return Err(failed(
                "output window exceeds two batches, 2 MiB per batch or 4 MiB total",
            ));
        }
        let ordinal = self.produced_batches;
        self.credits[(self.head + self.count) % 2] = (ordinal, referenced_bytes);
        self.count += 1;
        self.bytes = bytes;
        self.produced_rows = produced;
        self.produced_batches = batches;
        Ok(ordinal)
    }

    /// After a physical send, check only the predecessor that would have
    /// required a blocking wait anyway. Repeatedly finding its request
    /// already queued means the consumer is keeping up. Drain each subsequent
    /// batch directly for this stream. One late request resets the evidence.
    /// Native partitions and the final barrier keep their original protocol.
    ///
    /// # Errors
    /// Propagates consumer errors and rejects an invalid FIFO ordinal without
    /// releasing the logical credit or changing the policy.
    pub fn poll_previous(
        &mut self,
        poll: impl FnOnce() -> Result<Option<usize>>,
    ) -> Result<Option<usize>> {
        if !matches!(self.partition, Partition::Physical)
            || self.count != 2
            || self.produced_rows == self.expected_rows()
        {
            return Ok(None);
        }
        let Some(ordinal) = poll()? else {
            self.ready_streak = 0;
            return Ok(None);
        };
        self.acknowledge(ordinal)?;
        self.ready_streak += 1;
        Ok(Some(ordinal))
    }

    /// Exhausted delivery slots and every final acknowledgment form barriers.
    #[must_use]
    pub fn requires_acknowledgment(&self) -> bool {
        self.count == 2
            || (self.count != 0
                && (self.produced_rows == self.expected_rows()
                    || self.ready_streak == READY_STREAK))
    }

    #[must_use]
    pub fn oldest_ordinal(&self) -> Option<usize> {
        (self.count != 0).then(|| self.credits[self.head].0)
    }

    /// Release a logical slot only after receiving its actual acknowledgment.
    /// # Errors
    /// Rejects out-of-order, duplicate or unsolicited acknowledgments unchanged.
    pub fn acknowledge(&mut self, ordinal: usize) -> Result<()> {
        if self.oldest_ordinal() != Some(ordinal) {
            return Err(failed(
                "output window acknowledgment is duplicate or out of order",
            ));
        }
        self.bytes -= self.credits[self.head].1;
        self.credits[self.head] = (0, 0);
        self.head = (self.head + 1) % 2;
        self.count -= 1;
        if self.count == 0 && self.produced_rows == self.expected_rows() {
            self.completion
                .acknowledged
                .store(self.produced_batches, Ordering::Release);
        }
        Ok(())
    }

    /// Check the final barrier before accepting the native completion evidence.
    /// # Errors
    /// Rejects incomplete output or a remaining logical credit.
    pub fn finish(&self) -> Result<()> {
        if self.produced_rows != self.expected_rows()
            || self.produced_batches == 0
            || self.count != 0
            || self.bytes != 0
        {
            return Err(failed(
                "output window finished before all output acknowledgments",
            ));
        }
        Ok(())
    }
}

impl PreparedVortexRelational {
    pub(super) fn output_credit_window(
        &self,
        consumer: OutputConsumer,
    ) -> Result<Option<OutputCreditWindow>> {
        let OutputConsumer::Fifo {
            capacity,
            batch_bytes,
            window_bytes,
            variable_batches,
        } = consumer
        else {
            return Ok(None);
        };
        if capacity < 2 || batch_bytes < BATCH_BYTES as u64 || window_bytes < WINDOW_BYTES as u64 {
            return Ok(None);
        }
        let Some((rows, partition)) = self.output_extent() else {
            return Ok(None);
        };
        let pool = self.session.memory();
        match partition {
            Partition::Native => OutputCreditWindow::new(rows, pool).map(Some),
            Partition::Physical if !variable_batches || rows <= BATCH_ROWS => Ok(None),
            Partition::Physical => {
                let snapshot = pool.snapshot();
                if snapshot.limit_bytes.saturating_sub(snapshot.reserved_bytes)
                    < METADATA_BYTES + WINDOW_BYTES as u64
                {
                    return Ok(None);
                }
                Ok(pool
                    .try_reserve(METADATA_BYTES)?
                    .map(|metadata| OutputCreditWindow::admitted(rows, partition, metadata)))
            }
        }
    }

    // An exact input count becomes an output count only through a single
    // cardinality-preserving scan and its permitted projection.
    fn output_extent(&self) -> Option<(usize, Partition)> {
        if self.spill.is_some()
            || !self.preparation_sources.is_empty()
            || !self.repeated_files.is_empty()
            || !self.owned_array_sources.is_empty()
        {
            return None;
        }
        let PreparedRoot::Bound(root) = &self.root else {
            return None;
        };
        if !(1..=64).contains(&root.fields.len()) {
            return None;
        }
        let memory = !self.memory_sources.is_empty();
        let mut projections = 0;
        let source = source_path::walk(&root.kind, &root.fields, |step| match step {
            Step::ProjectionKernel(_) if !memory => Some(()),
            Step::Project(_, expressions)
                if projections == 0 && (memory || transform::column_projection(expressions)) =>
            {
                projections += 1;
                Some(())
            }
            _ => None,
        })?;
        let NodeKind::Scan {
            source,
            plan,
            predicate: None,
            residual: None,
            ..
        } = source.kind
        else {
            return None;
        };
        if plan.filter.is_some()
            || plan.pushdown_predicate.is_some()
            || plan.residual_predicate.is_some()
            || plan.source_order_limit.is_some()
            || plan.source_order_offset != 0
            || !plan.embedded_derived_column_rewrites.is_empty()
        {
            return None;
        }
        if let ScanSource::Memory(projection) = source {
            if self.memory_sources.len() != 1
                || !self.sources.is_empty()
                || !self.source_paths.is_empty()
                || !self.batch_sources.is_empty()
                || root
                    .fields
                    .iter()
                    .any(|(_, dtype)| !matches!(dtype, DType::Primitive(PType::I64, _)))
            {
                return None;
            }
            return projection
                .complete_output_rows()
                .filter(|&rows| rows <= 65_536)
                .map(|rows| (rows, Partition::Native));
        }
        if memory
            || root
                .fields
                .iter()
                .any(|(_, dtype)| !matches!(dtype, DType::Bool(_) | DType::Primitive(..)))
        {
            return None;
        }
        let rows = match (
            source,
            self.sources.as_slice(),
            self.batch_sources.as_slice(),
        ) {
            (ScanSource::File(0), [held], []) => held.complete_output_rows(),
            (ScanSource::Batch { index: 0, .. }, [], [declaration])
                if declaration.usage.admits_independent_read() =>
            {
                declaration
                    .local
                    .as_ref()
                    .and_then(|held| held.complete_output_rows())
            }
            _ => None,
        };
        rows.map(|rows| (rows, Partition::Physical))
    }
}

#[cfg(test)]
#[path = "local_primitive_relational_credit_window_tests.rs"]
mod tests;

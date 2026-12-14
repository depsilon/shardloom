//! Bind each native batch once. Scheduling can move field resolution and
//! identity preparation to the resident pool. Selection, exact equality,
//! payload ownership and split evidence always advance in source order.

use super::{
    ArrayRef, BoundUnary, EvidenceOwners, NativeBatch, NativeExecutionContext, PreparedVortexUnary,
    ReservedVec, Result, UnaryOutput, VortexQueryPrimitiveKind as Kind, failed, select,
    values::UnaryInput, vortex_error,
};
use crate::local_primitives::{
    VortexReaderBackedSplitEvidence,
    aggregate_chunk_jobs::{
        AggregateChunkJobs, CompletedChunk, initial_selection_bytes, selection_window,
        submit_with_backpressure,
    },
};
use crate::resident_session::WorkerExecutionDelta;
use std::sync::Arc;
use vortex::layout::scan::{scan_builder::ScanBuilder, split_by::SplitBy};

impl BoundUnary {
    // Sampling optional identities must never observe a key ahead of its
    // predicate or the requested prefix. Other operators have their own keys.
    fn identity_columns(&self) -> Option<&[usize]> {
        (self.predicate.is_none()
            && self.request.source_order_limit.is_none()
            && matches!(
                self.request.kind,
                Kind::DistinctRows | Kind::DropDuplicateRows | Kind::DuplicateMaskRows
            ))
        .then_some(self.key_indices())
    }

    pub(super) fn bind_input(
        &self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<UnaryInput> {
        bind(array, &self.columns, self.identity_columns(), context)
    }
}

fn bind(
    array: &ArrayRef,
    columns: &[String],
    identity: Option<&[usize]>,
    context: &NativeExecutionContext<'_>,
) -> Result<UnaryInput> {
    context.check_cancelled()?;
    UnaryInput::bind(
        NativeBatch::new(array, columns, context)?,
        identity,
        context,
    )
}

struct Chunk {
    input: UnaryInput,
    dtype: String,
    encoding: String,
    nchildren: usize,
    nbuffers: usize,
}

impl Chunk {
    fn new(
        array: &ArrayRef,
        columns: &[String],
        identity: Option<&[usize]>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Ok(Self {
            input: bind(array, columns, identity, context)?,
            dtype: array.dtype().to_string(),
            encoding: array.encoding_id().to_string(),
            nchildren: array.nchildren(),
            nbuffers: array.nbuffers(),
        })
    }
}

fn deliver(
    completed: CompletedChunk<(Chunk, WorkerExecutionDelta)>,
    context: &NativeExecutionContext<'_>,
    consume: &mut impl FnMut(Chunk) -> Result<bool>,
) -> Result<bool> {
    completed.consume_owned(|(chunk, delta)| {
        context.merge_worker_delta(delta)?;
        consume(chunk)
    })
}

impl PreparedVortexUnary {
    fn read_ordered(
        &self,
        scan: ScanBuilder<ArrayRef>,
        context: &NativeExecutionContext<'_>,
        mut consume: impl FnMut(Chunk) -> Result<bool>,
    ) -> Result<()> {
        let workers = shardloom_exec::compute_pool::bounded_cpu_parallelism(
            self.policy
                .resource_envelope
                .max_parallelism
                .min(context.cpu_lanes()),
        );
        let identity = self.bound.identity_columns();
        let budget = context.memory().snapshot().limit_bytes;
        // Prefix requests stay demand-driven, including across scan splits.
        let mut queue = if workers >= 2
            && context.provider_background_workers() == 0
            && matches!(
                self.bound.request.kind,
                Kind::DistinctRows | Kind::DropDuplicateRows
            )
            && let Some(keys) = identity
            && let Some(pool) = context.shared_compute_pool(workers)?
        {
            let jobs = AggregateChunkJobs::for_operation_with_pool(
                workers,
                selection_window(workers),
                budget,
                context.memory().clone(),
                Some(context.cancellation()),
                Some(&pool),
            )?;
            let scope = self
                .session
                .worker_execution_scope(context, jobs.cancellation().clone())?;
            Some((
                jobs,
                scope,
                Arc::<[String]>::from(self.bound.columns.as_slice()),
                Arc::<[usize]>::from(keys),
            ))
        } else {
            None
        };
        for array in scan
            .into_array_iter(context.runtime())
            .map_err(vortex_error)?
        {
            context.check_cancelled()?;
            let array = array.map_err(vortex_error)?;
            let done = if let Some((jobs, scope, columns, keys)) = &mut queue {
                submit_with_backpressure(
                    jobs,
                    initial_selection_bytes(array.len(), columns.len(), budget),
                    || {
                        let scope = scope.clone();
                        let array = array.clone();
                        let columns = Arc::clone(columns);
                        let keys = Arc::clone(keys);
                        move |worker, estimate| {
                            worker.check_cancelled()?;
                            // Exact field and identity leases replace the queue estimate.
                            estimate.resize(0)?;
                            scope.with_context(|ctx| Chunk::new(&array, &columns, Some(&keys), ctx))
                        }
                    },
                    |completed| deliver(completed, context, &mut consume),
                )?
            } else {
                consume(Chunk::new(&array, &self.bound.columns, identity, context)?)?
            };
            if done {
                return Ok(());
            }
        }
        if let Some((mut jobs, ..)) = queue {
            while let Some(completed) = jobs.join_next()? {
                if deliver(completed, context, &mut consume)? {
                    return Ok(());
                }
            }
            jobs.retire()?;
        }
        Ok(())
    }

    pub(super) fn consume_scan(
        &self,
        file: &vortex::file::VortexFile,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
        state: &mut select::State,
        splits: &mut ReservedVec<VortexReaderBackedSplitEvidence>,
        evidence: &mut EvidenceOwners,
    ) -> Result<usize> {
        let mut scan = file
            .scan()
            .map_err(vortex_error)?
            .with_ordered(true)
            .with_split_by(SplitBy::RowCount(8192))
            .with_concurrency(1);
        if let Some(filter) = &self.plan.filter {
            scan = scan.with_filter(crate::local_primitives::bind_vortex_scan_expr(
                file, filter,
            )?);
        }
        if let Some(projection) = &self.plan.projection {
            scan = scan.with_projection(crate::local_primitives::bind_vortex_scan_expr(
                file, projection,
            )?);
        }
        if self.bound.request.kind == Kind::TailRows {
            let limit = self
                .bound
                .request
                .source_order_limit
                .ok_or_else(|| failed("tail limit is absent"))? as u64;
            scan = scan.with_row_range(file.row_count().saturating_sub(limit)..file.row_count());
        }
        let uri = self
            .bound
            .request
            .source_uri
            .as_ref()
            .ok_or_else(|| failed("source URI is absent"))?;
        let mut max_chunk_rows = 0;
        self.read_ordered(scan, context, |chunk| {
            let rows = chunk.input.batch.source_rows;
            evidence.reserve_chunk(context, self.bound.columns.len(), uri.as_str().len())?;
            splits.reserve_one()?;
            splits
                .values
                .push(VortexReaderBackedSplitEvidence::local_scan_chunk(
                    uri.clone(),
                    splits.values.len(),
                    rows,
                    chunk.dtype,
                    chunk.encoding,
                    chunk.nchildren,
                    chunk.nbuffers,
                )?);
            max_chunk_rows = max_chunk_rows.max(rows);
            state.consume(&self.bound, chunk.input, context, output)
        })?;
        Ok(max_chunk_rows)
    }
}

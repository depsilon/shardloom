//! One ordered chunk loop for serial, worker and spill execution. The scan
//! assigns physical positions before dispatch. Workers reduce private candidates
//! and the owner merges them in source order under the same memory grant.

use super::{
    Result, SortRowCandidate, VortexReaderBackedSplitEvidence, VortexSortTiePolicy,
    aggregate_chunk_jobs::{AggregateChunkJobs, CompletedChunk, submit_with_backpressure},
    materialized_sort_row_values_by_indices, native_sort_block,
    result_batch::add,
    retain_sort_top_window, row_export_materialized_row_count, sort_candidate_source_ordinal,
    sort_chunk_pruned_by_topk_threshold, sort_chunk_topk_threshold_pruning_admitted, sort_memory,
    sort_spill, vortex_error,
};
use crate::{DatasetUri, VortexAggregateOrderExpr, resident_session::NativeExecutionContext};
use shardloom_exec::{
    compute_pool::{CancellationToken, ComputePool},
    live_memory::{LiveMemoryPool, MemoryLease},
};
use std::sync::Arc;
use vortex::{
    array::{ArrayRef, VortexSessionExecute as _},
    io::runtime::BlockingRuntime,
    layout::scan::scan_builder::ScanBuilder,
    session::VortexSession,
};

const MAX_PARALLEL_SORT_WINDOW: usize = 8;

pub(super) struct Keys {
    pub(super) columns: Vec<String>,
    pub(super) value_indices: Vec<usize>,
    pub(super) order_indices: Vec<usize>,
    pub(super) order_by: Vec<VortexAggregateOrderExpr>,
    pub(super) tie_policy: VortexSortTiePolicy,
    pub(super) retained_cap: usize,
    pub(super) flush_threshold: usize,
    pub(super) source_id: Option<usize>,
    pub(super) uniform: bool,
    pub(super) spill: bool,
}

impl Keys {
    fn bounded(&self) -> bool {
        self.uniform && !self.spill && self.tie_policy != VortexSortTiePolicy::All
    }

    fn order(&self) -> native_sort_block::Spec<'_> {
        native_sort_block::Spec {
            value_indices: &self.value_indices,
            order_indices: &self.order_indices,
            order_by: &self.order_by,
            tie_policy: self.tie_policy,
            retained_cap: self.retained_cap,
            source_id_index: self.source_id,
        }
    }

    fn retain(&self, candidates: &mut Vec<SortRowCandidate>) {
        if self.bounded() && candidates.len() > self.retained_cap {
            retain_sort_top_window(
                candidates,
                &self.order_by,
                &self.order_indices,
                self.retained_cap,
                self.tie_policy,
            );
        }
    }
}

#[derive(Default)]
pub(super) struct State {
    pub(super) candidates: Vec<SortRowCandidate>,
    pub(super) rows: usize,
    pub(super) reader_splits: Vec<VortexReaderBackedSplitEvidence>,
    pub(super) max_chunk_rows: usize,
    pub(super) pruned_chunks: usize,
    pub(super) pruned_rows: usize,
    pub(super) native_work: native_sort_block::Work,
    pub(super) grant: Option<MemoryLease>,
}

#[derive(Clone, Copy)]
struct Address {
    partition: usize,
    ordinal: usize,
    source_base: usize,
}

struct ChunkWork {
    rows: usize,
    dtype: String,
    encoding: String,
    children: usize,
    buffers: usize,
    scratch_bytes: u64,
    native: Option<native_sort_block::Work>,
    pruned: bool,
}

impl ChunkWork {
    fn new(chunk: &ArrayRef, scratch_bytes: u64) -> Self {
        Self {
            rows: chunk.len(),
            dtype: chunk.dtype().to_string(),
            encoding: chunk.encoding_id().to_string(),
            children: chunk.nchildren(),
            buffers: chunk.nbuffers(),
            scratch_bytes,
            native: None,
            pruned: false,
        }
    }
}

struct Extracted {
    work: ChunkWork,
    candidates: Vec<SortRowCandidate>,
}

type Flush<'a> = dyn FnMut(&mut Vec<SortRowCandidate>) -> Result<()> + 'a;

#[allow(clippy::too_many_arguments)]
fn append_chunk(
    keys: &Keys,
    chunk: &ArrayRef,
    address: Address,
    session: &VortexSession,
    cancellation: &CancellationToken,
    scratch: &mut MemoryLease,
    destination: Option<(&mut MemoryLease, usize)>,
    candidates: &mut Vec<SortRowCandidate>,
    mut flush: Option<&mut Flush<'_>>,
) -> Result<ChunkWork> {
    cancellation.check()?;
    let mut execution = session.create_execution_ctx();
    let mut input = native_sort_block::Input::bind(chunk, &keys.columns)?;
    let prepared = if keys.bounded() {
        input.prepare(keys.order(), cancellation, &mut execution)?
    } else {
        None
    };
    let bytes = if let Some(prepared) = &prepared {
        prepared.scratch_bytes()?
    } else {
        // A declined layout still needs the full scalar grant before decoding.
        scratch.resize(sort_memory::scalar_scratch_bytes(
            chunk.len(),
            keys.columns.len(),
        ))?;
        input.scalar_scratch(&mut execution)?
    };
    scratch.resize(bytes)?;
    if let Some((grant, splits)) = destination {
        sort_memory::reserve_candidates(grant, candidates, bytes, splits)?;
    }
    let rows = chunk.len();
    let mut work = ChunkWork::new(chunk, bytes);
    if let Some(prepared) = prepared {
        let native = prepared.append(
            address.ordinal,
            address.partition,
            address.source_base,
            candidates,
        )?;
        work.pruned = rows != 0 && native.candidate_rows == 0;
        work.native = Some(native);
        return Ok(work);
    }

    let columns = input.into_values(&mut execution)?;
    let count = row_export_materialized_row_count(&columns, rows)?;
    if count != rows {
        return Err(super::ShardLoomError::InvalidOperation(
            "sort key columns changed length; no fallback execution was attempted".into(),
        ));
    }
    if keys.bounded()
        && sort_chunk_topk_threshold_pruning_admitted(
            rows,
            keys.retained_cap,
            candidates.len(),
            keys.tie_policy,
        )
    {
        keys.retain(candidates);
        if sort_chunk_pruned_by_topk_threshold(
            &columns,
            rows,
            candidates,
            &keys.order_by,
            &keys.value_indices,
            &keys.order_indices,
            keys.retained_cap,
            keys.tie_policy,
            address.ordinal,
        )? {
            work.pruned = true;
            return Ok(work);
        }
    }
    for row in 0..rows {
        if row.is_multiple_of(4096) {
            cancellation.check()?;
        }
        candidates.push(SortRowCandidate {
            ordinal: add(address.ordinal, row)?,
            source_partition_index: address.partition,
            source_ordinal: sort_candidate_source_ordinal(
                &columns,
                row,
                address.source_base,
                row,
                keys.source_id,
            )?,
            values: materialized_sort_row_values_by_indices(&columns, row, &keys.value_indices)?,
        });
        if let Some(flush) = flush.as_mut() {
            flush(candidates)?;
        }
    }
    Ok(work)
}

impl State {
    fn record(&mut self, source: &DatasetUri, keys: &Keys, work: ChunkWork) -> Result<()> {
        let split = VortexReaderBackedSplitEvidence::local_scan_chunk(
            source.clone(),
            self.reader_splits.len(),
            work.rows,
            work.dtype,
            work.encoding,
            work.children,
            work.buffers,
        )?;
        self.reader_splits.push(split);
        self.rows = add(self.rows, work.rows)?;
        self.max_chunk_rows = self.max_chunk_rows.max(work.rows);
        if work.pruned {
            self.pruned_chunks = add(self.pruned_chunks, 1)?;
            self.pruned_rows = add(self.pruned_rows, work.rows)?;
        }
        if let Some(native) = &work.native {
            self.native_work.add(native)?;
        }
        // A locally selected prefix can never contribute more than K
        // final positions. Release losing payloads before the next worker
        // transfers its grant. Larger and unproved blocks keep the existing
        // amortized flush threshold.
        let selected = work.native.is_some()
            && super::native_order::bounded_prefix(keys.retained_cap, work.rows);
        if selected || self.candidates.len() > keys.flush_threshold {
            keys.retain(&mut self.candidates);
        }
        Ok(())
    }

    fn merge(
        &mut self,
        source: &DatasetUri,
        keys: &Keys,
        completed: CompletedChunk<Extracted>,
    ) -> Result<()> {
        // The worker lease must cover its candidate values through transfer.
        completed.consume_owned(|mut extracted| {
            self.reserve(extracted.work.scratch_bytes)?;
            self.candidates.append(&mut extracted.candidates);
            self.record(source, keys, extracted.work)
        })
    }

    fn reserve(&mut self, scratch: u64) -> Result<()> {
        if let Some(grant) = &mut self.grant {
            sort_memory::reserve_candidates(
                grant,
                &self.candidates,
                scratch,
                self.reader_splits.len(),
            )?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub(super) fn scan(
        &mut self,
        scan: ScanBuilder<ArrayRef>,
        runtime: &impl BlockingRuntime,
        session: &VortexSession,
        context: &NativeExecutionContext<'_>,
        source: &DatasetUri,
        partition: usize,
        keys: &Arc<Keys>,
        workers: usize,
        pool: Option<&Arc<ComputePool>>,
        mut spill: Option<&mut sort_spill::NumericSortSpill>,
    ) -> Result<usize> {
        let memory = context.memory();
        let mut jobs = if workers >= 2 {
            Some(AggregateChunkJobs::<Extracted>::for_operation_with_pool(
                workers,
                workers.saturating_mul(2).clamp(2, MAX_PARALLEL_SORT_WINDOW),
                memory.snapshot().limit_bytes,
                memory.clone(),
                Some(context.cancellation()),
                pool,
            )?)
        } else {
            None
        };
        let start = self.rows;
        let mut next = start;
        let mut chunks = scan.into_array_iter(runtime).map_err(vortex_error)?;
        loop {
            context.check_cancelled()?;
            let Some(chunk) = chunks.next() else { break };
            context.check_cancelled()?;
            let chunk = chunk.map_err(vortex_error)?;
            let address = Address {
                partition,
                ordinal: next,
                source_base: next - start,
            };
            next = add(next, chunk.len())?;
            let scalar = sort_memory::scalar_scratch_bytes(chunk.len(), keys.columns.len());
            let estimate = if keys.bounded() {
                keys.order()
                    .initial_scratch(chunk.len(), keys.columns.len())
            } else {
                scalar
            };
            if let Some(jobs) = &mut jobs {
                let estimate = estimate.min(memory.snapshot().limit_bytes);
                // Leave room for the general layout until a worker can inspect it.
                drain_headroom(jobs, memory, scalar.max(estimate), source, keys, self)?;
                let cancellation = jobs.cancellation().clone();
                let _ = submit_with_backpressure(
                    jobs,
                    estimate,
                    || {
                        let chunk = chunk.clone();
                        let keys = Arc::clone(keys);
                        let session = session.clone();
                        let cancellation = cancellation.clone();
                        move |worker, lease| {
                            worker.check_cancelled()?;
                            let mut candidates = Vec::new();
                            let work = append_chunk(
                                &keys,
                                &chunk,
                                address,
                                &session,
                                &cancellation,
                                lease,
                                None,
                                &mut candidates,
                                None,
                            )?;
                            if work.native.is_some() || candidates.iter().all(|row| keys.order_indices.iter().all(|&index| {
                                !matches!(row.values.get(index),Some(shardloom_core::StatValue::Float64(value)) if value.is_nan())
                            })) {
                                keys.retain(&mut candidates);
                            }
                            Ok(Extracted { work, candidates })
                        }
                    },
                    |completed| {
                        self.merge(source, keys, completed)?;
                        Ok(false)
                    },
                )?;
            } else {
                let mut scratch = memory.reserve(estimate)?;
                let mut flush = |candidates: &mut Vec<SortRowCandidate>| {
                    spill.as_mut().ok_or_else(|| super::ShardLoomError::InvalidOperation(
                        "ordered run lost its spill owner; no fallback execution was attempted".into(),
                    ))?.flush_if_full(candidates,runtime,session)
                };
                let work = append_chunk(
                    keys,
                    &chunk,
                    address,
                    session,
                    context.cancellation(),
                    &mut scratch,
                    self.grant
                        .as_mut()
                        .map(|grant| (grant, self.reader_splits.len())),
                    &mut self.candidates,
                    keys.spill.then_some(&mut flush),
                )?;
                self.record(source, keys, work)?;
            }
        }
        if let Some(mut jobs) = jobs {
            while let Some(completed) = jobs.join_next()? {
                self.merge(source, keys, completed)?;
            }
            jobs.retire()?;
        }
        context.check_cancelled()?;
        if self.rows != next {
            return Err(super::ShardLoomError::InvalidOperation(
                "native ordered scan lost a chunk; no fallback execution was attempted".into(),
            ));
        }
        Ok(next - start)
    }
}

fn drain_headroom(
    jobs: &mut AggregateChunkJobs<Extracted>,
    memory: &LiveMemoryPool,
    estimate: u64,
    source: &DatasetUri,
    keys: &Keys,
    state: &mut State,
) -> Result<()> {
    while jobs.outstanding() > 0 {
        let snapshot = memory.snapshot();
        if snapshot.limit_bytes.saturating_sub(snapshot.reserved_bytes)
            >= estimate.saturating_mul(2)
        {
            break;
        }
        let Some(completed) = jobs.join_next()? else {
            break;
        };
        state.merge(source, keys, completed)?;
    }
    Ok(())
}

#[cfg(all(test, feature = "vortex-write"))]
mod tests {
    use super::super::local_vortex_runtime;
    use super::super::native_flat_layout::SequentialNativeFlatLayout;
    use crate::{
        VortexAggregateOrderExpr, VortexLocalPrimitiveExecutionPolicy,
        VortexLocalPrimitiveExecutionStatus, VortexQueryPrimitiveRequest, VortexSortRowsRequest,
        VortexSortTiePolicy, execute_vortex_local_partitioned_primitive_with_policy,
        execute_vortex_local_primitive_with_policy,
    };
    use shardloom_core::{ColumnRef, ComparisonOp, DatasetUri, PredicateExpr, StatValue};
    use shardloom_plan::ProjectionRequest;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use vortex::VortexSessionDefault as _;
    use vortex::array::IntoArray as _;
    use vortex::array::arrays::{
        BoolArray, DictArray, PrimitiveArray, StructArray, VarBinViewArray,
    };
    use vortex::array::dtype::FieldNames;
    use vortex::array::validity::Validity;
    use vortex::file::WriteOptionsSessionExt as _;
    use vortex::io::runtime::BlockingRuntime as _;
    use vortex::io::session::RuntimeSessionExt as _;
    use vortex::session::VortexSession;

    static NEXT_FIXTURE: AtomicUsize = AtomicUsize::new(0);

    struct ChunkedSortFixture(Vec<PathBuf>);

    impl ChunkedSortFixture {
        fn write_wide_native(rows: usize, chunk_rows: usize, seed: i64) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "shardloom-parallel-sort-wide-{}-{}",
                std::process::id(),
                NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&dir).unwrap();
            let path = dir.join("wide.vortex");
            let mut key_vals = Vec::with_capacity(rows);
            let mut label_vals = Vec::with_capacity(rows);
            for i in 0..rows {
                let row_i64 = i64::try_from(i).unwrap();
                let k = ((row_i64 * 17 + seed) % 50) - 10;
                key_vals.push(k);
                label_vals.push(format!("lbl_{:03}", (row_i64 + seed) % 40));
            }
            let mut cols = vec![
                PrimitiveArray::new(key_vals, Validity::NonNullable).into_array(),
                VarBinViewArray::from_iter_str(label_vals).into_array(),
            ];
            for c in 0..8_i64 {
                let data = (0..rows)
                    .map(|i| seed + i64::try_from(i).unwrap() * 10 + c)
                    .collect::<Vec<_>>();
                cols.push(PrimitiveArray::new(data, Validity::NonNullable).into_array());
            }
            let array = StructArray::try_new(
                FieldNames::from([
                    "key", "label", "c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7",
                ]),
                cols,
                rows,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            write_chunked_file(&path, &array, chunk_rows);
            Self(vec![path, dir])
        }

        fn write_fallback_types(rows: usize, chunk_rows: usize) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "shardloom-parallel-sort-fb-{}-{}",
                std::process::id(),
                NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&dir).unwrap();
            let path = dir.join("fallback.vortex");
            let floats = (0..rows)
                .map(|i| match i % 23 {
                    5 => -0.0,
                    9 => 0.0,
                    _ => f64::from(u32::try_from((rows - i) % 31).unwrap()) + 0.25,
                })
                .collect::<Vec<_>>();
            let codes = (0..rows)
                .map(|i| u32::try_from(i % 4).unwrap())
                .collect::<Vec<_>>();
            let dict_values = VarBinViewArray::from_iter_str(["d", "b", "c", "a"]).into_array();
            let dict = DictArray::try_new(
                PrimitiveArray::new(codes, Validity::NonNullable).into_array(),
                dict_values,
            )
            .unwrap()
            .into_array();
            let flags = BoolArray::from_iter((0..rows).map(|i| i % 2 == 0)).into_array();
            let seq = (0..rows)
                .map(|i| i64::try_from(i).unwrap())
                .collect::<Vec<_>>();
            let array = StructArray::try_new(
                FieldNames::from(["f", "d", "b", "seq"]),
                vec![
                    PrimitiveArray::new(floats, Validity::NonNullable).into_array(),
                    dict,
                    flags,
                    PrimitiveArray::new(seq, Validity::NonNullable).into_array(),
                ],
                rows,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            write_chunked_file(&path, &array, chunk_rows);
            Self(vec![path, dir])
        }

        fn path(&self) -> &PathBuf {
            &self.0[0]
        }

        fn uri(&self) -> DatasetUri {
            DatasetUri::new(self.path().display().to_string()).unwrap()
        }
    }

    impl Drop for ChunkedSortFixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0[1]);
        }
    }

    fn write_chunked_file(path: &PathBuf, array: &vortex::array::ArrayRef, chunk_rows: usize) {
        let rows = array.len();
        let runtime = local_vortex_runtime(
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 2).unwrap(),
        );
        let session = VortexSession::default().with_handle(runtime.handle());
        let mut file = fs::File::create(path).unwrap();
        let mut writer = session
            .write_options()
            .with_strategy(SequentialNativeFlatLayout::strategy(
                rows.div_ceil(chunk_rows).max(1),
            ))
            .with_file_statistics(Vec::new())
            .blocking(&runtime)
            .writer(&mut file, array.dtype().clone());
        for start in (0..rows).step_by(chunk_rows) {
            writer
                .push(array.slice(start..rows.min(start + chunk_rows)).unwrap())
                .unwrap();
        }
        assert_eq!(writer.finish().unwrap().row_count(), rows as u64);
    }

    fn summary_values(summary: Option<&str>) -> serde_json::Value {
        let text = summary.expect("sort result summary");
        let start = text.find('{').expect("JSON start");
        serde_json::from_str::<serde_json::Value>(&text[start..]).expect("JSON object")["values"]
            .clone()
    }

    #[test]
    fn sort_all_ties_decodes_text_once_for_reservation_and_ownership() {
        use super::super::encoded_numeric_reduction::probe_tests::observed;
        use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use vortex::{
            VortexSessionDefault as _,
            array::{
                IntoArray as _,
                arrays::{StructArray, VarBinViewArray},
                validity::Validity,
            },
            session::VortexSession,
        };
        let inputs = ["", "test-external-value-東京", "", "abc"];
        let calls = Arc::new(AtomicUsize::new(0));
        let utf8 = observed(VarBinViewArray::from_iter_str(inputs).into_array(), &calls);
        let record = StructArray::new(
            ["text"].into(),
            vec![utf8.clone()],
            inputs.len(),
            Validity::NonNullable,
        )
        .into_array();
        let keys = super::Keys {
            columns: vec!["text".to_owned()],
            value_indices: vec![0],
            order_indices: vec![0],
            order_by: vec![VortexAggregateOrderExpr::new("text", false)],
            tie_policy: VortexSortTiePolicy::All,
            retained_cap: 1,
            flush_threshold: 8,
            source_id: None,
            uniform: true,
            spill: false,
        };
        let session = VortexSession::default();
        let memory = LiveMemoryPool::new(2 << 20).unwrap();
        for chunk in [record, utf8] {
            let mut candidates = Vec::new();
            let mut scratch = memory.reserve(0).unwrap();
            let work = super::append_chunk(
                &keys,
                &chunk,
                super::Address {
                    partition: 0,
                    ordinal: 0,
                    source_base: 0,
                },
                &session,
                &CancellationToken::default(),
                &mut scratch,
                None,
                &mut candidates,
                None,
            )
            .unwrap();
            assert!(work.native.is_none());
            assert_eq!(
                work.scratch_bytes,
                65536 + 4 * 256 + 4 * ("test-external-value-東京".len() as u64 + 3)
            );
            assert_eq!(candidates.len(), inputs.len());
            for (candidate, input) in candidates.iter().zip(inputs) {
                assert_eq!(candidate.values, [StatValue::Utf8(input.to_owned())]);
            }
            assert_eq!(calls.swap(0, Ordering::SeqCst), 1);
        }
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[cfg(unix)]
    fn worker_prefix_report(
        req: &VortexQueryPrimitiveRequest,
    ) -> crate::VortexLocalPrimitiveExecutionReport {
        use super::super::execution::execute_partitioned_in_session;
        use crate::resident_session::ResidentVortexSession;
        use shardloom_core::{ExecutionResourceOrigin, ExecutionResources};
        use shardloom_exec::compute_pool::CancellationToken;

        // A prepared single source uses its CPU grant for provider drivers.
        // Give the partitioned scan the same keys with later stable ordinals.
        let second = ChunkedSortFixture::write_wide_native(4_096, 1_024, 10_041);
        let sources = [req.source_uri.clone().unwrap(), second.uri()];
        let limits =
            ExecutionResources::from_bytes(4 << 20, 4, ExecutionResourceOrigin::ExecutionCall)
                .unwrap();
        let policy = VortexLocalPrimitiveExecutionPolicy::from_resources(limits).unwrap();
        let session = ResidentVortexSession::for_external_cpu_pool(4 << 20, 4).unwrap();
        let report = execute_partitioned_in_session(
            req,
            &sources,
            policy,
            &session,
            &CancellationToken::default(),
        )
        .unwrap();
        assert_eq!(
            session.snapshot().reserved_without_source_segment_cache(),
            0
        );
        report
    }

    #[test]
    fn sort_workers_only_own_the_requested_prefix_from_each_chunk() {
        let source = ChunkedSortFixture::write_wide_native(4_096, 1_024, 41);
        let req = VortexQueryPrimitiveRequest::sort_rows(
            source.uri(),
            ProjectionRequest::All,
            None,
            VortexSortRowsRequest::new(vec![
                VortexAggregateOrderExpr::new("label", false),
                VortexAggregateOrderExpr::new("key", true),
            ])
            .with_offset(2),
            5,
        );
        let mut expected = (0..4_096_i64).collect::<Vec<_>>();
        expected.sort_by_key(|&row| {
            (
                (row + 41) % 40,
                std::cmp::Reverse((row * 17 + 41) % 50),
                row,
            )
        });
        let mut outcomes = Vec::new();
        let regular = |workers| {
            let policy =
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(workers, 1).unwrap();
            execute_vortex_local_primitive_with_policy(&req, policy).unwrap()
        };
        let reports = [
            (1, false, regular(1)),
            (4, false, regular(4)),
            #[cfg(unix)]
            (4, true, worker_prefix_report(&req)),
        ];
        for (workers, external, report) in reports {
            let summary = report.result_summary.as_deref().unwrap();
            let details: serde_json::Value =
                serde_json::from_str(&summary[summary.find('{').unwrap()..]).unwrap();
            let rows = details["values"].as_array().unwrap();
            assert_eq!(rows.len(), 5);
            for (value, &row) in rows.iter().zip(&expected[2..7]) {
                assert_eq!(value["c0"], 41 + 10 * row);
                assert_eq!(value["key"], (row * 17 + 41) % 50 - 10);
                assert_eq!(value["label"], format!("lbl_{:03}", (row + 41) % 40));
            }
            let work = &details["native_sort_block"];
            let chunks = if external { 8 } else { 4 };
            assert_eq!(work["rows"], chunks * 1_024);
            assert_eq!(work["chunks"], chunks);
            let candidates = work["candidate_rows"].as_u64().unwrap();
            let bytes = work["copied_utf8_bytes"].as_u64().unwrap();
            assert_eq!(bytes, 7 * candidates);
            assert!(!report.fallback_execution_allowed);
            if external && shardloom_exec::compute_pool::bounded_cpu_parallelism(workers) > 1 {
                assert_eq!(candidates, 56, "eight independently selected chunks");
            }
            outcomes.push((
                workers,
                chunks,
                candidates,
                bytes,
                details["retained_candidate_rows"].as_u64().unwrap(),
            ));
        }
        assert!(
            outcomes
                .iter()
                .all(
                    |&(_, chunks, count, _, retained)| (7..=7 * chunks).contains(&count)
                        && retained == 7
                ),
            "{outcomes:?}"
        );
    }

    #[cfg(all(debug_assertions, unix))]
    #[test]
    fn sort_projected_payload_reads_the_winning_chunk_and_binds_each_schema_once() {
        use crate::local_primitives::native_relational_observation::Session;
        let left = ChunkedSortFixture::write_wide_native(600, 150, 7);
        let right = ChunkedSortFixture::write_wide_native(600, 150, 10_007);
        let query = |uri| {
            VortexQueryPrimitiveRequest::sort_rows(
                uri,
                ProjectionRequest::All,
                Some(PredicateExpr::Compare {
                    column: ColumnRef::new("c1").unwrap(),
                    op: ComparisonOp::GtEq,
                    value: StatValue::Int64(15_708),
                }),
                VortexSortRowsRequest::new(vec![VortexAggregateOrderExpr::new("c0", true)])
                    .with_offset(1),
                3,
            )
        };
        let mut work = Vec::new();
        for parallelism in [1, 4] {
            let policy =
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 1).unwrap();
            for multiple in [false, true] {
                let observation = Session::start();
                let report = if multiple {
                    execute_vortex_local_partitioned_primitive_with_policy(
                        &query(left.uri()),
                        &[left.uri(), right.uri()],
                        policy,
                    )
                    .unwrap()
                } else {
                    execute_vortex_local_primitive_with_policy(&query(right.uri()), policy).unwrap()
                };
                let counts = observation.finish();
                let values = summary_values(report.result_summary.as_deref());
                let rows = values.as_array().unwrap();
                assert_eq!(rows.len(), 3);
                for (position, row) in rows.iter().enumerate() {
                    let index = 598 - position;
                    let ordinal = i64::try_from(index).unwrap();
                    assert_eq!(row["key"], ((ordinal * 17 + 10_007) % 50) - 10);
                    assert_eq!(row["label"], format!("lbl_{:03}", (ordinal + 10_007) % 40));
                    for c in 0..8_i64 {
                        assert_eq!(row[format!("c{c}")], 10_007 + ordinal * 10 + c);
                    }
                }
                assert_eq!(report.rows_selected, Some(3));
                assert!(
                    report
                        .result_summary
                        .as_deref()
                        .unwrap()
                        .contains("input_rows=30 output_rows=3")
                );
                assert!(!report.fallback_execution_allowed);
                work.push((
                    counts.sort_prefetched_segments,
                    counts.projection_name_bindings,
                ));
            }
        }
        assert_eq!(work, [(1, 1); 4]);
    }

    #[test]
    fn parallel_sort_topk_single_file_parity_native_fallback_ties_and_wide_pushdown() {
        let wide = ChunkedSortFixture::write_wide_native(600, 150, 7);
        let fallback = ChunkedSortFixture::write_fallback_types(480, 120);
        let p1 = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
        let p4 = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(4, 1).unwrap();
        assert_eq!(p4.max_parallelism, 4);

        for tie in [VortexSortTiePolicy::First, VortexSortTiePolicy::Last] {
            let req = VortexQueryPrimitiveRequest::sort_rows(
                wide.uri(),
                ProjectionRequest::columns(vec![
                    ColumnRef::new("key").unwrap(),
                    ColumnRef::new("label").unwrap(),
                    ColumnRef::new("c0").unwrap(),
                ]),
                None,
                VortexSortRowsRequest::new(vec![
                    VortexAggregateOrderExpr::new("key", true),
                    VortexAggregateOrderExpr::new("label", false),
                ])
                .with_offset(5)
                .with_tie_policy(tie),
                12,
            );
            let r1 = execute_vortex_local_primitive_with_policy(&req, p1).unwrap();
            let r4 = execute_vortex_local_primitive_with_policy(&req, p4).unwrap();
            assert_eq!(r4.status, VortexLocalPrimitiveExecutionStatus::Executed);
            assert!(!r4.fallback_execution_allowed);
            assert_eq!(r1.rows_scanned, r4.rows_scanned);
            assert_eq!(r1.rows_selected, r4.rows_selected);
            assert_eq!(
                summary_values(r1.result_summary.as_deref()),
                summary_values(r4.result_summary.as_deref())
            );
        }

        // Wide projection + pushdown predicate -> second-pass row_idx late materialization.
        let wide_req = VortexQueryPrimitiveRequest::sort_rows(
            wide.uri(),
            ProjectionRequest::All,
            Some(PredicateExpr::Compare {
                column: ColumnRef::new("key").unwrap(),
                op: ComparisonOp::GtEq,
                value: StatValue::Int64(10),
            }),
            VortexSortRowsRequest::new(vec![VortexAggregateOrderExpr::new("key", false)])
                .with_offset(3),
            8,
        );
        let w1 = execute_vortex_local_primitive_with_policy(&wide_req, p1).unwrap();
        let w4 = execute_vortex_local_primitive_with_policy(&wide_req, p4).unwrap();
        assert_eq!(
            summary_values(w1.result_summary.as_deref()),
            summary_values(w4.result_summary.as_deref())
        );

        // Fallback dtypes: Float64 (with NaN & +-0.0), Dict, Bool, plus TiePolicy::All.
        for (order_col, tie, limit) in [
            ("f", VortexSortTiePolicy::First, 15),
            ("d", VortexSortTiePolicy::Last, 10),
            ("b", VortexSortTiePolicy::All, 4),
        ] {
            let fb_req = VortexQueryPrimitiveRequest::sort_rows(
                fallback.uri(),
                ProjectionRequest::All,
                None,
                VortexSortRowsRequest::new(vec![
                    VortexAggregateOrderExpr::new(order_col, false),
                    VortexAggregateOrderExpr::new("seq", false),
                ])
                .with_offset(2)
                .with_tie_policy(tie),
                limit,
            );
            let f1 = execute_vortex_local_primitive_with_policy(&fb_req, p1).unwrap();
            let f4 = execute_vortex_local_primitive_with_policy(&fb_req, p4).unwrap();
            assert_eq!(f1.rows_selected, f4.rows_selected);
            assert_eq!(
                summary_values(f1.result_summary.as_deref()),
                summary_values(f4.result_summary.as_deref())
            );
        }
    }

    #[cfg(unix)]
    fn assert_streamed_sort_keys(
        op: &super::super::partitioned_native::PartitionedNativeOperation<'_>,
        summary: Option<&str>,
    ) {
        use shardloom_exec::compute_pool::CancellationToken;
        use vortex::array::VortexSessionExecute as _;

        #[cfg(debug_assertions)]
        let observation = super::super::native_relational_observation::Session::start();
        let mut streamed_keys = Vec::new();
        op.for_each_batch(&CancellationToken::default(), |batch, context| {
            let mut exec_ctx = context.native_session().create_execution_ctx();
            let col = super::super::logical_field_from_native_array(&batch, "key")?;
            for row in 0..batch.len() {
                let scalar = col
                    .execute_scalar(row, &mut exec_ctx)
                    .map_err(super::vortex_error)?;
                streamed_keys.push(serde_json::json!(
                    scalar.as_primitive().typed_value::<i64>().unwrap()
                ));
            }
            Ok(())
        })
        .unwrap();
        #[cfg(debug_assertions)]
        {
            let counts = observation.finish();
            assert_eq!(counts.sort_output_rows_constructed, 5);
            assert_eq!(counts.sort_payload_rows_validated, 5);
            assert_eq!(
                (
                    counts.local_file_opens,
                    counts.file_view_checkouts,
                    counts.projection_name_bindings
                ),
                (0, 2, 0)
            );
        }
        let expected_keys = summary_values(summary)
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["key"].clone())
            .collect::<Vec<_>>();
        assert_eq!(streamed_keys, expected_keys);
    }

    #[cfg(unix)]
    #[test]
    fn parallel_sort_topk_partitioned_and_streaming_parity_and_memory_release() {
        use super::super::execution::execute_partitioned_in_session;
        use super::super::partitioned_native::PartitionedNativeOperation;
        use crate::resident_session::ResidentVortexSession;
        use shardloom_core::{ExecutionResourceOrigin, ExecutionResources};
        use shardloom_exec::compute_pool::CancellationToken;

        let left = ChunkedSortFixture::write_wide_native(450, 150, 3);
        let right = ChunkedSortFixture::write_wide_native(450, 150, 11);
        let sources = vec![left.uri(), right.uri()];
        let req = VortexQueryPrimitiveRequest::sort_rows(
            left.uri(),
            ProjectionRequest::All,
            None,
            VortexSortRowsRequest::new(vec![
                VortexAggregateOrderExpr::new("key", true),
                VortexAggregateOrderExpr::new("c0", false),
            ])
            .with_offset(2),
            5,
        );
        let p1 = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
        let p4 = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(4, 1).unwrap();
        assert_eq!(p4.max_parallelism, 4);
        let s1 =
            execute_vortex_local_partitioned_primitive_with_policy(&req, &sources, p1).unwrap();
        let s4 =
            execute_vortex_local_partitioned_primitive_with_policy(&req, &sources, p4).unwrap();
        assert_eq!(
            summary_values(s1.result_summary.as_deref()),
            summary_values(s4.result_summary.as_deref())
        );

        let ext_policy = VortexLocalPrimitiveExecutionPolicy::from_resources(
            ExecutionResources::from_bytes(16 << 20, 4, ExecutionResourceOrigin::ExecutionCall)
                .unwrap(),
        )
        .unwrap();
        let ext_session = ResidentVortexSession::for_external_cpu_pool(16 << 20, 4).unwrap();
        let ext_report = execute_partitioned_in_session(
            &req,
            &sources,
            ext_policy,
            &ext_session,
            &CancellationToken::default(),
        )
        .unwrap();
        assert_eq!(
            summary_values(s1.result_summary.as_deref()),
            summary_values(ext_report.result_summary.as_deref())
        );
        assert_eq!(
            ext_session
                .snapshot()
                .reserved_without_source_segment_cache(),
            0
        );

        let prepared_sources = vec![
            ext_session.prepare_file(left.path()).unwrap(),
            ext_session.prepare_file(right.path()).unwrap(),
        ];
        #[cfg(debug_assertions)]
        let binding = super::super::native_relational_observation::Session::start();
        let op = PartitionedNativeOperation::new(
            &req,
            ext_policy,
            &sources,
            &prepared_sources,
            &CancellationToken::default(),
        )
        .unwrap();
        #[cfg(debug_assertions)]
        assert_eq!(binding.finish().projection_name_bindings, 1);
        for _ in 0..2 {
            assert_streamed_sort_keys(&op, s1.result_summary.as_deref());
        }
        drop(op);
        drop(prepared_sources);
        assert_eq!(
            ext_session
                .snapshot()
                .reserved_without_source_segment_cache(),
            0
        );
    }

    #[cfg(unix)]
    #[test]
    fn parallel_sort_topk_tight_memory_drains_without_leaks() {
        use super::super::execution::execute_in_session;
        use crate::resident_session::ResidentVortexSession;
        use shardloom_core::{ExecutionResourceOrigin, ExecutionResources};
        use shardloom_exec::compute_pool::CancellationToken;

        let left = ChunkedSortFixture::write_wide_native(450, 150, 3);
        let p1 = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
        // Tight-memory single-file execution in external-pool session must drain
        // cleanly without false OOMs or leaked leases.
        let tight_policy = VortexLocalPrimitiveExecutionPolicy::from_resources(
            ExecutionResources::from_bytes(2 << 20, 4, ExecutionResourceOrigin::ExecutionCall)
                .unwrap(),
        )
        .unwrap();
        let tight_session = ResidentVortexSession::for_external_cpu_pool(2 << 20, 4).unwrap();
        let tight_req = VortexQueryPrimitiveRequest::sort_rows(
            left.uri(),
            ProjectionRequest::columns(vec![
                ColumnRef::new("key").unwrap(),
                ColumnRef::new("c0").unwrap(),
            ]),
            None,
            VortexSortRowsRequest::new(vec![VortexAggregateOrderExpr::new("key", true)]),
            6,
        );
        let tight_report = execute_in_session(
            &tight_req,
            tight_policy,
            &tight_session,
            &CancellationToken::default(),
        )
        .unwrap();
        let tight_seq = execute_vortex_local_primitive_with_policy(&tight_req, p1).unwrap();
        assert_eq!(
            summary_values(tight_seq.result_summary.as_deref()),
            summary_values(tight_report.result_summary.as_deref())
        );
        assert_eq!(
            tight_session
                .snapshot()
                .reserved_without_source_segment_cache(),
            0
        );
    }
}

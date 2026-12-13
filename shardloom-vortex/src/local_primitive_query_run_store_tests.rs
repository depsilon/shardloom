use super::super::{VortexLocalPrimitiveExecutionPolicy, local_vortex_runtime};
use super::*;
use std::io::Write as _;
use vortex::{
    VortexSessionDefault as _,
    array::{IntoArray as _, VortexSessionExecute as _, arrays::PrimitiveArray},
    io::session::RuntimeSessionExt as _,
    scalar::Scalar,
};

struct Workspace(PathBuf);
impl Workspace {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "shardloom-query-store-test-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT_WORKSPACE.fetch_add(1, Ordering::Relaxed),
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn policy(&self) -> QueryRunStorePolicy {
        QueryRunStorePolicy::numeric_sort(
            &crate::VortexSortSpillPolicy::new(&self.0, 32 << 20, 4 << 20).unwrap(),
        )
    }

    fn assert_empty(&self) {
        assert_eq!(fs::read_dir(&self.0).unwrap().count(), 0);
    }
}
impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn store(workspace: &Workspace, memory: &LiveMemoryPool) -> QueryRunStore {
    QueryRunStore::new(
        workspace.policy(),
        memory.clone(),
        memory.reserve(128 << 10).unwrap(),
    )
    .unwrap()
}

fn arrays(values: &[i32]) -> impl Iterator<Item = Result<ArrayRef>> + '_ {
    values
        .chunks(2)
        .map(|chunk| Ok(PrimitiveArray::from_iter(chunk.iter().copied()).into_array()))
}

fn spec(rows: usize) -> QueryRunSpec {
    QueryRunSpec {
        dtype: PrimitiveArray::from_iter([0_i32])
            .into_array()
            .dtype()
            .clone(),
        rows: rows as u64,
        block_rows: 2,
        metadata_bytes: 16 << 10,
    }
}

#[test]
fn native_array_runs_roundtrip_non_sort_schema_and_empty_without_row_serialization() {
    let workspace = Workspace::new();
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let work = Arc::new(memory.reserve(1 << 20).unwrap());
    let mut store = store(&workspace, &memory);
    for expected in [vec![i32::MIN, -1, 0, i32::MAX, 17], Vec::new()] {
        let run = store
            .write_arrays(
                &spec(expected.len()),
                arrays(&expected),
                &runtime,
                &session,
                &work,
            )
            .unwrap();
        assert_eq!(
            run.metadata.bytes(),
            spec(0).metadata_bytes + path_reservation(&run.path, 4).unwrap()
        );
        let mut reader = store
            .open(&run, &spec(0).dtype, &runtime, &session, Arc::clone(&work))
            .unwrap();
        let mut context = session.create_execution_ctx();
        let mut seen = 0;
        while let Some(block) = reader.next_block(&runtime).unwrap() {
            assert!(block.array().len() <= 2);
            for row in 0..block.array().len() {
                assert_eq!(
                    block.array().execute_scalar(row, &mut context).unwrap(),
                    Scalar::from(expected[seen])
                );
                seen += 1;
            }
        }
        assert_eq!(seen, expected.len());
        reader.validate().unwrap();
        drop(reader);
        store.remove(&run).unwrap();
    }
    assert_eq!(store.snapshot().runs_written, 2);
    assert_eq!(store.snapshot().runs_validated, 2);
    assert_eq!(store.snapshot().live_disk_bytes, MARKER_BYTE_RESERVATION);
    drop(store);
    drop(work);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    workspace.assert_empty();
}

#[test]
fn nullable_root_native_runs_preserve_schema_values_retention_and_cleanup() {
    use vortex::array::{arrays::StructArray, validity::Validity};

    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    for (validity, empty) in [
        (Validity::AllValid, false),
        (Validity::AllInvalid, false),
        (Validity::from_iter([false, true, true, false, true]), false),
        (Validity::AllValid, true),
    ] {
        let workspace = Workspace::new();
        let memory = LiveMemoryPool::new(4 << 20).unwrap();
        let work = Arc::new(memory.reserve(1 << 20).unwrap());
        let mut store = store(&workspace, &memory);
        let array = StructArray::new(
            ["value", "optional"].into(),
            vec![
                PrimitiveArray::from_iter([99_i64, 1, 7, 98, 5]).into_array(),
                PrimitiveArray::from_option_iter([Some(1_i32), None, Some(3), Some(4), None])
                    .into_array(),
            ],
            5,
            validity,
        )
        .into_array();
        let array = if empty {
            array.slice(0..0).unwrap()
        } else {
            array
        };
        let spec = QueryRunSpec {
            dtype: array.dtype().clone(),
            rows: array.len() as u64,
            block_rows: 2,
            metadata_bytes: 16 << 10,
        };
        let blocks = (0..array.len()).step_by(2).map(|start| {
            array
                .slice(start..(start + 2).min(array.len()))
                .map_err(vortex_error)
        });
        let run = store
            .write_arrays(&spec, blocks, &runtime, &session, &work)
            .unwrap();
        let mut reader = store
            .open(&run, &spec.dtype, &runtime, &session, Arc::clone(&work))
            .unwrap();
        let mut context = session.create_execution_ctx();
        let mut held = Vec::new();
        let mut seen = 0;
        while let Some(block) = reader.next_block(&runtime).unwrap() {
            assert_eq!(block.array().dtype(), &spec.dtype);
            assert!(block.array().len() <= spec.block_rows);
            for row in 0..block.array().len() {
                assert_eq!(
                    block.array().execute_scalar(row, &mut context).unwrap(),
                    array.execute_scalar(seen, &mut context).unwrap()
                );
                seen += 1;
            }
            held.push(block);
        }
        assert_eq!(seen, array.len());
        reader.validate().unwrap();
        let retained = run.metadata.bytes() + reader.path_credit.bytes() + work.bytes();
        store.policy.cancellation.cancel();
        assert!(
            reader
                .next_block(&runtime)
                .err()
                .unwrap()
                .to_string()
                .contains("cancelled")
        );
        drop((reader, run, work));
        store.cleanup().unwrap();
        drop(store);
        workspace.assert_empty();
        assert_eq!(
            memory.snapshot().reserved_bytes,
            if held.is_empty() { 0 } else { retained }
        );
        let mut seen = 0;
        for block in &held {
            for row in 0..block.array().len() {
                assert_eq!(
                    block.array().execute_scalar(row, &mut context).unwrap(),
                    array.execute_scalar(seen, &mut context).unwrap()
                );
                seen += 1;
            }
        }
        drop(held);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn positional_native_blocks_preserve_sequential_cursor_bounds_and_retained_owners() {
    let workspace = Workspace::new();
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let work = Arc::new(memory.reserve(1 << 20).unwrap());
    let mut store = store(&workspace, &memory);
    let expected = [11, 22, 33, 44, 55];
    let run = store
        .write_arrays(&spec(5), arrays(&expected), &runtime, &session, &work)
        .unwrap();
    let mut reader = store
        .open(&run, &spec(0).dtype, &runtime, &session, Arc::clone(&work))
        .unwrap();
    let mut execution = session.create_execution_ctx();
    for start in [4, 0, 2, 4] {
        let block = reader.read_block_at(start, &runtime).unwrap().unwrap();
        for row in 0..block.array().len() {
            assert_eq!(
                block.array().execute_scalar(row, &mut execution).unwrap(),
                Scalar::from(expected[usize::try_from(start).unwrap() + row])
            );
        }
        assert_eq!(reader.next_block_offset(), 0);
    }
    for start in [1, 3, 6, u64::MAX] {
        assert!(reader.read_block_at(start, &runtime).is_err());
        assert_eq!(reader.next_block_offset(), 0);
    }
    assert!(reader.read_block_at(5, &runtime).unwrap().is_none());
    let first = reader.next_block(&runtime).unwrap().unwrap();
    assert_eq!(reader.next_block_offset(), 2);
    drop(first);
    let held = reader.read_block_at(4, &runtime).unwrap().unwrap();
    assert_eq!(reader.next_block_offset(), 2);
    let second = reader.next_block(&runtime).unwrap().unwrap();
    assert_eq!(
        second.array().execute_scalar(0, &mut execution).unwrap(),
        Scalar::from(33_i32)
    );
    drop(second);
    let retained = run.metadata.bytes() + reader.path_credit.bytes() + work.bytes();
    drop((run, reader, work));
    store.cleanup().unwrap();
    drop(store);
    assert_eq!(memory.snapshot().reserved_bytes, retained);
    assert_eq!(
        held.array().execute_scalar(0, &mut execution).unwrap(),
        Scalar::from(55_i32)
    );
    drop(held);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    workspace.assert_empty();
}

#[test]
fn positional_native_reads_revalidate_an_already_open_run_even_at_eof() {
    let workspace = Workspace::new();
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let work = Arc::new(memory.reserve(1 << 20).unwrap());
    let mut store = store(&workspace, &memory);
    let run = store
        .write_arrays(&spec(4), arrays(&[1, 2, 3, 4]), &runtime, &session, &work)
        .unwrap();
    let reader = store
        .open(&run, &spec(0).dtype, &runtime, &session, Arc::clone(&work))
        .unwrap();
    drop(reader.read_block_at(0, &runtime).unwrap());
    OpenOptions::new()
        .write(true)
        .open(&run.path)
        .unwrap()
        .set_len(run.bytes - 1)
        .unwrap();
    for start in [0, 2, 4] {
        assert!(reader.read_block_at(start, &runtime).is_err());
    }
    drop((reader, run, work, store));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    workspace.assert_empty();
}

#[test]
fn native_block_retains_metadata_work_and_path_credits_after_store_and_reader_drop() {
    let workspace = Workspace::new();
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let work = Arc::new(memory.reserve(1 << 20).unwrap());
    let mut store = store(&workspace, &memory);
    let run = store
        .write_arrays(
            &spec(2),
            arrays(&[i32::MIN, i32::MAX]),
            &runtime,
            &session,
            &work,
        )
        .unwrap();
    let mut reader = store
        .open(&run, &spec(0).dtype, &runtime, &session, Arc::clone(&work))
        .unwrap();
    let block = reader.next_block(&runtime).unwrap().unwrap();
    let retained = run.metadata.bytes() + reader.path_credit.bytes() + work.bytes();
    drop(run);
    drop(reader);
    drop(work);
    store.cleanup().unwrap();
    drop(store);
    assert_eq!(memory.snapshot().reserved_bytes, retained);
    let mut context = session.create_execution_ctx();
    assert_eq!(
        block.array().execute_scalar(0, &mut context).unwrap(),
        Scalar::from(i32::MIN)
    );
    assert_eq!(
        block.array().execute_scalar(1, &mut context).unwrap(),
        Scalar::from(i32::MAX)
    );
    drop(block);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    workspace.assert_empty();
}

#[test]
fn foreign_pool_scratch_and_work_are_rejected_before_file_side_effects() {
    let workspace = Workspace::new();
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let other = LiveMemoryPool::new(4 << 20).unwrap();
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    assert!(
        QueryRunStore::new(
            workspace.policy(),
            memory.clone(),
            other.reserve(128 << 10).unwrap()
        )
        .is_err()
    );
    assert_eq!(other.snapshot().reserved_bytes, 0);
    workspace.assert_empty();
    let work = Arc::new(memory.reserve(1 << 20).unwrap());
    let foreign = Arc::new(other.reserve(1 << 20).unwrap());
    let mut store = store(&workspace, &memory);
    assert!(
        store
            .write_arrays(&spec(2), arrays(&[1, 2]), &runtime, &session, &foreign)
            .is_err()
    );
    assert_eq!(store.owned, [] as [std::path::PathBuf; 0]);
    let run = store
        .write_arrays(&spec(2), arrays(&[1, 2]), &runtime, &session, &work)
        .unwrap();
    assert!(
        store
            .open(
                &run,
                &spec(0).dtype,
                &runtime,
                &session,
                Arc::clone(&foreign)
            )
            .is_err()
    );
    assert_eq!(store.snapshot().runs_written, 1);
    drop(run);
    drop(store);
    drop(work);
    drop(foreign);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(other.snapshot().reserved_bytes, 0);
    workspace.assert_empty();
}

#[test]
fn metadata_denial_is_before_run_creation_and_long_paths_have_separate_credit() {
    let workspace = Workspace::new();
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let work = Arc::new(memory.reserve(1 << 20).unwrap());
    let mut store = store(&workspace, &memory);
    let base = memory.snapshot().reserved_bytes;
    let mut oversized = spec(2);
    oversized.metadata_bytes = memory.snapshot().limit_bytes;
    assert!(
        store
            .write_arrays(&oversized, arrays(&[1, 2]), &runtime, &session, &work)
            .is_err()
    );
    assert_eq!(store.owned, [] as [std::path::PathBuf; 0]);
    assert_eq!(memory.snapshot().reserved_bytes, base);
    assert!(path_reservation(&PathBuf::from("x".repeat(4096)), 4).unwrap() > 16 << 10);
    drop(store);
    drop(work);
    workspace.assert_empty();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    // Retaining a short logical path with a large backing capacity must not
    // escape the same budget. Admission fails before a private directory exists.
    let mut policy = workspace.policy();
    policy.workspace.reserve(3 << 20);
    assert!(path_reservation(&policy.workspace, 2).unwrap() > 6 << 20);
    assert!(
        QueryRunStore::new(policy, memory.clone(), memory.reserve(128 << 10).unwrap()).is_err()
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    workspace.assert_empty();
}

#[test]
fn overlapping_output_quota_counts_partial_files_and_a_failed_store_cannot_resume() {
    let workspace = Workspace::new();
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let work = Arc::new(memory.reserve(1 << 20).unwrap());
    let mut store = store(&workspace, &memory);
    let run = store
        .write_arrays(&spec(4), arrays(&[1, 2, 3, 4]), &runtime, &session, &work)
        .unwrap();
    let first_bytes = store.snapshot().live_disk_bytes;
    store.policy.quota_bytes = first_bytes + run.bytes - 1;
    let error = store
        .write_arrays(&spec(4), arrays(&[1, 2, 3, 4]), &runtime, &session, &work)
        .unwrap_err();
    assert!(error.to_string().contains("quota"));
    assert!(run.path.exists());
    assert!(store.snapshot().live_disk_bytes >= first_bytes);
    assert_eq!(
        store.snapshot().live_disk_bytes,
        MARKER_BYTE_RESERVATION
            + store
                .owned
                .iter()
                .map(|path| fs::metadata(path).unwrap().len())
                .sum::<u64>()
    );
    assert!(store.snapshot().peak_disk_bytes <= store.policy.quota_bytes);
    let files = store.owned.len();
    assert!(
        store
            .write_arrays(&spec(2), arrays(&[5, 6]), &runtime, &session, &work)
            .unwrap_err()
            .to_string()
            .contains("store failed")
    );
    assert_eq!(store.owned.len(), files);
    store.cleanup().unwrap();
    assert_eq!(store.snapshot().live_disk_bytes, 0);
    drop(store);
    drop(run);
    drop(work);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    workspace.assert_empty();
}

#[test]
fn independent_namespaces_charge_live_runs_and_failed_outputs_to_the_same_quota() {
    let workspace = Workspace::new();
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4).unwrap(),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let work = Arc::new(memory.reserve(1 << 20).unwrap());
    let values = [1, 2, 3, 4];
    let mut probe = store(&workspace, &memory);
    let run = probe
        .write_arrays(&spec(4), arrays(&values), &runtime, &session, &work)
        .unwrap();
    let quota_bytes = 2 * MARKER_BYTE_RESERVATION + 2 * run.bytes - 1;
    probe.cleanup().unwrap();
    drop((run, probe));

    let owner = crate::query_spill_quota::Owner::default();
    let quota = owner.bind(quota_bytes).unwrap();
    let sort = crate::VortexSortSpillPolicy::new(&workspace.0, quota_bytes, 4 << 20).unwrap();
    let mut first = QueryRunStore::new(
        QueryRunStorePolicy::numeric_sort(&sort).with_quota_owner(owner.clone()),
        memory.clone(),
        memory.reserve(128 << 10).unwrap(),
    )
    .unwrap();
    let distinct_policy = QueryRunStorePolicy::exact_integer_distinct(
        workspace.0.clone(),
        quota_bytes,
        Arc::new(AtomicBool::new(false)),
    )
    .with_quota_owner(owner.clone());
    let mut second = QueryRunStore::new(
        distinct_policy.clone(),
        memory.clone(),
        memory.reserve(128 << 10).unwrap(),
    )
    .unwrap();
    let first_run = first
        .write_arrays(&spec(4), arrays(&values), &runtime, &session, &work)
        .unwrap();
    let error = second
        .write_arrays(&spec(4), arrays(&values), &runtime, &session, &work)
        .unwrap_err();
    assert!(error.to_string().contains("quota"));
    assert!(first_run.path.exists());
    let observed = first.snapshot().live_disk_bytes + second.snapshot().live_disk_bytes;
    assert_eq!(quota.snapshot().unwrap().live_bytes, observed);
    assert!(observed <= quota_bytes);
    assert_eq!(quota.snapshot().unwrap().pending_bytes, 0);
    assert_eq!(
        observed,
        2 * MARKER_BYTE_RESERVATION
            + first
                .owned
                .iter()
                .chain(&second.owned)
                .map(|path| fs::metadata(path).unwrap().len())
                .sum::<u64>()
    );
    let directories = fs::read_dir(&workspace.0).unwrap().count();
    let mut changed = distinct_policy.clone();
    changed.quota_bytes += 1;
    assert!(
        QueryRunStore::new(changed, memory.clone(), memory.reserve(128 << 10).unwrap()).is_err()
    );
    assert_eq!(fs::read_dir(&workspace.0).unwrap().count(), directories);

    first.cleanup().unwrap();
    assert_eq!(
        quota.snapshot().unwrap().live_bytes,
        second.snapshot().live_disk_bytes
    );
    let mut third = QueryRunStore::new(
        distinct_policy,
        memory.clone(),
        memory.reserve(128 << 10).unwrap(),
    )
    .unwrap();
    let replacement = third
        .write_arrays(&spec(4), arrays(&values), &runtime, &session, &work)
        .unwrap();
    assert!(quota.snapshot().unwrap().peak_live_bytes <= quota_bytes);
    third.cleanup().unwrap();
    second.cleanup().unwrap();
    assert_eq!(quota.snapshot().unwrap().live_bytes, 0);
    assert_eq!(quota.snapshot().unwrap().pending_bytes, 0);
    drop((first_run, replacement, first, second, third, work));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    workspace.assert_empty();
}

#[test]
fn changed_and_truncated_run_bytes_are_rejected_before_native_open() {
    use std::io::{Seek as _, SeekFrom};
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    for truncate in [false, true] {
        let workspace = Workspace::new();
        let memory = LiveMemoryPool::new(4 << 20).unwrap();
        let work = Arc::new(memory.reserve(1 << 20).unwrap());
        let mut store = store(&workspace, &memory);
        let run = store
            .write_arrays(&spec(2), arrays(&[1, 2]), &runtime, &session, &work)
            .unwrap();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&run.path)
            .unwrap();
        if truncate {
            file.set_len(run.bytes - 1).unwrap();
        } else {
            let mut byte = [0];
            file.read_exact(&mut byte).unwrap();
            file.seek(SeekFrom::Start(0)).unwrap();
            byte[0] ^= 1;
            file.write_all(&byte).unwrap();
        }
        drop(file);
        assert!(
            store
                .open(&run, &spec(0).dtype, &runtime, &session, Arc::clone(&work))
                .is_err()
        );
        drop(run);
        drop(store);
        drop(work);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        workspace.assert_empty();
    }
}

#[test]
fn schema_and_block_shape_mismatch_never_publish_a_run() {
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    for blocks in [
        vec![Ok(PrimitiveArray::from_iter([1_u64, 2]).into_array())],
        vec![Ok(PrimitiveArray::from_iter([1_i32]).into_array())],
        vec![Ok(PrimitiveArray::from_iter([1_i32, 2]).into_array())],
    ] {
        let workspace = Workspace::new();
        let memory = LiveMemoryPool::new(4 << 20).unwrap();
        let work = Arc::new(memory.reserve(1 << 20).unwrap());
        let mut store = store(&workspace, &memory);
        assert!(
            store
                .write_arrays(&spec(4), blocks.into_iter(), &runtime, &session, &work)
                .is_err()
        );
        assert_eq!(store.snapshot().runs_written, 0);
        assert_eq!(store.snapshot().runs_validated, 0);
        drop(store);
        drop(work);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        workspace.assert_empty();
    }
}

#[test]
#[allow(clippy::used_underscore_binding)] // Verify the exact retained metadata lease without adding a runtime accessor.
fn failed_run_writes_release_accepted_buffer_owners_before_returning() {
    use vortex::{
        array::{dtype::PType, validity::Validity},
        buffer::Buffer,
    };

    // Existing store tests use imported, uncredited arrays. These payloads own
    // real credits, so a queued layout task cannot silently keep them alive.
    for failure in ["producer", "cancel", "schema", "shape", "quota"] {
        for accepted in [0, 1, 2, 5] {
            let workspace = Workspace::new();
            let memory = LiveMemoryPool::new(8 << 20).unwrap();
            let runtime = local_vortex_runtime(
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                    .expect("explicit fixture allocation"),
            );
            let session = VortexSession::default().with_handle(runtime.handle());
            let work = Arc::new(memory.reserve(1 << 20).unwrap());
            let mut store = store(&workspace, &memory);
            if failure == "quota" {
                store.policy.quota_bytes = MARKER_BYTE_RESERVATION + 8;
            }
            let baseline = memory.snapshot().reserved_bytes;
            let cancellation = store.policy.cancellation.clone();
            let specification = QueryRunSpec {
                block_rows: 2048,
                ..spec((accepted + 1) * 2048)
            };
            let blocks = (0..=accepted).map(|index| {
                if index == accepted {
                    if failure == "producer" {
                        return Err(spill_error("test producer failure"));
                    }
                    if failure == "cancel" {
                        cancellation.cancel();
                    }
                }
                let credit = memory.reserve(8192).unwrap();
                let buffer = Buffer::<i32>::from_iter(0..2048).into_byte_buffer();
                let buffer = crate::owned_buffers::retain_credit(buffer, credit);
                let array = PrimitiveArray::from_byte_buffer(
                    buffer,
                    if index == accepted && failure == "schema" {
                        PType::U32
                    } else {
                        PType::I32
                    },
                    Validity::NonNullable,
                )
                .into_array();
                if index == accepted && failure == "shape" {
                    Ok(array.slice(0..2047).unwrap())
                } else {
                    Ok(array)
                }
            });
            let error = store
                .write_arrays(&specification, blocks, &runtime, &session, &work)
                .unwrap_err();
            let expected = match failure {
                "producer" => "test producer failure",
                "cancel" => "cancelled",
                "quota" => "quota",
                _ => "geometry changed",
            };
            assert!(error.to_string().contains(expected), "{error}");
            assert_eq!(store.snapshot().runs_written, 0);
            // Failed-file metadata stays owned until cleanup; accepted payloads
            // must already be gone without advancing or dropping the runtime.
            let metadata: u64 = store
                .identities
                .values()
                .map(|identity| identity._metadata.bytes())
                .sum();
            assert_eq!(
                memory.snapshot().reserved_bytes,
                baseline + metadata,
                "{failure} after {accepted} accepted blocks"
            );
            store.cleanup().unwrap();
            drop(store);
            drop(work);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
            workspace.assert_empty();
        }
    }
}

#[test]
fn cancellation_stops_reader_and_mid_write_then_owned_cleanup_releases_every_credit() {
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    for (during_write, relational_parent) in
        [(false, false), (true, false), (false, true), (true, true)]
    {
        let workspace = Workspace::new();
        let memory = LiveMemoryPool::new(4 << 20).unwrap();
        let work = Arc::new(memory.reserve(1 << 20).unwrap());
        let parent = CancellationToken::default();
        let mut store = if relational_parent {
            let policy = crate::relational_query::VortexRelationalSpillPolicy::new(
                &workspace.0,
                32 << 20,
                1 << 20,
            )
            .unwrap();
            let token = CancellationToken::from_shared_flag_with_parent(
                Arc::new(AtomicBool::new(false)),
                &parent,
            );
            QueryRunStore::new(
                QueryRunStorePolicy::relational_order(&policy, token),
                memory.clone(),
                memory.reserve(128 << 10).unwrap(),
            )
            .unwrap()
        } else {
            store(&workspace, &memory)
        };
        let cancellation = if relational_parent {
            parent
        } else {
            store.policy.cancellation.clone()
        };
        if during_write {
            let blocks = arrays(&[1, 2, 3, 4]).enumerate().map(|(index, block)| {
                if index == 1 {
                    cancellation.cancel();
                }
                block
            });
            assert!(
                store
                    .write_arrays(&spec(4), blocks, &runtime, &session, &work)
                    .unwrap_err()
                    .to_string()
                    .contains("cancelled")
            );
        } else {
            let run = store
                .write_arrays(&spec(4), arrays(&[1, 2, 3, 4]), &runtime, &session, &work)
                .unwrap();
            let mut reader = store
                .open(&run, &spec(0).dtype, &runtime, &session, Arc::clone(&work))
                .unwrap();
            let first = reader.next_block(&runtime).unwrap().unwrap();
            cancellation.cancel();
            for start in [0, 2, 4] {
                assert!(
                    reader
                        .read_block_at(start, &runtime)
                        .err()
                        .unwrap()
                        .to_string()
                        .contains("cancelled")
                );
            }
            assert!(
                reader
                    .next_block(&runtime)
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("cancelled")
            );
            assert!(
                reader
                    .validate()
                    .unwrap_err()
                    .to_string()
                    .contains("cancelled")
            );
            drop(first);
        }
        store.cleanup().unwrap();
        drop(store);
        drop(work);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        workspace.assert_empty();
    }
}

#[test]
fn closed_namespaces_and_foreign_store_runs_cannot_cross_cleanup_boundaries() {
    let workspace = Workspace::new();
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let work = Arc::new(memory.reserve(1 << 20).unwrap());
    let mut first = store(&workspace, &memory);
    let policy = QueryRunStorePolicy::exact_integer_distinct(
        workspace.0.clone(),
        32 << 20,
        Arc::new(AtomicBool::new(false)),
    );
    let mut second = QueryRunStore::new(
        policy.clone(),
        memory.clone(),
        memory.reserve(128 << 10).unwrap(),
    )
    .unwrap();
    let run = first
        .write_arrays(&spec(2), arrays(&[1, 2]), &runtime, &session, &work)
        .unwrap();
    assert!(second.remove(&run).is_err());
    assert!(
        second
            .open(&run, &spec(0).dtype, &runtime, &session, Arc::clone(&work))
            .is_err()
    );
    assert!(recover(&policy, first.directory()).is_err());
    assert!(
        recover(&policy, second.directory())
            .unwrap_err()
            .to_string()
            .contains("workspace is active")
    );
    second.abandon_for_recovery_test();
    let unknown = second.directory().join("user.txt");
    fs::write(&unknown, b"preserve me").unwrap();
    assert!(
        recover(&policy, second.directory())
            .unwrap_err()
            .to_string()
            .contains("unknown file")
    );
    assert!(unknown.exists());
    assert!(run.path.exists());
    fs::remove_file(unknown).unwrap();
    recover(&policy, second.directory()).unwrap();
    drop(second);
    drop(first);
    drop(run);
    drop(work);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    workspace.assert_empty();
}

fn corrupt_byte_and_assert_open_rejected(
    store: &mut QueryRunStore,
    spec: &QueryRunSpec,
    blocks: impl Iterator<Item = Result<ArrayRef>>,
    offset: u64,
    runtime: &impl BlockingRuntime,
    session: &VortexSession,
    work: &Arc<MemoryLease>,
) -> String {
    use std::io::{Read as _, Seek as _, SeekFrom};
    let corrupted = store
        .write_arrays(spec, blocks, runtime, session, work)
        .unwrap();
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&corrupted.path)
        .unwrap();
    let mut byte = [0_u8];
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.read_exact(&mut byte).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    // Advance kernel mtime/ctime across coarse filesystem timestamp ticks on CI.
    std::thread::sleep(std::time::Duration::from_millis(15));
    file.write_all(&[byte[0] ^ 1]).unwrap();
    file.flush().unwrap();
    drop(file);
    let error = store
        .open(&corrupted, &spec.dtype, runtime, session, Arc::clone(work))
        .err()
        .expect("in-place mutation must invalidate spill run")
        .to_string();
    store.remove(&corrupted).unwrap();
    error
}

#[test]
fn query_run_writer_hashes_only_committed_ranges_across_chunk_and_quota_boundaries() {
    use sha2::{Digest as _, Sha256};
    for size in [
        0,
        1,
        BOUNDED_HEAD_BYTES - 1,
        BOUNDED_HEAD_BYTES,
        CHECKSUM_SCRATCH_BYTES - 1,
        CHECKSUM_SCRATCH_BYTES,
        CHECKSUM_SCRATCH_BYTES + 1,
        3 * CHECKSUM_SCRATCH_BYTES + 127,
    ] {
        let payload = (0..size)
            .map(|i| u8::try_from(i % 251).unwrap())
            .collect::<Vec<_>>();
        let first: [u8; 32] = Sha256::digest(&payload[..size.min(BOUNDED_HEAD_BYTES)]).into();
        let last: [u8; 32] =
            Sha256::digest(&payload[size.saturating_sub(CHECKSUM_SCRATCH_BYTES)..]).into();
        for fragment in [127, 4096, CHECKSUM_SCRATCH_BYTES + 1] {
            let workspace = Workspace::new();
            let file = File::create(workspace.0.join("writer.bin")).unwrap();
            let limit = u64::try_from(size).unwrap();
            let quota = crate::query_spill_quota::Owner::default()
                .bind(limit.max(1))
                .unwrap();
            let mut writer = QuotaWriter::new(file, Arc::clone(&quota), limit);
            for slice in payload.chunks(fragment) {
                writer.write_all(slice).unwrap();
            }
            assert!(writer.write_all(&[1]).is_err());
            let actual = writer.finish().unwrap();
            assert_eq!(actual.bytes, limit);
            assert_eq!(actual.head_digest, first);
            assert_eq!(actual.tail_digest, last);
            let snapshot = quota.snapshot().unwrap();
            assert_eq!(snapshot.live_bytes, limit);
            assert_eq!(snapshot.pending_bytes, 0);
        }
    }
}

#[test]
fn large_multi_block_run_verifies_streaming_digest_and_bounded_head_tail_envelopes() {
    use sha2::{Digest as _, Sha256};
    use vortex::array::dtype::{Nullability, PType};
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let rows = 49_152_usize;
    let block_rows = 8_192_usize;
    let large_spec = QueryRunSpec {
        dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
        rows: rows as u64,
        block_rows,
        metadata_bytes: 32 * 1024,
    };
    let values = (0..rows)
        .map(|i| i64::try_from(i).unwrap().wrapping_mul(2_654_435_761))
        .collect::<Vec<_>>();
    let expected_blocks = || {
        (0..rows).step_by(block_rows).map(|start| {
            let end = (start + block_rows).min(rows);
            Ok(PrimitiveArray::from_iter(values[start..end].iter().copied()).into_array())
        })
    };
    let workspace = Workspace::new();
    let memory = LiveMemoryPool::new(16 << 20).unwrap();
    let work = Arc::new(memory.reserve(4 << 20).unwrap());
    let mut store = store(&workspace, &memory);
    let run = store
        .write_arrays(&large_spec, expected_blocks(), &runtime, &session, &work)
        .unwrap();
    assert!(run.bytes > 192 * 1024, "got {} bytes", run.bytes);
    let actual = fs::read(&run.path).unwrap();
    let head: [u8; 32] = Sha256::digest(&actual[..BOUNDED_HEAD_BYTES]).into();
    let tail: [u8; 32] = Sha256::digest(&actual[actual.len() - CHECKSUM_SCRATCH_BYTES..]).into();
    assert_eq!(run.head_digest, head);
    assert_eq!(run.tail_digest, tail);
    drop(actual);
    let mut reader = store
        .open(
            &run,
            &large_spec.dtype,
            &runtime,
            &session,
            Arc::clone(&work),
        )
        .unwrap();
    let mut read_rows = 0_usize;
    while let Some(block) = reader.next_block(&runtime).unwrap() {
        read_rows += block.array().len();
    }
    assert_eq!(read_rows, rows);
    drop(reader);
    store.remove(&run).unwrap();
    assert_eq!(store.snapshot().runs_validated, 1);
    let middle_offset = run.bytes / 2;
    assert!(middle_offset >= 4096 && middle_offset + 65_536 < run.bytes);
    for target_offset in [17_u64, middle_offset, run.bytes - 17] {
        let error = corrupt_byte_and_assert_open_rejected(
            &mut store,
            &large_spec,
            expected_blocks(),
            target_offset,
            &runtime,
            &session,
            &work,
        );
        assert!(
            error.contains("generation changed"),
            "offset {target_offset}: {error}"
        );
    }
    store.cleanup().unwrap();
    drop((store, work, run));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    workspace.assert_empty();
}

#[path = "local_primitive_query_run_recovery_tests.rs"]
mod recovery;

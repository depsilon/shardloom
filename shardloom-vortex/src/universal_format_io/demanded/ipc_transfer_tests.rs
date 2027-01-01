//! Private IPC ownership from an admitted file through native conversion.
use super::*;
use crate::{
    resident_memory_source::ResidentMemorySource, resident_session::ResidentVortexSession,
    universal_format_io::demanded::LocalColumnarSource,
    vortex_ingest::arrow_ownership::ArrowOwnershipPolicy,
};
use shardloom_core::ColumnRef;
use shardloom_plan::{ProjectionRequest, SourceDemand};

fn demand(max_rows: Option<u64>) -> SourceDemand {
    SourceDemand {
        projection: ProjectionRequest::Columns(vec![ColumnRef::new("n").unwrap()]),
        max_rows,
        ..SourceDemand::default()
    }
}

#[test]
fn complete_owned_ipc_only_retains_unchanged_same_pool_frames() {
    let source = |count| {
        RecordBatch::try_from_iter([(
            "n",
            Arc::new(Int64Array::from_iter_values(0..count)) as ArrayRef,
        )])
        .unwrap()
    };
    let batches = [source(65), source(1), source(65)];
    let token = CancellationToken::default();
    for codec in [CompressionType::ZSTD, CompressionType::LZ4_FRAME] {
        let fixture = Fixture::new(&encode(&batches, false, Some(codec), false));
        let pool = LiveMemoryPool::new(32 << 20).unwrap();
        let foreign = LiveMemoryPool::new(32 << 20).unwrap();
        let local =
            LocalColumnarSource::admit_complete(&fixture.0, "arrow-ipc", false, &pool, &token)
                .unwrap();
        let before = pool.snapshot().reserved_bytes;
        for cancel in [true, false] {
            let cancellation = CancellationToken::default();
            let stream = local
                .complete_ingest_stream(None, &pool, &cancellation)
                .unwrap();
            let (metadata, policy, mut reader) = stream.into_parts();
            assert!(metadata.first_batch_profile.is_some());
            for (i, expected) in batches.iter().enumerate() {
                let batch = reader.next().unwrap().unwrap();
                assert_eq!(&*batch, expected);
                assert_eq!(
                    matches!(
                        batch.ownership(&pool, policy),
                        ArrowOwnershipPolicy::Leased(_)
                    ),
                    i != 1
                );
                assert_eq!(
                    batch.ownership(&pool, ArrowOwnershipPolicy::ValidatedCopy),
                    ArrowOwnershipPolicy::ValidatedCopy
                );
                assert!(!matches!(
                    batch.ownership(&foreign, policy),
                    ArrowOwnershipPolicy::Leased(_)
                ));
                let changed = batch.map(|value| Ok::<_, ()>(value.slice(0, 1))).unwrap();
                assert!(!matches!(
                    changed.ownership(&pool, policy),
                    ArrowOwnershipPolicy::Leased(_)
                ));
                if cancel {
                    cancellation.cancel();
                    assert!(reader.next().unwrap().is_err());
                    break;
                }
            }
            assert!(reader.next().is_none());
            drop((reader, metadata));
            assert_eq!(pool.snapshot().reserved_bytes, before);
        }
        drop(local);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
        assert_eq!(foreign.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn native_owned_ipc_lease_checks_each_frame_and_charges_full_padding() {
    let source = |count| {
        RecordBatch::try_from_iter([
            (
                "n",
                Arc::new(Int64Array::from_iter_values(0..count)) as ArrayRef,
            ),
            (
                "unused",
                Arc::new(Int64Array::from_iter_values(0..count)) as ArrayRef,
            ),
        ])
        .unwrap()
    };
    // The writer cannot profitably compress a single eight-byte value.
    // Check that even a later eligible batch rebinds its own proof.
    let input = [source(65), source(1), source(65)];
    for codec in [CompressionType::LZ4_FRAME, CompressionType::ZSTD] {
        let fixture = Fixture::new(&encode(&input, false, Some(codec), false));
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let pool = session.shared_memory_pool();
        let token = CancellationToken::default();
        let (last, metadata) = session
            .with_native_execution_context(&token, |context| {
                let local = LocalColumnarSource::admit(&fixture.0, "arrow-ipc", &pool, &token)?;
                let prepared = local.prepare(&demand(None), &session, &token)?;
                let mut reader = prepared.open(context)?;
                let mut held = None;
                for expected in [65, 1, 65] {
                    let source = reader.next_native(&session, context)?.unwrap();
                    assert_eq!(source.row_count(), expected);
                    let field = source.batch_array(context)?.slots()[1]
                        .as_ref()
                        .unwrap()
                        .clone();
                    let buffers = field.buffers();
                    let values = buffers[0].as_slice().as_chunks::<8>().0;
                    assert_eq!(values.len(), expected);
                    for (number, bytes) in values.iter().enumerate() {
                        assert_eq!(i64::from_ne_bytes(*bytes), i64::try_from(number).unwrap());
                    }
                    if expected == 1 {
                        assert_eq!(source.intake_columnar_buffer_bytes_copied(), 8);
                        assert_eq!(source.intake_columnar_allocation_bytes_transferred(), 0);
                    } else {
                        assert_eq!(source.intake_columnar_buffer_bytes_copied(), 0);
                        assert_eq!(source.intake_columnar_buffer_bytes_transferred(), 520);
                        assert_eq!(source.intake_columnar_allocation_bytes_transferred(), 576);
                        let metadata = source.batch_release_witness()?;
                        assert_eq!(
                            source.replay_capacity(),
                            Some(
                                metadata.upgrade().unwrap().bytes()
                                    + 576
                                    + memory::reservation_metadata() as u64
                            ),
                            "replay must compare the full retained lease with the cost of copying"
                        );
                        held = Some((buffers[0].slice(512..520), metadata));
                    }
                }
                assert!(reader.next_native(&session, context)?.is_none());
                Ok(held.unwrap())
            })
            .unwrap();
        drop((fixture, session));
        assert_eq!(i64::from_ne_bytes(last.as_slice().try_into().unwrap()), 64);
        let live = pool.snapshot().reserved_bytes - metadata.upgrade().unwrap().bytes();
        assert_eq!(live, 576 + memory::reservation_metadata() as u64);
        drop(last);
        assert!(metadata.upgrade().is_none());
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn native_owned_ipc_private_query_handoff_retains_only_proved_allocations() {
    let input = RecordBatch::try_from_iter([
        (
            "n",
            Arc::new(Int64Array::from_iter_values(0..64)) as ArrayRef,
        ),
        (
            "unused",
            Arc::new(Int64Array::from_iter_values(64..128)) as ArrayRef,
        ),
    ])
    .unwrap();
    // A full private projection can lend exact decompression buffers.
    // Streams and shortened compressed blocks still use the compact copy.
    for (stream, compression, limit, transfer) in [
        (false, None, None, true),
        // A zero-offset prefix can retain all 512 bytes if the copy
        // would cost at least that much (visible bytes + 256 alignment).
        (false, None, Some(32), true),
        (false, None, Some(31), false),
        (false, None, Some(2), false),
        (false, Some(CompressionType::LZ4_FRAME), None, true),
        (false, Some(CompressionType::ZSTD), None, true),
        (false, Some(CompressionType::ZSTD), Some(32), false),
        (true, Some(CompressionType::ZSTD), None, false),
        (true, None, None, false),
    ] {
        let fixture = Fixture::new(&encode(
            std::slice::from_ref(&input),
            stream,
            compression,
            false,
        ));
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let pool = session.shared_memory_pool();
        let token = CancellationToken::default();
        let (child, metadata, retained) = session
            .with_native_execution_context(&token, |context| {
                let local = LocalColumnarSource::admit(&fixture.0, "arrow-ipc", &pool, &token)?;
                let demand = demand(limit);
                let prepared = local.prepare(&demand, &session, &token)?;
                let mut reader = prepared.open(context)?;
                let source = reader.next_native(&session, context)?.unwrap();
                let payload = limit.unwrap_or(64) * 8;
                let moved = source.intake_columnar_buffer_bytes_transferred();
                let copied = source.intake_columnar_buffer_bytes_copied();
                assert_eq!(moved + copied, payload);
                assert_eq!(moved, if transfer { payload } else { 0 });
                assert_eq!(
                    source.intake_columnar_buffer_regions_transferred(),
                    u64::from(transfer)
                );
                let allocation = source.intake_columnar_allocation_bytes_transferred();
                assert_eq!(allocation, if transfer { 512 } else { 0 });
                let metadata = source.batch_release_witness()?;
                let field = source.batch_array(context)?.slots()[1]
                    .as_ref()
                    .unwrap()
                    .clone();
                let child = field.buffers()[0].slice(8..16);
                drop((field, source));
                assert!(reader.next_native(&session, context)?.is_none());
                assert_eq!(reader.report()?.rows_decoded, 64);
                Ok((child, metadata, allocation.max(payload)))
            })
            .unwrap();
        drop((fixture, session));
        let held = pool.snapshot().reserved_bytes;
        assert!(held >= retained + metadata.upgrade().unwrap().bytes());
        assert_eq!(i64::from_ne_bytes(child.as_slice().try_into().unwrap()), 1);
        let retained = child.clone();
        drop(child);
        assert_eq!(pool.snapshot().reserved_bytes, held);
        std::thread::spawn(move || drop(retained)).join().unwrap();
        assert!(metadata.upgrade().is_none());
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn native_owned_ipc_transfer_preserves_the_same_address_only_for_a_unique_buffer() {
    let original = batches()[0].project(&[0, 1]).unwrap();
    let fixture = Fixture::new(&encode(&[original], false, None, false));
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |context| {
            let local = LocalColumnarSource::admit(&fixture.0, "arrow-ipc", &pool, &token)?;
            let demand = demand(None);
            let prepared = local.prepare(&demand, &session, &token)?;
            for shared in [false, true] {
                let mut reader = prepared.open(context)?;
                // Inspect the exact Arrow buffer at the existing private handoff.
                let batch = reader.next_import(context)?.unwrap().batch;
                let array = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let buffer = array.values().inner();
                let before = buffer.as_ptr().addr();
                assert_eq!(buffer.capacity(), 32 * 8);
                let alias = shared.then(|| buffer.clone());
                let (batch, owner) = batch.into_parts();
                let source = ResidentMemorySource::from_local_arrow_with_ownership(
                    &session,
                    batch,
                    context,
                    ArrowOwnershipPolicy::ControlledOwnedReader,
                )?;
                let field = source.batch_array(context)?.slots()[1]
                    .as_ref()
                    .unwrap()
                    .clone();
                let buffers = field.buffers();
                let after = buffers[0].as_slice();
                assert_eq!(before == after.as_ptr().addr(), !shared);
                assert_eq!(
                    source.intake_columnar_buffer_bytes_copied(),
                    if shared { 256 } else { 0 }
                );
                assert_eq!(
                    source.intake_columnar_buffer_bytes_transferred(),
                    if shared { 0 } else { 256 }
                );
                if let Some(alias) = alias {
                    assert_eq!(alias.as_slice(), after);
                }
                drop(owner);
                let (values, tail) = after.as_chunks::<8>();
                assert_eq!(values.len(), 32);
                assert_eq!(tail, &[] as &[u8]);
                for (index, &bytes) in values.iter().enumerate() {
                    assert_eq!(i64::from_ne_bytes(bytes), i64::try_from(index).unwrap());
                }
                assert!(reader.next_import(context)?.is_none());
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

//! A real decoder, conversion and last external slice under the same live pool.
use super::*;

fn input() -> (ParquetFixture, PathBuf) {
    let fixture = ParquetFixture::new("held-payload", 4, 4);
    let path = fixture.dir.join("held.orc");
    let batch = RecordBatch::try_from_iter([
        (
            "n",
            Arc::new(Int64Array::from_iter_values(0..64)) as arrow_array::ArrayRef,
        ),
        (
            "other",
            Arc::new(Int64Array::from_iter_values(64..128)) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    let mut writer =
        orc_rust::ArrowWriterBuilder::new(fs::File::create(&path).unwrap(), batch.schema())
            .try_build()
            .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    (fixture, path)
}

#[test]
fn native_owned_credited_payload_denial_and_cancel_leave_the_same_session_reusable() {
    let (_fixture, path) = input();
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    for attempt in 0..3 {
        let token = CancellationToken::default();
        let result = session.with_native_execution_context(&token, |context| {
            let local = LocalColumnarSource::admit(&path, "orc", &pool, &token)?;
            let prepared = local.prepare(&SourceDemand::default(), &session, &token)?;
            let mut reader = prepared.open(context)?;
            let input = reader.next_import(context)?.unwrap();
            let (physical, held) = input.batch.into_parts();
            let snapshot = pool.snapshot();
            let _pressure = (attempt == 0)
                .then(|| pool.reserve(snapshot.limit_bytes - snapshot.reserved_bytes))
                .transpose()?;
            if attempt == 1 {
                token.cancel();
            }
            let source = ResidentMemorySource::from_local_arrow_with_ownership(
                &session,
                physical,
                context,
                input.ownership,
            )?;
            drop(held);
            assert_eq!(source.intake_columnar_buffer_bytes_transferred(), 1024);
            assert!(reader.next_native(&session, context)?.is_none());
            Ok(())
        });
        match attempt {
            0 => assert!(result.is_err()),
            1 => assert_eq!(result.unwrap_err(), token.check().unwrap_err()),
            _ => result.unwrap(),
        }
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn native_owned_credited_payload_preserves_validity_decimal_and_text_with_independent_owners() {
    use arrow_array::{ArrayRef, BooleanArray, Decimal128Array};
    let fixture = ParquetFixture::new("mixed-held", 4, 4);
    let path = fixture.dir.join("mixed.orc");
    let rows = 97;
    let batch = RecordBatch::try_from_iter([
        (
            "n",
            Arc::new(Int64Array::from_iter(
                (0..rows).map(|n| (n % 3 != 0).then_some(n)),
            )) as ArrayRef,
        ),
        (
            "flag",
            Arc::new(BooleanArray::from_iter(
                (0..rows).map(|n| (n % 5 != 0).then_some(n % 2 == 0)),
            )) as ArrayRef,
        ),
        (
            "value",
            Arc::new(
                Decimal128Array::from_iter(
                    (0..rows).map(|n| (n % 7 != 0).then_some(i128::from(n) - 50)),
                )
                .with_precision_and_scale(15, 2)
                .unwrap(),
            ) as ArrayRef,
        ),
        (
            "label",
            Arc::new(StringArray::from_iter(
                (0..rows).map(|n| (n % 4 != 0).then_some("déjà λ")),
            )) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut writer =
        orc_rust::ArrowWriterBuilder::new(fs::File::create(&path).unwrap(), batch.schema())
            .try_build()
            .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let token = CancellationToken::default();
    let (last, metadata) = session
        .with_native_execution_context(&token, |context| {
            let local = LocalColumnarSource::admit(&path, "orc", &pool, &token)?;
            let prepared = local.prepare(&SourceDemand::default(), &session, &token)?;
            let mut reader = prepared.open(context)?;
            let input = reader.next_import(context)?.unwrap();
            for (actual, original) in input.batch.columns().iter().zip(batch.columns()) {
                assert_eq!(actual.to_data(), original.to_data());
            }
            let first = input.batch.column(0).to_data();
            let before = first.buffers()[0].as_ptr().addr();
            drop(first);
            let (physical, held) = input.batch.into_parts();
            let source = ResidentMemorySource::from_local_arrow_with_ownership(
                &session,
                physical,
                context,
                input.ownership,
            )?;
            drop(held);
            assert_eq!(source.intake_columnar_buffer_bytes_copied(), 0);
            // Four validity bitmaps, one Boolean bitmap, two fixed values, offsets and text.
            assert_eq!(source.intake_columnar_buffer_regions_transferred(), 9);
            assert_eq!(
                source.intake_columnar_allocation_bytes_transferred(),
                5 * 13 + 97 * (8 + 16) + 98 * 4 + 72 * "déjà λ".len() as u64
            );
            let metadata = source.batch_release_witness()?;
            let field = source.batch_array(context)?.slots()[1]
                .as_ref()
                .unwrap()
                .clone();
            let last = field.buffers()[0].slice(0..16);
            assert_eq!(before, last.as_slice().as_ptr().addr());
            assert!(reader.next_native(&session, context)?.is_none());
            Ok((last, metadata))
        })
        .unwrap();
    drop((session, fixture));
    assert_eq!(
        pool.snapshot().reserved_bytes,
        metadata.upgrade().unwrap().bytes() + 97 * 8
    );
    assert_eq!(
        i64::from_ne_bytes(last.as_slice()[8..16].try_into().unwrap()),
        1
    );
    drop(last);
    assert!(metadata.upgrade().is_none());
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn native_owned_credited_payload_survives_until_last_slice_without_a_second_reservation() {
    let (_fixture, path) = input();
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let token = CancellationToken::default();
    for limit in [None, Some(3)] {
        let (child, metadata) = session
            .with_native_execution_context(&token, |context| {
                let local = LocalColumnarSource::admit(&path, "orc", &pool, &token)?;
                let demand = SourceDemand {
                    projection: ProjectionRequest::Columns(vec![ColumnRef::new("n").unwrap()]),
                    max_rows: limit,
                    ..SourceDemand::default()
                };
                let prepared = local.prepare(&demand, &session, &token)?;
                let mut reader = prepared.open(context)?;
                let source = reader.next_native(&session, context)?.unwrap();
                let moved = source.intake_columnar_buffer_bytes_transferred();
                let copied = source.intake_columnar_buffer_bytes_copied();
                assert_eq!(moved + copied, limit.unwrap_or(64) * 8);
                assert_eq!(copied, limit.unwrap_or(0) * 8);
                assert_eq!(source.intake_columnar_allocation_bytes_transferred(), moved);
                let metadata = source.batch_release_witness()?;
                let field = source.batch_array(context)?.slots()[1]
                    .as_ref()
                    .unwrap()
                    .clone();
                let child = field.buffers()[0].slice(8..16);
                drop((field, source));
                assert!(reader.next_native(&session, context)?.is_none());
                Ok((child, metadata))
            })
            .unwrap();
        let held = pool.snapshot().reserved_bytes;
        let structural = metadata.upgrade().unwrap().bytes();
        assert!(held >= structural + limit.unwrap_or(64) * 8);
        if limit.is_none() {
            assert_eq!(held, structural + 512);
        }
        assert_eq!(i64::from_ne_bytes(child.as_slice().try_into().unwrap()), 1);
        let last = child.clone();
        drop(child);
        assert_eq!(pool.snapshot().reserved_bytes, held);
        std::thread::spawn(move || drop(last)).join().unwrap();
        assert!(metadata.upgrade().is_none());
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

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
fn projected_reader_cost_uses_held_fields_and_releases_the_session() {
    use crate::native_work_sizing::ReaderCost;
    let (fixture, path) = input();
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let pool = session.shared_memory_pool();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            for (file, format, name) in [(&path, "orc", "n"), (&fixture.path, "parquet", "k")] {
                let local = LocalColumnarSource::admit(file, format, &pool, &token)?;
                let narrow = local.prepare(
                    &SourceDemand {
                        projection: ProjectionRequest::Columns(vec![ColumnRef::new(name)?]),
                        ..SourceDemand::default()
                    },
                    &session,
                    &token,
                )?;
                let full = local.prepare(&SourceDemand::default(), &session, &token)?;
                let before = pool.snapshot().reserved_bytes;
                let selected = narrow.bound_workspace(ctx)?;
                let all = full.bound_workspace(ctx)?;
                let ReaderCost::Separate { cursor, batch } = selected else {
                    panic!("missing fixed projection proof")
                };
                assert!(cursor > 0 && batch > 0);
                if format == "orc" {
                    let ReaderCost::Separate {
                        cursor: other,
                        batch: wide,
                    } = all
                    else {
                        panic!("missing whole stripe proof")
                    };
                    assert_eq!(cursor, other);
                    assert!(batch < wide, "{selected:?} vs {all:?}");
                } else {
                    assert!(
                        matches!(all, ReaderCost::Combined(_)),
                        "text backing has no separate lifetime proof"
                    );
                    let group = local.parquet_file(0);
                    let physical = group.metadata.metadata().row_group(0);
                    let column = physical.column(0);
                    assert_eq!(
                        cursor,
                        8192 + chunks::SelectedChunks::directory_bytes(1)?
                            + u64::try_from(column.uncompressed_size()).unwrap()
                            + u64::try_from(column.compressed_size()).unwrap()
                    );
                }
                assert_eq!(pool.snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn physical_access_requires_held_coordinates_and_separate_payload_proof() {
    use super::source::RegionAccess as Access;
    let (fixture, path) = input();
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let token = CancellationToken::default();
    for (file, format, rows, selectable) in [
        (&fixture.path, "parquet", 4, true),
        (&path, "orc", 64, false),
    ] {
        let local = LocalColumnarSource::admit(file, format, &pool, &token).unwrap();
        assert_eq!(local.regions, Access::Held);
        for prefix in [None, Some(1)] {
            let demand = SourceDemand {
                max_rows: prefix,
                ..SourceDemand::default()
            };
            let source = local.prepare(&demand, &session, &token).unwrap();
            assert!(source.has_bound_regions());
            assert_eq!(source.bound_extent(), Some(prefix.unwrap_or(rows)));
            assert_eq!(source.can_stage_payload(), prefix.is_none() && selectable);
            assert_eq!(source.supports_ordered_replay(), prefix.is_none());
            assert_eq!(
                source.complete_output_rows(),
                prefix.is_none().then_some(usize::try_from(rows).unwrap())
            );
        }
    }
    assert_eq!(pool.snapshot().reserved_bytes, 0);
    assert_eq!(
        Access::Indexed(2).common(Access::Indexed(4)),
        Access::Indexed(6)
    );
    assert_eq!(
        Access::Indexed(1).common(Access::Sequential),
        Access::Sequential
    );
    assert_eq!(
        Access::Indexed(usize::MAX).common(Access::Indexed(1)),
        Access::Sequential
    );
    assert_eq!(Access::Held.common(Access::Indexed(1)), Access::Sequential);
    assert_eq!(Access::Held.common(Access::Held), Access::Held);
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
            let ownership = input.batch.ownership(
                context.memory(),
                crate::vortex_ingest::arrow_ownership::ArrowOwnershipPolicy::ControlledOwnedReader,
            );
            let (physical, held) = input.batch.into_parts();
            let snapshot = pool.snapshot();
            let _pressure = (attempt == 0)
                .then(|| pool.reserve(snapshot.limit_bytes - snapshot.reserved_bytes))
                .transpose()?;
            if attempt == 1 {
                token.cancel();
            }
            let source = ResidentMemorySource::from_local_arrow_with_ownership(
                &session, physical, context, ownership,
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

fn lane_threshold(
    reader: &mut ColumnarReader,
    group: SourceGroup,
    ctx: &NativeExecutionContext<'_>,
    owners: u64,
) -> Result<u64> {
    use parquet_decoder::ProjectedChunks;
    let memory = ctx.memory();
    let baseline = memory.snapshot().reserved_bytes;

    let mut low = 0;
    let mut high = memory.snapshot().limit_bytes;
    while low < high {
        let middle = low + (high - low) / 2;
        reader.limit_selection((middle, owners));
        if reader
            .admit_selection(ProjectedChunks, group, ctx)?
            .is_some()
        {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    reader.limit_selection((low - 1, owners));
    assert!(
        reader
            .admit_selection(ProjectedChunks, group, ctx)?
            .is_none()
    );
    reader.limit_selection((low, owners));
    assert!(
        reader
            .admit_selection(ProjectedChunks, group, ctx)?
            .is_some()
    );
    assert_eq!(reader.key_filter_rows_decoded, 0);
    assert_eq!(reader.cursor.row_groups_read, 0);
    assert_eq!(memory.snapshot().reserved_bytes, baseline);
    Ok(low)
}

/// Hold two actual lane owners concurrently, independently of task scheduling.
/// Find the exact one-byte decision boundary by varying only the lane grant.
/// No calls to the key decoder are allowed during this search.
#[test]
fn staged_group_credit_is_per_lane_and_charged_before_any_key_read() -> Result<()> {
    use parquet_decoder::ProjectedChunks;
    use shardloom_core::{ComparisonOp, StatValue};

    const GROUP: usize = 32_771;
    let fixture = ParquetFixture::with_keys("selection-budget", GROUP * 2, GROUP, |i| {
        i64::try_from(i % 4).unwrap()
    });
    let session = ResidentVortexSession::new(64 << 20, 2)?;
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    session.with_native_execution_context(&token, |ctx| {
        let source = LocalColumnarSource::admit(&fixture.path, "parquet", &memory, &token)?;
        let prepared = source.prepare(
            &SourceDemand {
                projection: ProjectionRequest::Columns(vec![
                    ColumnRef::new("k")?,
                    ColumnRef::new("v")?,
                ]),
                ..SourceDemand::default()
            },
            &session,
            &token,
        )?;
        let matches = PredicateExpr::Compare {
            column: ColumnRef::new("k")?,
            op: ComparisonOp::Lt,
            value: StatValue::Int64(3),
        };
        let open = |i: usize| {
            let group = prepared.row_groups[i];
            let mut reader =
                prepared.open_row_group_range(i..i + 1, Some(matches.clone()), false, true, ctx)?;
            let file = prepared.source.parquet_file(group.file);
            reader.input = Some((
                group.file,
                ctx.local_source_reader(Arc::clone(file.identity), Arc::clone(&reader.metrics))?,
            ));
            Ok::<_, shardloom_core::ShardLoomError>(reader)
        };
        let mut first = open(0)?;
        let mut second = open(1)?;
        let group = prepared.row_groups[0];
        let baseline = memory.snapshot().reserved_bytes;
        let ordered = lane_threshold(&mut first, group, ctx, 4)?;
        let direct = lane_threshold(&mut first, group, ctx, 1)?;
        assert!(ordered > direct);
        let available = memory.snapshot().limit_bytes - baseline;
        let pressure = memory.reserve(available - direct + 1)?;
        assert!(
            first
                .admit_selection(ProjectedChunks, group, ctx)?
                .is_none()
        );
        drop(pressure);
        let pressure = memory.reserve(available - direct)?;
        let one = first.admit_selection(ProjectedChunks, group, ctx)?.unwrap();
        let held = memory.snapshot().reserved_bytes - baseline - pressure.bytes();
        assert!(held > 0);
        drop(pressure);
        assert_eq!(memory.snapshot().reserved_bytes, baseline + held);

        let other = prepared.row_groups[1];
        let two = second
            .admit_selection(ProjectedChunks, other, ctx)?
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, baseline + 2 * held);
        let (_, _, left) = one.read_keys(&mut first, &session, ctx)?;
        let (_, _, right) = two.read_keys(&mut second, &session, ctx)?;
        assert_eq!(
            left.positions.count() + right.positions.count(),
            (GROUP * 2 - GROUP * 2 / 4) as u64
        );
        assert_eq!(first.key_filter_rows_decoded, GROUP as u64);
        assert_eq!(second.key_filter_rows_decoded, GROUP as u64);
        assert!(memory.snapshot().reserved_bytes > baseline);
        drop((left, right));
        assert_eq!(memory.snapshot().reserved_bytes, baseline);
        Ok(())
    })?;
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    Ok(())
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
            let ownership = input.batch.ownership(
                context.memory(),
                crate::vortex_ingest::arrow_ownership::ArrowOwnershipPolicy::ControlledOwnedReader,
            );
            let (physical, held) = input.batch.into_parts();
            let source = ResidentMemorySource::from_local_arrow_with_ownership(
                &session, physical, context, ownership,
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

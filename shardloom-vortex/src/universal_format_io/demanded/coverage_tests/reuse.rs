// SPDX-License-Identifier: Apache-2.0
//! Cross-operation controls for exact field identity and bounded retention.
use super::*;
use arrow_array::{ArrayRef as ArrowArray, BooleanArray, Date32Array, Decimal128Array};

fn mixed(fixture: &Fixture, delta: i64) {
    let n = fixture.rows;
    let costs = Decimal128Array::from_iter(
        (0..n).map(|r| (!r.is_multiple_of(11)).then_some(r as i128 * 133 - 747)),
    )
    .with_precision_and_scale(24, 2)
    .unwrap();
    let batch = RecordBatch::try_from_iter([
        ("invoice", Arc::new(costs) as ArrowArray),
        (
            "k",
            Arc::new(Int64Array::from_iter_values(
                (0..n).map(|r| i64::try_from(r).unwrap() + delta),
            )) as ArrowArray,
        ),
        (
            "day",
            Arc::new(Date32Array::from_iter((0..n).map(|r| {
                (!r.is_multiple_of(5)).then_some(17_100 - i32::try_from(r).unwrap())
            }))) as ArrowArray,
        ),
        (
            "flag",
            Arc::new(BooleanArray::from_iter(
                (0..n).map(|r| Some(r.is_multiple_of(2))),
            )) as ArrowArray,
        ),
    ])
    .unwrap();
    fixture.write_batch(&batch, 9001);
}

fn checked(
    fixture: &Fixture,
    session: &ResidentVortexSession,
    names: &[&str],
    limit: Option<u64>,
    delta: i64,
) -> ColumnarReadReport {
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let source = LocalColumnarSource::admit(
                &fixture.path(),
                "parquet",
                ctx.memory(),
                ctx.cancellation(),
            )?;
            let prepared = source.prepare(&demand(names, limit), session, ctx.cancellation())?;
            let mut reader = prepared.open(ctx)?;
            let mut total = 0;
            let mut exec = ctx.native_session().create_execution_ctx();
            while let Some((native, first)) = reader.next_native_located(session, ctx)? {
                assert_eq!(first, total);
                let witness = native.batch_release_witness()?;
                for name in names {
                    let field = crate::local_primitives::logical_field_from_native_array(
                        native.batch_array(ctx)?,
                        name,
                    )?;
                    for local in 0..native.row_count() {
                        let row = usize::try_from(first).unwrap() + local;
                        let s = field.execute_scalar(local, &mut exec).map_err(failed)?;
                        match *name {
                            "invoice" => {
                                let expected =
                                    (!row.is_multiple_of(11)).then_some(row as i128 * 133 - 747);
                                assert_eq!(
                                    s.as_decimal()
                                        .decimal_value()
                                        .map(|n| n.cast::<i128>().unwrap()),
                                    expected
                                );
                            }
                            "k" => {
                                assert_eq!(
                                    s.as_primitive().as_::<i64>(),
                                    Some(i64::try_from(row).unwrap() + delta)
                                );
                            }
                            "day" => assert_eq!(
                                s.as_extension()
                                    .to_storage_scalar()
                                    .as_primitive()
                                    .as_::<i32>(),
                                (!row.is_multiple_of(5))
                                    .then_some(17_100 - i32::try_from(row).unwrap())
                            ),
                            "flag" => assert_eq!(s.as_bool().value(), Some(row.is_multiple_of(2))),
                            other => assert_eq!(
                                s.as_primitive().as_::<i64>(),
                                Some(
                                    i64::try_from(row).unwrap()
                                        + other[1..].parse::<i64>().unwrap()
                                )
                            ),
                        }
                    }
                }
                total += native.row_count() as u64;
                drop(native);
                assert_eq!(witness.strong_count(), 0);
            }
            assert_eq!(total, limit.unwrap_or(fixture.rows as u64));
            source.validate_generation_controlled(ctx.cancellation())?;
            reader.report()
        })
        .unwrap()
}

#[test]
fn replay_needs_whole_rows_and_all_fields_of_one_credited_intake() {
    let fixture = Fixture::new(4096, 4096);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let check = |names: &[&str], prefix: Option<u64>, eligible: bool, hits: u64| {
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let source = LocalColumnarSource::admit(
                    &fixture.path(),
                    "parquet",
                    ctx.memory(),
                    ctx.cancellation(),
                )?;
                let prepared =
                    source.prepare(&demand(names, prefix), &session, ctx.cancellation())?;
                let mut reader = prepared.open(ctx)?;
                let (batch, first) = reader.next_native_located(&session, ctx)?.unwrap();
                let count = prefix.unwrap_or(4096);
                assert_eq!((first, batch.row_count() as u64), (0, count));
                validate(batch.batch_array(ctx)?, 0, names, 0, ctx)?;
                assert_eq!(
                    batch.replay_capacity().is_some(),
                    eligible,
                    "{names:?} {prefix:?}"
                );
                let released = batch.batch_release_witness()?;
                if eligible {
                    let replay = batch.into_replay_array()?;
                    assert!(released.strong_count() > 0);
                    validate(&replay, 0, names, 0, ctx)?;
                } else {
                    drop(batch);
                }
                assert_eq!(released.strong_count(), 0);
                assert!(reader.next_native(&session, ctx)?.is_none());
                let report = reader.report()?;
                assert_eq!(report.native_coverage_field_rows, hits * count);
                source.validate_generation_controlled(ctx.cancellation())
            })
            .unwrap();
    };
    check(&["a", "b"], None, true, 0);
    check(&["b", "a"], None, true, 2);
    check(&["a", "b"], Some(4095), false, 2);
    check(&["a"], None, false, 1);
    check(&["c"], None, true, 0);
    check(&["a", "c"], None, false, 2);
    check(&["text"], None, false, 0);
    check(&["text"], None, false, 1);
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn completed_columns_keep_original_rows_across_mixed_fresh_bindings() {
    let fixture = Fixture::new(17_003, 9001);
    mixed(&fixture, 0);
    let session = ResidentVortexSession::new(128 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let key = checked(&fixture, &session, &["k"], None, 0);
    let short = checked(&fixture, &session, &["day", "k", "invoice"], Some(211), 0);
    let mixed_read = checked(&fixture, &session, &["k", "invoice", "day"], None, 0);
    let boolean = checked(&fixture, &session, &["flag", "day", "k"], None, 0);
    let warm = checked(&fixture, &session, &["day", "invoice", "k"], None, 0);
    assert_eq!(key.native_coverage_field_rows, 0);
    assert_eq!(short.native_coverage_field_rows, 211);
    assert_eq!(
        short.native_coverage_retained_bytes,
        key.native_coverage_retained_bytes
    );
    assert_eq!(mixed_read.native_coverage_field_rows, 17_003);
    assert_eq!(mixed_read.rows_decoded, 17_003);
    assert_eq!(mixed_read.native_coverage_regions, 2);
    assert_eq!(boolean.native_coverage_field_rows, 34_006);
    assert_eq!(boolean.rows_decoded, 17_003);
    assert!(boolean.data_read_bytes > 0 && boolean.data_read_bytes < key.data_read_bytes);
    assert_eq!(
        boolean.native_coverage_retained_bytes,
        mixed_read.native_coverage_retained_bytes
    );
    assert_eq!(warm.native_coverage_field_rows, 51_009);
    assert_eq!((warm.data_read_bytes, warm.rows_decoded), (0, 0));
    mixed(&fixture, 811);
    let changed = checked(&fixture, &session, &["day", "invoice", "k"], None, 811);
    assert_eq!(changed.native_coverage_field_rows, 0);
    assert_eq!(changed.rows_decoded, 17_003);
    pool.reclaim_optional_memory();
    let reclaimed = checked(&fixture, &session, &["k", "day"], None, 811);
    assert_eq!(reclaimed.native_coverage_field_rows, 0);
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn oversize_optional_record_does_not_displace_a_completed_key() {
    let fixture = Fixture::new(33_811, 33_811);
    let names = (0..17).map(|i| format!("v{i}")).collect::<Vec<_>>();
    let batch = RecordBatch::try_from_iter(names.iter().enumerate().map(|(i, name)| {
        (
            name,
            Arc::new(Int64Array::from_iter_values(
                (0..fixture.rows).map(|r| i64::try_from(r + i).unwrap()),
            )) as ArrowArray,
        )
    }))
    .unwrap();
    fixture.write_batch(&batch, fixture.rows);
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let names = names.iter().map(String::as_str).collect::<Vec<_>>();
    let cold = checked(&fixture, &session, &names[..1], None, 0);
    let wide = checked(&fixture, &session, &names, None, 0);
    let key = checked(&fixture, &session, &names[..1], None, 0);
    assert_eq!(cold.native_coverage_field_rows, 0);
    assert_eq!(wide.native_coverage_field_rows, 33_811);
    assert_eq!(
        wide.native_coverage_retained_bytes,
        cold.native_coverage_retained_bytes
    );
    assert_eq!(
        (
            key.native_coverage_field_rows,
            key.rows_decoded,
            key.data_read_bytes
        ),
        (33_811, 0, 0)
    );
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

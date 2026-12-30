//! Validation columns must keep their original error and row coordinates.
use super::*;
use arrow_array::{Decimal128Array, Float64Array};
use shardloom_core::StatValue;

const GROUP: usize = batch_work::MAX_ROWS + 513;

fn key(i: usize) -> i64 {
    i64::try_from(i % GROUP * 3 + i / GROUP).unwrap()
}

fn fixture(bad_decimal: Option<usize>, bad_float: Option<usize>) -> ParquetFixture {
    let rows = 0..GROUP * 3;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("amount", DataType::Decimal128(4, 2), true),
            Field::new("rate", DataType::Float64, false),
            Field::new("v", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.clone().map(key))),
            Arc::new(
                Decimal128Array::from_iter(rows.clone().map(|i| {
                    if Some(i) == bad_decimal {
                        Some(12_345)
                    } else {
                        (!i.is_multiple_of(3)).then(|| i128::from(key(i) % 1000))
                    }
                }))
                .with_precision_and_scale(4, 2)
                .unwrap(),
            ),
            Arc::new(Float64Array::from_iter_values(rows.clone().map(|i| {
                if Some(i) == bad_float {
                    f64::NAN
                } else {
                    f64::from(u32::try_from(i).unwrap())
                }
            }))),
            Arc::new(StringArray::from_iter_values(
                rows.map(|i| format!("payload-{i}")),
            )),
        ],
    )
    .unwrap();
    ParquetFixture::write("mixed", &batch, GROUP)
}

fn with_reader(
    fixture: &ParquetFixture,
    indices: &[usize],
    check: impl FnOnce(
        &ResidentVortexSession,
        &NativeExecutionContext<'_>,
        &mut ColumnarReader,
    ) -> Result<()>,
) {
    let session =
        ResidentVortexSession::new_with_float_policy(64 << 20, 2, FloatPolicy::Strict).unwrap();
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |ctx| {
        let admitted = LocalColumnarSource::admit(&fixture.path, "parquet", &memory, &token)?;
        let source = admitted.prepare(
            &SourceDemand {
                projection: ProjectionRequest::Columns(vec![
                    ColumnRef::new("v")?,
                    ColumnRef::new("amount")?,
                    ColumnRef::new("rate")?,
                    ColumnRef::new("k")?,
                ]),
                ..SourceDemand::default()
            },
            &session,
            &token,
        )?;
        let predicate = PredicateExpr::InList {
            column: ColumnRef::new("k")?,
            values: indices.iter().map(|&i| StatValue::Int64(key(i))).collect(),
            negated: false,
        };
        let group = source.row_groups[0];
        let plan = early_filter::plan(
            &source,
            source.source.parquet_file(group.file),
            group.rows,
            Some((&predicate, true)),
            None,
            &[],
            false,
            ctx.float_policy(),
        )
        .expect("checked leaves and a late payload");
        assert!(plan.fits(&source, group, ctx));
        let broad = PredicateExpr::Compare {
            column: ColumnRef::new("k")?,
            op: shardloom_core::ComparisonOp::GtEq,
            value: StatValue::Int64(0),
        };
        assert!(
            early_filter::plan(
                &source,
                source.source.parquet_file(group.file),
                group.rows,
                Some((&broad, true)),
                None,
                &[],
                false,
                ctx.float_policy(),
            )
            .is_none()
        );
        let snapshot = memory.snapshot();
        let pressure = memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 4096)?;
        assert!(!plan.fits(&source, group, ctx));
        drop(pressure);
        let mut reader = source.open_row_group_range_with_filters(
            0..3,
            Some((predicate, true)),
            None,
            false,
            Arc::from([]),
            false,
            true,
            ctx,
        )?;
        check(&session, ctx, &mut reader)
    });
    assert_eq!(result, token.check());
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn validation_covers_rejected_rows_but_payload_follows_selected_coordinates() {
    let expected = [2, 3, GROUP - 1, 2 * GROUP + 5, 3 * GROUP - 2];
    with_reader(&fixture(None, None), &expected, |session, ctx, reader| {
        let mut seen = Vec::new();
        let mut exec = ctx.native_session().create_execution_ctx();
        while let Some(batch) = reader.next_native_batch(session, ctx)? {
            assert!(batch.filter_status.mandatory_predicate_satisfied);
            let array = batch.source.batch_array(ctx)?;
            let field =
                |name| crate::local_primitives::logical_field_from_native_array(array, name);
            let (v, amount, rate, k) = (field("v")?, field("amount")?, field("rate")?, field("k")?);
            for (i, row) in batch.selection.positions().into_iter().enumerate() {
                let index = usize::try_from(row).unwrap();
                assert_eq!(
                    k.execute_scalar(i, &mut exec)
                        .unwrap()
                        .as_primitive()
                        .as_::<i64>(),
                    Some(key(index))
                );
                assert_eq!(
                    v.execute_scalar(i, &mut exec)
                        .unwrap()
                        .as_utf8()
                        .value()
                        .unwrap()
                        .as_str(),
                    format!("payload-{index}")
                );
                assert_eq!(
                    amount
                        .execute_scalar(i, &mut exec)
                        .unwrap()
                        .as_decimal()
                        .decimal_value()
                        .map(|d| d.cast::<i128>().unwrap()),
                    (!index.is_multiple_of(3)).then(|| i128::from(key(index) % 1000))
                );
                assert_eq!(
                    rate.execute_scalar(i, &mut exec)
                        .unwrap()
                        .as_primitive()
                        .as_::<f64>(),
                    Some(f64::from(u32::try_from(index).unwrap()))
                );
                seen.push(index);
            }
        }
        assert_eq!(seen, expected);
        let report = reader.report()?;
        assert_eq!(report.row_groups_pruned, 0);
        assert_eq!(report.key_filter_rows_decoded, (3 * GROUP) as u64);
        assert_eq!(report.payload_rows_decoded, expected.len() as u64);
        let file = reader.prepared.source.parquet_file(0);
        let rows = file.metadata.metadata().row_groups();
        let read = rows
            .iter()
            .enumerate()
            .map(|(i, group)| {
                group
                    .columns()
                    .iter()
                    .take(if i == 1 { 3 } else { 4 })
                    .map(|c| c.byte_range().1)
                    .sum::<u64>()
            })
            .sum::<u64>();
        assert_eq!(report.selected_chunk_bytes_read, read);
        assert_eq!(report.data_read_bytes, read);
        Ok(())
    });
}

#[test]
fn mixed_invalid_discarded_values_still_fail_in_source_order() {
    for (decimal, float, message) in [
        (Some(23), None, "precision"),
        (None, Some(47), "finite"),
        (Some(101), Some(11), "precision"),
    ] {
        with_reader(&fixture(decimal, float), &[3], |session, ctx, reader| {
            let error = reader
                .next_native_batch(session, ctx)
                .err()
                .expect("invalid unselected row");
            assert!(error.to_string().contains(message), "{error}");
            assert!(reader.report().is_err());
            Ok(())
        });
    }
}

#[test]
fn earlier_selected_rows_precede_later_validation_failure() {
    with_reader(
        &fixture(None, Some(GROUP - 1)),
        &[3],
        |session, ctx, reader| {
            let first = reader
                .next_native_batch(session, ctx)?
                .expect("validated prefix");
            assert_eq!(first.selection.positions(), vec![3]);
            let error = reader
                .next_native_batch(session, ctx)
                .err()
                .expect("later invalid batch");
            assert!(error.to_string().contains("finite"), "{error}");
            assert!(reader.report().is_err());
            Ok(())
        },
    );
}

#[test]
fn cancelled_mixed_payload_cannot_publish_a_partial_selection() {
    with_reader(
        &fixture(None, None),
        &[3, GROUP + 3],
        |session, ctx, reader| {
            let first = reader
                .next_native_batch(session, ctx)?
                .expect("first group");
            assert_eq!(first.selection.positions(), vec![3]);
            ctx.cancellation().cancel();
            let error = reader
                .next_native_batch(session, ctx)
                .err()
                .expect("cancelled second group");
            assert_eq!(error, ctx.check_cancelled().unwrap_err());
            assert!(reader.report().is_err());
            Ok(())
        },
    );
}

#[test]
fn tight_grant_admits_the_original_stream_instead_of_holding_selection() {
    with_reader(&fixture(None, None), &[3], |session, ctx, reader| {
        let grant = ctx.memory().snapshot();
        let _pressure = ctx
            .memory()
            .reserve(grant.limit_bytes - grant.reserved_bytes - (2 << 20))?;
        let mut rows = 0;
        while let Some(batch) = reader.next_native_batch(session, ctx)? {
            assert!(!batch.filter_status.mandatory_predicate_satisfied);
            rows += batch.source.row_count();
        }
        assert_eq!(rows, GROUP * 3);
        let report = reader.report()?;
        assert_eq!(
            (report.key_filter_rows_decoded, report.payload_rows_decoded),
            (0, 0)
        );
        Ok(())
    });
}

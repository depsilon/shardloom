//! Actual private decoder admission, counted at the shared native query intake.
use super::*;
use arrow_array::Float64Array;
use serde_json::json;

#[path = "local_primitive_relational_source_demand_transfer_types_tests.rs"]
mod types_tests;

#[test]
fn columnar_coverage_certificate_distinguishes_delivery_retention_and_current_decoding() {
    use shardloom_core::RepresentationState;
    let fixture = ParquetFixture::new();
    let policy = policy();
    let session = ResidentVortexSession::new(
        policy.resource_envelope.memory_budget_bytes,
        policy.max_parallelism,
    )
    .unwrap();
    let pool = session.shared_memory_pool();
    for (names, decoded, reused) in [
        (vec!["n"], 16, 0),
        (vec!["n", "other"], 16, 16),
        (vec!["n", "other"], 0, 32),
    ] {
        let prepared = prepare_relational_with_schema_in_session(policy, &session, |p| {
            let source = LocalColumnarSource::admit(
                &fixture.path(),
                "parquet",
                &p.shared_memory_pool(),
                &p.cancellation_token(),
            )?;
            p.register_local_source(
                DatasetUri::new(fixture.path().display().to_string())?,
                source,
            )?;
            Ok(fixture.scan(&names, None))
        })
        .unwrap();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            (0..16)
                .map(|n| {
                    if names.len() == 1 {
                        json!({"n":n})
                    } else {
                        json!({"n":n,"other":n+100})
                    }
                })
                .collect::<Vec<_>>()
        );
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.columnar_rows_decoded, decoded);
        assert_eq!(input.columnar_native_coverage_field_rows, reused);
        let certificate = &result.execution.native_io_certificate;
        assert!(certificate.is_certified());
        let report = &certificate.source_pushdown_report;
        assert!(
            report
                .guarantee
                .contains("input_delivery_owners_released_before_next_demand")
        );
        assert!(
            report
                .guarantee
                .contains("bounded_optional_native_source_coverage_may_retain_credited_backing")
        );
        assert!(
            !report
                .guarantee
                .contains("all_input_buffer_owners_released")
        );
        assert!(
            report
                .proof_basis
                .contains(&format!("native_source_coverage_field_rows={reused} "))
        );
        assert!(
            report
                .proof_basis
                .contains("retained_native_source_coverage_is_not_new_arrow_intake")
        );
        assert!(certificate.side_effects.data_materialized);
        assert!(!certificate.side_effects.fallback_attempted);
        assert_eq!(certificate.side_effects.arrow_converted, decoded > 0);
        let state = if decoded == 0 {
            RepresentationState::DecodedColumnar
        } else {
            RepresentationState::ForeignEncoded
        };
        assert_eq!(certificate.materialization_boundaries[0].from_state, state);
        if decoded == 0 {
            assert_eq!(input.columnar_data_read_bytes, 0);
            assert_eq!(input.intake_columnar_buffer_bytes_copied, 0);
            assert_eq!(input.intake_columnar_buffer_bytes_transferred, 0);
        }
    }
    assert!(pool.snapshot().reserved_bytes > 0);
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

fn numeric_fixture(rows: usize, group_rows: usize, dictionary: bool) -> ParquetFixture {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("value", DataType::Float64, true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|n| i64::try_from(n).unwrap() * 17 - 91),
            )),
            Arc::new(Float64Array::from_iter((0..rows).map(|n| {
                (n % 11 != 3).then_some(if n % 7 == 0 {
                    -0.0
                } else {
                    f64::from(u32::try_from(n).unwrap()) / 8.0
                })
            }))),
        ],
    )
    .unwrap();
    ParquetFixture::with_properties(
        batch,
        WriterProperties::builder()
            .set_max_row_group_row_count(Some(group_rows))
            .set_dictionary_enabled(dictionary)
            .build(),
    )
}

fn referenced_bytes(fixture: &ParquetFixture) -> u64 {
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(fs::File::open(fixture.path()).unwrap()).unwrap();
    let groups = builder.metadata().num_row_groups();
    (0..groups)
        .map(|group| {
            ParquetRecordBatchReaderBuilder::try_new(fs::File::open(fixture.path()).unwrap())
                .unwrap()
                .with_row_groups(vec![group])
                .with_batch_size(8192)
                .build()
                .unwrap()
                .map(|batch| {
                    crate::vortex_ingest::arrow_ownership::batch_copy_buffer_bytes(&batch.unwrap())
                        .unwrap()
                })
                .sum::<u64>()
        })
        .sum()
}

#[test]
fn parquet_query_transfer_counts_actual_buffers_and_preserves_all_rows() {
    for dictionary in [false, true] {
        for (rows, group_rows) in [(0, 17), (1, 1), (131, 17), (16_385, 16_384)] {
            let fixture = numeric_fixture(rows, group_rows, dictionary);
            let prepared = fixture.prepare(&fixture.scan(&[], None));
            let initial = prepared.snapshot().memory.reserved_bytes;
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let expected = (0..rows).map(|n| json!({
                "n":i64::try_from(n).unwrap() * 17 - 91,
                "value":(n % 11 != 3).then_some(if n % 7 == 0 { -0.0 } else { f64::from(u32::try_from(n).unwrap()) / 8.0 }),
            })).collect::<Vec<_>>();
            assert_eq!(json_rows(&result), expected);
            let input = result.execution.input.as_ref().unwrap();
            assert_eq!(input.rows, rows as u64);
            assert!(input.end_of_input_observed && input.output_ownership_detached);
            assert!(
                input.intake_columnar_allocation_bytes_transferred
                    >= input.intake_columnar_buffer_bytes_transferred
            );
            let referenced = referenced_bytes(&fixture);
            assert_eq!(
                input.intake_columnar_buffer_bytes_copied
                    + input.intake_columnar_buffer_bytes_transferred,
                referenced
            );
            {
                use shardloom_core::native_io_decisions::NativeIoCapability;
                let decision = result
                    .execution
                    .native_io_certificate
                    .capability_decisions
                    .get(NativeIoCapability::RepresentationRetention);
                if referenced == 0 {
                    assert!(decision.is_none());
                } else {
                    let decision = decision.unwrap();
                    assert_eq!(
                        decision.observed.copied_buffer_bytes.unwrap_or(0),
                        input.intake_columnar_buffer_bytes_copied
                    );
                    assert_eq!(
                        decision.observed.transferred_buffer_bytes.unwrap_or(0),
                        input.intake_columnar_buffer_bytes_transferred
                    );
                    assert_eq!(
                        decision.executed > 0,
                        input.intake_columnar_buffer_bytes_transferred > 0
                    );
                    assert_eq!(
                        decision.declined > 0,
                        input.intake_columnar_buffer_bytes_copied > 0
                    );
                }
            }
            if rows >= 128 && group_rows >= 128 {
                assert!(
                    input.intake_columnar_buffer_bytes_transferred > 0,
                    "{input:?}"
                );
                assert!(input.intake_columnar_buffer_regions_transferred > 0);
                assert!(
                    input.intake_columnar_buffer_bytes_copied < referenced,
                    "{input:?}"
                );
            }
            let proof = &result
                .execution
                .native_io_certificate
                .source_pushdown_report
                .proof_basis;
            assert!(proof.contains(&format!(
                "intake_columnar_buffer_bytes_transferred={}",
                input.intake_columnar_buffer_bytes_transferred
            )));
            drop(result);
            prepared
                .session
                .shared_memory_pool()
                .reclaim_optional_memory();
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        }
    }
}

#[test]
fn parquet_query_transfer_keeps_demanded_projection_and_floating_bits() {
    let fixture = numeric_fixture(131, 128, false);
    // An excluded payload page is still excluded under the prior demand scope.
    fixture.corrupt_chunk(1, 1);
    let prepared = fixture.prepare(&fixture.scan(&["n"], None));
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        (0..131)
            .map(|n| json!({"n":n * 17 - 91}))
            .collect::<Vec<_>>()
    );
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(input.columnar_projected_columns, 1);
    assert_eq!(input.columnar_available_columns, 2);
    assert_eq!(
        input.intake_columnar_buffer_bytes_transferred + input.intake_columnar_buffer_bytes_copied,
        131 * 8
    );
    assert!(input.intake_columnar_buffer_bytes_transferred > 0);
    assert!(
        fixture
            .prepare(&fixture.scan(&[], None))
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );

    let fixture = numeric_fixture(131, 17, true);
    let result = fixture
        .prepare(&fixture.scan(&["value"], None))
        .execute_native(&CancellationToken::default())
        .unwrap();
    let mut context = result.result.create_execution_ctx();
    let mut row = 0;
    for batch in result.result.arrays() {
        let values = crate::local_primitives::logical_field_from_native_array(batch, "value")
            .unwrap()
            .execute::<PrimitiveArray>(&mut context)
            .unwrap();
        for i in 0..values.len() {
            if row % 11 != 3 {
                let expected = if row % 7 == 0 {
                    -0.0_f64
                } else {
                    f64::from(row) / 8.0
                };
                assert_eq!(values.as_slice::<f64>()[i].to_bits(), expected.to_bits());
            }
            row += 1;
        }
    }
    assert_eq!(row, 131);
}

fn repeated_scan(fixture: &ParquetFixture, names: &[&str]) -> VortexRelationalPlan {
    VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: fixture.scan(names, None),
        right: fixture.scan(names, None),
        kind: VortexRelationalSetKind::UnionAll,
    }))
}

#[test]
fn ordered_replay_rejects_nested_start_before_opening_or_consuming_source() {
    use crate::local_primitives::prepared_relational::batch_input::{Execution, Input};
    const ROWS: usize = 24_581;
    let outer = numeric_fixture(13, 13, false);
    let inner = numeric_fixture(ROWS, 8_192, false);
    let plan = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: outer.scan(&["n"], None),
        right: repeated_scan(&inner, &["n"]),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    let prepared = prepare_relational_with_schema(
        super::track_a_tests::with_parallelism(4, 128 << 20),
        |preparation| {
            for fixture in [&outer, &inner] {
                let source = LocalColumnarSource::admit(
                    &fixture.path(),
                    "parquet",
                    &preparation.shared_memory_pool(),
                    &preparation.cancellation_token(),
                )?;
                preparation.register_local_source(
                    DatasetUri::new(fixture.path().display().to_string())?,
                    source,
                )?;
            }
            Ok(plan)
        },
    )
    .unwrap();
    prepared
        .session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let input = Execution::new(&prepared, None)?;
            let metrics = Metrics {
                input: Some(&input),
                ..Metrics::default()
            };
            let outer_index = prepared
                .batch_sources
                .iter()
                .position(|source| !source.usage.requires_replay())
                .unwrap();
            let inner_index = 1 - outer_index;
            let mut outer_rows = 0;
            input.run(outer_index, context, &metrics, &mut |batch| {
                outer_rows += batch.len();
                let error = input
                    .run(inner_index, context, &metrics, &mut |_| {
                        panic!("nested producer delivered an original batch")
                    })
                    .unwrap_err();
                assert!(error.to_string().contains("nested input demand"));
                Ok(())
            })?;
            assert_eq!(outer_rows, 13);
            for _ in 0..2 {
                let mut delivered = 0;
                input.run(inner_index, context, &metrics, &mut |batch| {
                    delivered += batch.len();
                    Ok(())
                })?;
                assert_eq!(delivered, ROWS);
            }
            let report = input.completed(context, &metrics)?;
            assert_eq!(report.columnar_rows_decoded, (ROWS + 13) as u64);
            assert_eq!(report.parallel_range_tasks, 4);
            assert_eq!(report.replay_passes, 1);
            assert_eq!(report.replay_rows, ROWS as u64);
            Ok(())
        })
        .unwrap();
}

#[test]
fn ordered_replay_declines_concurrent_capture_under_pressure() {
    let rows = 16_384;
    let fixture = numeric_fixture(rows, 4_096, false);
    let plan = repeated_scan(&fixture, &["n", "value"]);
    let prepared =
        fixture.prepare_with_policy(&plan, super::track_a_tests::with_parallelism(4, 2 << 20));
    let mut delivered = 0;
    let report = prepared
        .for_each_batch(&CancellationToken::default(), |batch, _| {
            delivered += batch.len();
            Ok(())
        })
        .unwrap();
    let input = report.input.unwrap();
    assert_eq!(delivered, 2 * rows);
    assert_eq!(input.parallel_range_tasks, 0);
    assert_eq!(input.parallel_range_declined_sources, 1);
    assert_eq!((input.replay_passes, input.replay_rows), (1, rows as u64));
    assert_eq!(input.columnar_rows_decoded, rows as u64);
    assert!(report.native_io_certificate.is_certified());
}

#[test]
fn ordered_replay_keeps_predicates_and_offsets_local_to_each_consumer() {
    const ROWS: usize = 24_576;
    let fixture = numeric_fixture(ROWS, 4_096, true);
    let plan = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: VortexRelationalPlan::Limit(Box::new(
            crate::relational_query::VortexRelationalLimit {
                input: fixture.scan(&["n"], None),
                offset: 4_095,
                count: 3,
            },
        )),
        right: fixture.scan(&["n"], Some(equal("n", 391_045))),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    let expected = [4_095, 4096, 4097, 23_008]
        .into_iter()
        .map(|n| json!({"n":n*17-91}))
        .collect::<Vec<_>>();
    for workers in [1, 4] {
        let prepared = fixture.prepare_with_policy(
            &plan,
            super::track_a_tests::with_parallelism(workers, 64 << 20),
        );
        let collected = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&collected), expected);
        let input = collected.execution.input.as_ref().unwrap();
        assert_eq!(input.columnar_rows_decoded, ROWS as u64);
        assert_eq!(input.parallel_range_tasks, if workers == 1 { 0 } else { 6 });
        assert_eq!((input.replay_passes, input.replay_rows), (1, ROWS as u64));
    }
}

#[test]
fn ordered_replay_preserves_rows_coverage_and_reader_limits() {
    const ROWS: usize = 24_581;
    let fixture = numeric_fixture(ROWS, 8_192, false);
    let plan = repeated_scan(&fixture, &["n", "value"]);
    let prepare = |workers| {
        fixture.prepare_with_policy(
            &plan,
            super::track_a_tests::with_parallelism(workers, 128 << 20),
        )
    };
    let serial = prepare(1)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = json_rows(&serial);
    assert_eq!(expected.len(), ROWS * 2);
    assert_eq!(expected[..ROWS], expected[ROWS..]);
    assert_eq!(expected[3], json!({"n": -40, "value": null}));
    assert_eq!(
        serial
            .execution
            .input
            .as_ref()
            .unwrap()
            .parallel_range_tasks,
        0
    );

    for throttled in [false, true] {
        let prepared = prepare(4);
        let pool = prepared.session.shared_compute_pool(4).unwrap().unwrap();
        let _limit = throttled.then(|| pool.scope_active_worker_limit(1));
        let initial = prepared.snapshot().memory.reserved_bytes;
        for warm in [false, true] {
            let collected = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let input = collected.execution.input.as_ref().unwrap();
            assert_eq!(
                (input.replay_sources, input.replay_passes, input.replay_rows),
                (1, 1, ROWS as u64)
            );
            assert_eq!(input.parallel_range_tasks, 4);
            assert_eq!(input.parallel_range_workers, if throttled { 2 } else { 4 });
            assert_eq!(input.persistent_aggregate_states, 0);
            assert_eq!(
                input.columnar_rows_decoded,
                if warm { 0 } else { ROWS as u64 }
            );
            assert_eq!(
                input.columnar_native_coverage_field_rows,
                if warm { (ROWS * 2) as u64 } else { 0 }
            );
            assert_eq!(input.columnar_data_read_bytes == 0, warm);
            assert_eq!(input.replay_rows_detached, 5);
            assert!(input.replay_buffer_bytes_copied < 128);
            assert!(input.output_ownership_detached && input.end_of_input_observed);
            assert!(collected.execution.native_io_certificate.is_certified());
            assert_eq!(json_rows(&collected), expected);
        }
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

#[test]
fn replay_shares_whole_cold_and_warm_batches_but_compacts_short_tails() {
    const ROWS: usize = 16_389;
    let fixture = numeric_fixture(ROWS, 8_192, false);
    let prepared = fixture.prepare(&repeated_scan(&fixture, &["n", "value"]));
    let initial = prepared.snapshot().memory.reserved_bytes;
    let expected = (0..ROWS).map(|n| json!({
        "n":i64::try_from(n).unwrap()*17-91,
        "value":(n%11!=3).then_some(if n%7==0 {-0.0} else {f64::from(u32::try_from(n).unwrap())/8.0}),
    })).collect::<Vec<_>>();
    for warm in [false, true] {
        let collected = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let rows = json_rows(&collected);
        assert_eq!(rows.len(), 2 * ROWS);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row, &expected[i % ROWS], "row {i}");
        }
        let input = collected.execution.input.as_ref().unwrap();
        assert_eq!(
            (input.replay_sources, input.replay_passes, input.replay_rows),
            (1, 1, ROWS as u64)
        );
        assert!(input.end_of_input_observed && input.output_ownership_detached);
        assert!(collected.execution.native_io_certificate.is_certified());
        let covered = if warm { ROWS as u64 } else { 0 };
        assert_eq!(input.columnar_native_coverage_field_rows, 2 * covered);
        assert_eq!(input.columnar_rows_decoded, ROWS as u64 - covered);
        assert_eq!(input.columnar_data_read_bytes == 0, warm);
        assert_eq!(input.replay_rows_detached, 5);
        assert!(input.replay_buffer_bytes_copied < 128);
    }
    prepared
        .session
        .shared_memory_pool()
        .reclaim_optional_memory();
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn replay_partial_coverage_cannot_use_the_new_column_as_a_capacity_bound() {
    for (workers, rows, group_rows) in [(1, 8_192, 8_192), (4, 32_768, 8_192)] {
        let fixture = numeric_fixture(rows, group_rows, false);
        let alloc = || super::track_a_tests::with_parallelism(workers, 128 << 20);
        let session = ResidentVortexSession::new(
            alloc().resource_envelope.memory_budget_bytes,
            alloc().max_parallelism,
        )
        .unwrap();
        let pool = session.shared_memory_pool();
        let initial = pool.snapshot().reserved_bytes;
        for names in [&["n"][..], &["n", "value"][..]] {
            let prepared = prepare_relational_with_schema_in_session(alloc(), &session, |p| {
                let source = LocalColumnarSource::admit(
                    &fixture.path(),
                    "parquet",
                    &p.shared_memory_pool(),
                    &p.cancellation_token(),
                )?;
                p.register_local_source(
                    DatasetUri::new(fixture.path().display().to_string())?,
                    source,
                )?;
                Ok(repeated_scan(&fixture, names))
            })
            .unwrap();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let input = result.execution.input.as_ref().unwrap();
            assert_eq!(input.parallel_range_tasks, if workers == 1 { 0 } else { 4 });
            assert_eq!(input.columnar_rows_decoded, rows as u64);
            assert_eq!(input.replay_rows, rows as u64);
            if names.len() == 1 {
                assert_eq!(input.replay_rows_detached, 0);
            } else {
                assert_eq!(input.columnar_native_coverage_field_rows, rows as u64);
                assert_eq!(input.replay_rows_detached, rows as u64);
                assert!(input.replay_buffer_bytes_copied >= rows as u64 * 16);
                let result_rows = json_rows(&result);
                assert_eq!(result_rows.len(), 2 * rows);
                assert_eq!(result_rows[rows + 3], json!({"n":-40,"value":null}));
                assert_eq!(result_rows[rows + 4], json!({"n":-23,"value":0.5}));
            }
        }
        pool.reclaim_optional_memory();
        assert_eq!(pool.snapshot().reserved_bytes, initial);
    }
}

#[test]
fn replay_shares_preserved_decimals_and_dates_without_changing_nulls() {
    use arrow_array::{Date32Array, Decimal128Array};
    const ROWS: usize = 8_192;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("amount", DataType::Decimal128(12, 2), true),
            Field::new("day", DataType::Date32, false),
        ])),
        vec![
            Arc::new(
                Decimal128Array::from_iter(
                    (0..ROWS).map(|i| (i % 13 != 0).then_some(i128::try_from(i).unwrap() - 123)),
                )
                .with_precision_and_scale(12, 2)
                .unwrap(),
            ),
            Arc::new(Date32Array::from_iter_values(-4096..4096)),
        ],
    )
    .unwrap();
    let fixture = ParquetFixture::with_properties(
        batch,
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .build(),
    );
    let repeated = fixture.prepare(&repeated_scan(&fixture, &[]));
    let initial = repeated.snapshot().memory.reserved_bytes;
    let simple = fixture.prepare(&fixture.scan(&[], None));
    let expected = json_rows(&simple.collect_jsonl(&CancellationToken::default()).unwrap());
    assert_eq!(expected.len(), ROWS);
    assert!(expected[0]["amount"].is_null());
    assert!(!expected[1]["amount"].is_null());
    let collected = repeated
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let rows = json_rows(&collected);
    assert_eq!(rows.len(), 2 * ROWS);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row, &expected[i % ROWS], "row {i}");
    }
    let input = collected.execution.input.as_ref().unwrap();
    assert_eq!((input.replay_passes, input.replay_rows), (1, ROWS as u64));
    assert_eq!(
        (input.replay_rows_detached, input.replay_buffer_bytes_copied),
        (0, 0)
    );
    drop(collected);
    repeated
        .session
        .shared_memory_pool()
        .reclaim_optional_memory();
    assert_eq!(repeated.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn replay_transfer_requires_one_handle_and_retains_credit_on_the_last_slice() {
    let fixture = numeric_fixture(8192, 8192, false);
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    let (child, witness) = session
        .with_native_execution_context(&token, |context| {
            let local = LocalColumnarSource::admit(&fixture.path(), "parquet", &memory, &token)?;
            let demand = shardloom_plan::SourceDemand {
                projection: ProjectionRequest::Columns(vec![ColumnRef::new("n")?]),
                ..shardloom_plan::SourceDemand::default()
            };
            let prepared = local.prepare(&demand, &session, &token)?;
            let mut reader = prepared.open(context)?;
            let source = reader.next_native(&session, context)?.unwrap();
            let other = source.clone();
            assert!(source.replay_capacity().is_none());
            assert!(other.into_replay_array().is_err());
            assert!(source.replay_capacity().is_some());
            let witness = source.batch_release_witness()?;
            let address = source.batch_array(context)?.slots()[1]
                .as_ref()
                .unwrap()
                .buffers()[0]
                .as_slice()
                .as_ptr();
            let replay = source.into_replay_array()?;
            assert!(reader.next_native(&session, context)?.is_none());
            let field = replay.slots()[1].as_ref().unwrap();
            assert_eq!(address, field.buffers()[0].as_slice().as_ptr());
            let child = field.buffers()[0].slice(8..16);
            Ok((child, witness))
        })
        .unwrap();
    drop((fixture, session));
    assert!(witness.upgrade().is_some());
    assert_eq!(
        i64::from_ne_bytes(child.as_slice().try_into().unwrap()),
        -74
    );
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(child);
    assert!(witness.upgrade().is_none());
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn parquet_reader_transfer_child_outlives_reader_source_and_session() {
    let fixture = numeric_fixture(128, 128, false);
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let cancellation = CancellationToken::default();
    let (child, witness, retained_bytes) = session
        .with_native_execution_context(&cancellation, |context| {
            let local =
                LocalColumnarSource::admit(&fixture.path(), "parquet", &memory, &cancellation)?;
            let demand = shardloom_plan::SourceDemand {
                projection: ProjectionRequest::Columns(vec![ColumnRef::new("n")?]),
                ..shardloom_plan::SourceDemand::default()
            };
            let prepared = local.prepare(&demand, &session, &cancellation)?;
            let mut reader = prepared.open(context)?;
            let source = reader.next_native(&session, context)?.unwrap();
            assert_eq!(source.intake_columnar_buffer_bytes_transferred(), 128 * 8);
            assert_eq!(source.intake_columnar_buffer_regions_transferred(), 1);
            assert_eq!(source.intake_columnar_buffer_bytes_copied(), 0);
            let witness = source.batch_release_witness()?;
            let metadata = witness.upgrade().unwrap().bytes();
            let retained_bytes = source.intake_columnar_allocation_bytes_transferred() + metadata;
            let field = source.batch_array(context)?.slots()[1]
                .as_ref()
                .unwrap()
                .clone();
            let child = field.buffers()[0].slice(8..24);
            drop((source, field));
            assert!(reader.next_native(&session, context)?.is_none());
            assert_eq!(reader.report()?.rows_decoded, 128);
            drop((reader, prepared, local));
            // The execution still holds generation-validation metadata until
            // its final drain. The exact payload/structural balance is checked
            // after that context ends below.
            assert!(memory.snapshot().reserved_bytes >= retained_bytes);
            Ok((child, witness, retained_bytes))
        })
        .unwrap();
    drop((session, fixture));
    assert!(witness.upgrade().is_some());
    // The retained native backing also owns its original intake metadata;
    // delivery metadata is a separate credit and cannot erase that owner.
    let held_bytes = memory.snapshot().reserved_bytes;
    assert!(held_bytes >= retained_bytes);
    assert_eq!(
        i64::from_ne_bytes(child.as_slice()[..8].try_into().unwrap()),
        -74
    );
    let clone = child.clone();
    drop(child);
    assert_eq!(memory.snapshot().reserved_bytes, held_bytes);
    std::thread::spawn(move || drop(clone)).join().unwrap();
    assert!(witness.upgrade().is_none());
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn parquet_query_transfer_failure_paths_release_every_owner_and_allow_fresh_retry() {
    for (n, replay, workers) in [(128, false, 1), (8_192, true, 1), (16_384, true, 4)] {
        for failure in ["cancel", "consumer", "pressure", "generation"] {
            let fixture = numeric_fixture(n, n.min(8192), false);
            let plan = if replay {
                repeated_scan(&fixture, &["n"])
            } else {
                fixture.scan(&["n"], None)
            };
            let prepare = || {
                fixture.prepare_with_policy(
                    &plan,
                    super::track_a_tests::with_parallelism(workers, 128 << 20),
                )
            };
            let prepared = prepare();
            let initial = prepared.snapshot().memory;
            let token = CancellationToken::default();
            let mut calls = 0;
            let error = prepared
                .for_each_batch(&token, |_, context| {
                    calls += 1;
                    match failure {
                        "cancel" => token.cancel(),
                        "consumer" => return Err(failed("reader transfer consumer sentinel")),
                        "pressure" if calls == 1 => {
                            // A worker can release its scratch space between a snapshot
                            // and a reservation. The live batch itself must still be
                            // charged, so the full grant cannot fit alongside it.
                            let memory = context.memory();
                            let _denied = memory.reserve(memory.snapshot().limit_bytes)?;
                        }
                        "generation" if calls == 1 => {
                            let replacement = fixture.0.join("new-generation.parquet");
                            fs::copy(fixture.path(), &replacement).unwrap();
                            fs::rename(replacement, fixture.path()).unwrap();
                        }
                        _ => {}
                    }
                    Ok(())
                })
                .err()
                .unwrap_or_else(|| {
                    panic!(
                        "{failure} produced a completion certificate with {n} rows, \
                         replay={replay}, workers={workers}, calls={calls}"
                    )
                });
            assert!(calls > 0);
            if failure == "consumer" {
                assert!(error.to_string().contains("consumer sentinel"));
            }
            if failure == "cancel" {
                assert!(error.to_string().contains("cancelled"));
            }
            if failure == "pressure" {
                assert!(error.to_string().contains("memory reservation denied"));
                assert!(
                    prepared.snapshot().memory.denied_reservations > initial.denied_reservations
                );
            }
            assert_eq!(prepared.snapshot().completed_executions, 0);
            assert_eq!(
                prepared.snapshot().memory.reserved_bytes,
                initial.reserved_bytes
            );
            if failure == "generation" {
                assert!(
                    prepared
                        .collect_jsonl(&CancellationToken::default())
                        .is_err()
                );
            }
            let fresh = prepare();
            let result = fresh.collect_jsonl(&CancellationToken::default()).unwrap();
            assert_eq!(
                json_rows(&result),
                (0..n)
                    .cycle()
                    .take(if replay { 2 * n } else { n })
                    .map(|n| json!({"n":i64::try_from(n).unwrap()*17-91}))
                    .collect::<Vec<_>>()
            );
            let input = result.execution.input.as_ref().unwrap();
            assert!(input.intake_columnar_buffer_bytes_transferred > 0);
            assert_eq!(input.parallel_range_tasks, if workers == 1 { 0 } else { 2 });
            assert_eq!(input.replay_passes, u64::from(replay));
            assert_eq!(input.replay_rows_detached, 0);
            drop(result);
            assert_eq!(
                prepared.snapshot().memory.reserved_bytes,
                initial.reserved_bytes
            );
        }
    }
}

#[test]
fn public_arrow_query_producer_cannot_claim_private_reader_transfer() {
    let uri = DatasetUri::new("memory://parquet/private-reader-label").unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let prepared = prepare_relational_with_schema(policy(), |schemas| {
        schemas.register_arrow_batch_source(
            uri.clone(),
            Arc::clone(&schema),
            &CancellationToken::default(),
        )?;
        Ok(VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: uri,
            projection: ProjectionRequest::All,
            predicate: None,
        }))
    })
    .unwrap();
    let mut calls = 0;
    let mut input = || {
        calls += 1;
        Ok((calls == 1).then(|| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from_iter_values(0..128))],
            )
            .unwrap()
        }))
    };
    let result = prepared
        .with_arrow_batch_input(&mut input)
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        (0..128).map(|n| json!({"n":n})).collect::<Vec<_>>()
    );
    assert_eq!(calls, 2);
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(input.intake_columnar_buffer_bytes_copied, 128 * 8);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(
            &input.intake_columnar_copy_reasons.evidence_json()
        )
        .unwrap(),
        serde_json::json!({"policy_requires_copy": {"regions": 1, "visible_bytes": 128 * 8}})
    );
    assert_eq!(input.intake_columnar_buffer_bytes_transferred, 0);
    assert_eq!(input.intake_columnar_buffer_regions_transferred, 0);
    assert_eq!(input.intake_columnar_allocation_bytes_transferred, 0);
    assert!(input.end_of_input_observed && input.output_ownership_detached);
}

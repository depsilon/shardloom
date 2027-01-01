use super::*;
#[cfg(feature = "output-window-observation")]
use crate::output_window_observation as observation;
use crate::{
    VortexLocalPrimitiveExecutionPolicy,
    local_primitives::prepared_relational::prepare_relational_with_schema_in_session,
    relational_query::{
        VortexRelationalLimit, VortexRelationalPlan, VortexRelationalProject, VortexRelationalScan,
    },
    resident_memory_source::ResidentMemorySource,
    resident_session::ResidentVortexSession,
};
use arrow_array::{cast::AsArray as _, types::Int64Type};
use shardloom_core::{
    ColumnRef, DatasetUri, ExecutionResourceOrigin, ExecutionResources, ExprId, Expression,
    ExpressionKind,
};
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_plan::ProjectionRequest;
use std::cell::RefCell;

fn prepared(
    rows: usize,
    transform: impl FnOnce(VortexRelationalPlan) -> VortexRelationalPlan,
) -> (PreparedVortexRelational, ResidentVortexSession) {
    let bytes = 64 << 20;
    let session = ResidentVortexSession::new(bytes, 1).unwrap();
    let source = ResidentMemorySource::from_int64_range(&session, "n", -3, 2, rows).unwrap();
    let prepared = prepare_source(&session, source, transform);
    (prepared, session)
}

fn prepare_source(
    session: &ResidentVortexSession,
    source: ResidentMemorySource,
    transform: impl FnOnce(VortexRelationalPlan) -> VortexRelationalPlan,
) -> PreparedVortexRelational {
    let bytes = session.memory().snapshot().limit_bytes;
    let uri = DatasetUri::new("memory://credit-window").unwrap();
    let policy = VortexLocalPrimitiveExecutionPolicy::from_resources(
        ExecutionResources::from_bytes(bytes, 1, ExecutionResourceOrigin::Context).unwrap(),
    )
    .unwrap();
    prepare_relational_with_schema_in_session(policy, session, |schemas| {
        schemas.register_memory_source(uri.clone(), |_| Ok(source))?;
        Ok(transform(VortexRelationalPlan::Scan(
            VortexRelationalScan {
                source_uri: uri,
                projection: ProjectionRequest::All,
                predicate: None,
            },
        )))
    })
    .unwrap()
}

#[test]
fn credit_window_keeps_producer_effects_across_residency_and_session_transfer() {
    use crate::resident_memory_source::MemoryBatchSourceBuilder;
    use arrow_array::{Int64Array, RecordBatch};

    let token = CancellationToken::default();
    let origin = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let other = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let mut builder = MemoryBatchSourceBuilder::new(&origin, token.clone())
        .unwrap()
        .one_shot();
    let values = Int64Array::from_iter_values(0..4_097);
    builder
        .push_arrow(
            RecordBatch::try_from_iter([(
                "n",
                std::sync::Arc::new(values) as arrow_array::ArrayRef,
            )])
            .unwrap(),
        )
        .unwrap();
    let source = builder.finish().unwrap();
    for session in [&origin, &other] {
        let prepared = prepare_source(
            session,
            source.in_session(session, &token).unwrap(),
            |scan| scan,
        );
        let mut rows = 0;
        let result = prepared
            .for_each_arrow_batch_with_output_window(
                &token,
                || OutputConsumer::TEST_FIFO,
                |window| {
                    assert!(window.is_none());
                    Ok(())
                },
                |batch| {
                    for &value in batch.column(0).as_primitive::<Int64Type>().values() {
                        assert_eq!(value, rows);
                        rows += 1;
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(rows, 4_097);
        assert!(result.execution.native_io_certificate.is_certified());
    }
    drop(source);
    for session in [&origin, &other] {
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

#[test]
fn credit_window_requires_the_actual_transport_capacity_on_the_same_scan() {
    let (prepared, session) = prepared(4_097, |scan| scan);
    let before = session.memory().snapshot().reserved_bytes;
    let batch = BATCH_BYTES as u64;
    let window = WINDOW_BYTES as u64;
    for (capacity, batch_bytes, window_bytes, admitted) in [
        (1, batch, window, false),
        (2, batch - 1, window, false),
        (2, batch, window - 1, false),
        (2, batch, window, true),
    ] {
        let consumer = OutputConsumer::Fifo {
            capacity,
            batch_bytes,
            window_bytes,
            variable_batches: false,
        };
        assert_eq!(
            prepared.output_credit_window(consumer).unwrap().is_some(),
            admitted
        );
        assert_eq!(session.memory().snapshot().reserved_bytes, before);
    }
    assert_eq!(prepared.snapshot().completed_executions, 0);
}

fn project(input: VortexRelationalPlan, fields: usize) -> VortexRelationalPlan {
    VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input,
        expressions: (0..fields)
            .map(|index| {
                (
                    format!("n{index}"),
                    Expression::new(
                        ExprId::new("credit-column").unwrap(),
                        ExpressionKind::Column(ColumnRef::new("n").unwrap()),
                    ),
                )
            })
            .collect(),
    }))
}

#[test]
fn credit_window_requires_fifo_unique_acknowledgments_before_more_production() {
    let pool = LiveMemoryPool::new(4096).unwrap();
    let mut window = OutputCreditWindow::new(3 * BATCH_ROWS, &pool).unwrap();
    assert_eq!(window.enqueue(BATCH_ROWS, 100).unwrap(), 0);
    assert!(!window.requires_acknowledgment());
    assert_eq!(window.enqueue(BATCH_ROWS, 200).unwrap(), 1);
    assert!(window.requires_acknowledgment());
    assert!(window.enqueue(BATCH_ROWS, 300).is_err());
    assert!(window.acknowledge(1).is_err());
    assert_eq!(window.oldest_ordinal(), Some(0));
    window.acknowledge(0).unwrap();
    assert!(window.acknowledge(0).is_err());
    assert_eq!(window.oldest_ordinal(), Some(1));
    assert_eq!(window.enqueue(BATCH_ROWS, 300).unwrap(), 2);
    window.acknowledge(1).unwrap();
    assert!(window.requires_acknowledgment());
    assert!(window.finish().is_err());
    window.acknowledge(2).unwrap();
    window.finish().unwrap();
    assert!(window.acknowledge(2).is_err());
    drop(window);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn credit_window_enforces_exact_inclusive_byte_bounds_without_losing_state() {
    let pool = LiveMemoryPool::new(4096).unwrap();
    let mut window = OutputCreditWindow::new(3 * BATCH_ROWS, &pool).unwrap();
    assert!(window.enqueue(BATCH_ROWS, BATCH_BYTES + 1).is_err());
    assert_eq!(window.enqueue(BATCH_ROWS, BATCH_BYTES).unwrap(), 0);
    assert!(window.enqueue(BATCH_ROWS, usize::MAX).is_err());
    assert_eq!(window.enqueue(BATCH_ROWS, BATCH_BYTES).unwrap(), 1);
    assert_eq!(window.bytes, WINDOW_BYTES);
    assert!(window.enqueue(BATCH_ROWS, 0).is_err());
    window.acknowledge(0).unwrap();
    assert_eq!(window.enqueue(BATCH_ROWS, BATCH_BYTES).unwrap(), 2);
    window.acknowledge(1).unwrap();
    window.acknowledge(2).unwrap();
    window.finish().unwrap();
}

#[test]
fn credit_window_checks_empty_partial_final_and_maximum_partitions() {
    let pool = LiveMemoryPool::new(4096).unwrap();
    for rows in [0, 1, 17, 2048, 2049, 65_536] {
        let mut window = OutputCreditWindow::new(rows, &pool).unwrap();
        assert!(window.finish().is_err());
        let mut remaining = rows;
        for ordinal in 0..rows.div_ceil(BATCH_ROWS).max(1) {
            let batch_rows = remaining.min(BATCH_ROWS);
            assert!(window.enqueue(batch_rows + 1, 8).is_err());
            assert_eq!(window.enqueue(batch_rows, 8).unwrap(), ordinal);
            assert!(window.finish().is_err());
            window.acknowledge(ordinal).unwrap();
            remaining -= batch_rows;
        }
        window.finish().unwrap();
        assert!(window.enqueue(0, 0).is_err());
        drop(window);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn credit_window_reserves_metadata_before_construction_and_never_credits_payload() {
    assert!(OutputCreditWindow::new(17, &LiveMemoryPool::new(1023).unwrap()).is_err());
    assert!(std::mem::size_of::<OutputCreditWindow>() <= usize::try_from(METADATA_BYTES).unwrap());
    let pool = LiveMemoryPool::new(4096).unwrap();
    let payload = pool.reserve(2048).unwrap();
    let mut window = OutputCreditWindow::new(17, &pool).unwrap();
    assert_eq!(pool.snapshot().reserved_bytes, 3072);
    window.enqueue(17, 2048).unwrap();
    window.acknowledge(0).unwrap();
    window.finish().unwrap();
    assert_eq!(pool.snapshot().reserved_bytes, 3072);
    drop(window);
    assert_eq!(pool.snapshot().reserved_bytes, 2048);
    drop(payload);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn credit_window_physical_partition_checks_rows_bytes_and_completion_separately() {
    let pool = LiveMemoryPool::new(4096).unwrap();
    let mut window = OutputCreditWindow::admitted(
        BATCH_ROWS + 1,
        Partition::Physical,
        pool.reserve(METADATA_BYTES).unwrap(),
    );
    let completion = window.completion();
    assert!(window.enqueue(0, 0).is_err());
    assert!(window.enqueue(BATCH_ROWS + 1, 1).is_err());
    assert!(window.enqueue(100, BATCH_BYTES + 1).is_err());
    assert_eq!(window.enqueue(1, BATCH_BYTES).unwrap(), 0);
    assert!(window.enqueue(usize::MAX, 0).is_err());
    assert_eq!(window.enqueue(99, BATCH_BYTES).unwrap(), 1);
    assert!(window.acknowledge(1).is_err());
    window.acknowledge(0).unwrap();
    assert!(window.enqueue(0, 1).is_err());
    assert!(window.enqueue(BATCH_ROWS - 98, 1).is_err());
    assert!(window.finish().is_err());
    assert_eq!(window.enqueue(BATCH_ROWS - 99, 1).unwrap(), 2);
    window.acknowledge(1).unwrap();
    assert!(completion.verify(BATCH_ROWS as u64 + 1, 3).is_err());
    window.acknowledge(2).unwrap();
    assert!(window.enqueue(0, 0).is_err());
    window.finish().unwrap();
    assert!(completion.verify(BATCH_ROWS as u64, 3).is_err());
    assert!(completion.verify(BATCH_ROWS as u64 + 1, 2).is_err());
    completion.verify(BATCH_ROWS as u64 + 1, 3).unwrap();
    drop(window);
    assert_eq!(pool.snapshot().reserved_bytes, METADATA_BYTES);
    drop(completion);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn credit_window_requires_completion_before_certifying_even_when_consumer_returns_success() {
    let (prepared, session) = prepared(17, std::convert::identity);
    let pool = session.shared_memory_pool();
    let baseline = pool.snapshot().reserved_bytes;
    let ledger = RefCell::new(None::<OutputCreditWindow>);
    let error = prepared
        .for_each_arrow_batch_with_output_window(
            &CancellationToken::default(),
            || OutputConsumer::TEST_FIFO,
            |window| {
                *ledger.borrow_mut() = window;
                Ok(())
            },
            |batch| {
                let mut window = ledger.borrow_mut().take().unwrap();
                window.enqueue(batch.num_rows(), batch.get_array_memory_size())?;
                // Dropping the producer without acknowledgment cannot certify the session.
                Ok(())
            },
        )
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("final acknowledgment"),
        "{error}"
    );
    assert_eq!(session.snapshot().completed_executions, 0);
    assert_eq!(pool.snapshot().reserved_bytes, baseline);
    prepared
        .for_each_arrow_batch(&CancellationToken::default(), |_| Ok(()))
        .unwrap();
    assert_eq!(session.snapshot().completed_executions, 1);
}

#[test]
fn credit_window_admission_uses_actual_row_and_field_boundaries() {
    for rows in [0, 17, 65_536, 65_537] {
        let (prepared, session) = prepared(rows, std::convert::identity);
        let pool = session.shared_memory_pool();
        let baseline = pool.snapshot().reserved_bytes;
        assert!(
            prepared
                .output_credit_window(OutputConsumer::Direct)
                .unwrap()
                .is_none()
        );
        assert_eq!(pool.snapshot().reserved_bytes, baseline);
        let admission = prepared
            .output_credit_window(OutputConsumer::TEST_FIFO)
            .unwrap();
        assert_eq!(admission.is_some(), rows <= 65_536);
        if let Some(window) = &admission {
            assert_eq!(window.expected_rows(), rows);
            assert_eq!(window.metadata_bytes(), METADATA_BYTES);
            assert_eq!(pool.snapshot().reserved_bytes, baseline + METADATA_BYTES);
        }
        drop(admission);
        assert_eq!(pool.snapshot().reserved_bytes, baseline);
        drop((prepared, session));
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
    for fields in [1, 64, 65] {
        for flat in [false, true] {
            let (prepared, session) = prepared(17, |scan| {
                let projection = project(scan, fields);
                if flat {
                    projection.compact_streaming()
                } else {
                    projection
                }
            });
            let pool = session.shared_memory_pool();
            assert_eq!(
                prepared
                    .output_credit_window(OutputConsumer::TEST_FIFO)
                    .unwrap()
                    .is_some(),
                fields <= 64
            );
            drop((prepared, session));
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn credit_window_flat_projection_preserves_exact_partitions_and_owned_values() {
    let (prepared, session) = prepared(2 * BATCH_ROWS + 1, |scan| {
        project(scan, 2).compact_streaming()
    });
    let pool = session.shared_memory_pool();
    let ledger = RefCell::new(None::<OutputCreditWindow>);
    let mut values = Vec::new();
    let mut partitions = Vec::new();
    let completed = prepared
        .for_each_arrow_batch_with_output_window(
            &CancellationToken::default(),
            || OutputConsumer::TEST_FIFO,
            |window| {
                *ledger.borrow_mut() = Some(window.expect("equivalent projection admitted"));
                Ok(())
            },
            |batch| {
                let mut ledger = ledger.borrow_mut();
                let window = ledger.as_mut().unwrap();
                let ordinal = window.enqueue(batch.num_rows(), batch.get_array_memory_size())?;
                assert_eq!(batch.column(0), batch.column(1));
                values.extend_from_slice(batch.column(0).as_primitive::<Int64Type>().values());
                partitions.push(batch.num_rows());
                window.acknowledge(ordinal)
            },
        )
        .unwrap();
    ledger.borrow().as_ref().unwrap().finish().unwrap();
    assert_eq!(partitions, [BATCH_ROWS, BATCH_ROWS, 1]);
    assert_eq!(
        values,
        (0..=(2 * BATCH_ROWS))
            .map(|n| -3 + 2 * i64::try_from(n).unwrap())
            .collect::<Vec<_>>()
    );
    assert!(completed.execution.native_io_certificate.is_certified());
    drop((ledger, completed, prepared, session));
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn credit_window_rejects_operator_and_dynamic_roots_without_running_them() {
    let (limited, _) = prepared(17, |scan| {
        VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
            input: scan,
            offset: 0,
            count: 17,
        }))
    });
    assert!(
        limited
            .output_credit_window(OutputConsumer::TEST_FIFO)
            .unwrap()
            .is_none()
    );
    let (nested, _) = prepared(17, |scan| {
        VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
            input: project(scan, 1),
            expressions: vec![(
                "outer".into(),
                Expression::new(
                    ExprId::new("outer-column").unwrap(),
                    ExpressionKind::Column(ColumnRef::new("n0").unwrap()),
                ),
            )],
        }))
    });
    assert!(
        nested
            .output_credit_window(OutputConsumer::TEST_FIFO)
            .unwrap()
            .is_none()
    );
    let (mut dynamic, _) = prepared(17, std::convert::identity);
    dynamic.root = PreparedRoot::Dynamic(Box::new(|_| {
        panic!("admission must not lower dynamic input")
    }));
    assert!(
        dynamic
            .output_credit_window(OutputConsumer::TEST_FIFO)
            .unwrap()
            .is_none()
    );
}

#[test]
fn credit_window_metadata_pressure_is_explicit_and_retryable() {
    let (prepared, session) = prepared(17, std::convert::identity);
    let pool = session.shared_memory_pool();
    let baseline = pool.snapshot().reserved_bytes;
    let occupied = pool
        .reserve(pool.snapshot().limit_bytes - baseline - 1023)
        .unwrap();
    assert!(
        prepared
            .output_credit_window(OutputConsumer::TEST_FIFO)
            .is_err()
    );
    assert_eq!(pool.snapshot().reserved_bytes, baseline + occupied.bytes());
    assert_eq!(session.snapshot().completed_executions, 0);
    drop(occupied);
    let admitted = prepared
        .output_credit_window(OutputConsumer::TEST_FIFO)
        .unwrap()
        .unwrap();
    drop(admitted);
    assert_eq!(pool.snapshot().reserved_bytes, baseline);
}

#[test]
fn credit_window_initialization_is_inside_native_clock_and_arrow_owners_outlive_credits() {
    let (prepared, session) = prepared(17, std::convert::identity);
    let pool = session.shared_memory_pool();
    let ledger = RefCell::new(None::<OutputCreditWindow>);
    #[cfg(feature = "output-window-observation")]
    let capture = observation::Capture::begin_window(true, true).unwrap();
    let mut retained = None;
    let completed = prepared
        .for_each_arrow_batch_with_output_window(
            &CancellationToken::default(),
            || OutputConsumer::TEST_FIFO,
            |window| {
                let window = window.unwrap();
                #[cfg(feature = "output-window-observation")]
                observation::window_policy(Some(window.expected_rows()), window.metadata_bytes());
                *ledger.borrow_mut() = Some(window);
                Ok(())
            },
            |batch| {
                let mut ledger = ledger.borrow_mut();
                let window = ledger.as_mut().unwrap();
                let bytes = batch.get_array_memory_size();
                #[cfg(feature = "output-window-observation")]
                observation::converted(batch.num_rows(), bytes);
                let ordinal = window.enqueue(batch.num_rows(), bytes)?;
                #[cfg(feature = "output-window-observation")]
                observation::sent();
                retained = Some(batch.slice(3, 4));
                window.acknowledge(ordinal)?;
                #[cfg(feature = "output-window-observation")]
                observation::acknowledged_ordinal(ordinal);
                window.finish()
            },
        )
        .unwrap();
    drop(ledger.into_inner());
    #[cfg(feature = "output-window-observation")]
    {
        observation::window_released();
        let report: serde_json::Value = serde_json::from_str(&capture.finish(true)).unwrap();
        assert_eq!(report["valid"], true);
        assert_eq!(report["window"]["metadata_reserved_bytes"], 1024);
        assert_eq!(report["window"]["metadata_final_bytes"], 0);
        assert_eq!(report["window"]["outstanding_batches"], 0);
    }
    assert!(completed.execution.native_io_certificate.is_certified());
    drop((completed, prepared, session));
    assert!(pool.snapshot().reserved_bytes > 0);
    assert_eq!(
        retained
            .as_ref()
            .unwrap()
            .column(0)
            .as_primitive::<Int64Type>()
            .values()
            .as_ref(),
        &[3, 5, 7, 9]
    );
    drop(retained);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn credit_window_initializer_failure_precedes_output_and_cleans_reservation() {
    let (prepared, session) = prepared(17, std::convert::identity);
    let pool = session.shared_memory_pool();
    let baseline = pool.snapshot().reserved_bytes;
    let error = prepared
        .for_each_arrow_batch_with_output_window(
            &CancellationToken::default(),
            || OutputConsumer::TEST_FIFO,
            |window| {
                assert_eq!(window.unwrap().metadata_bytes(), METADATA_BYTES);
                Err(failed("consumer admission refused"))
            },
            |_| panic!("output preceded admission"),
        )
        .err()
        .unwrap();
    assert!(error.to_string().contains("consumer admission refused"));
    assert_eq!(pool.snapshot().reserved_bytes, baseline);
    assert_eq!(session.snapshot().completed_executions, 0);
    assert!(
        prepared
            .for_each_arrow_batch(&CancellationToken::default(), |_| Ok(()))
            .is_ok()
    );
}

#[test]
fn credit_window_physical_delivery_tracks_waiting_demand_and_requires_the_final_drain() {
    let pool = LiveMemoryPool::new(4096).unwrap();
    let mut window = OutputCreditWindow::admitted(
        9 * BATCH_ROWS + 1,
        Partition::Physical,
        pool.reserve(METADATA_BYTES).unwrap(),
    );
    let completion = window.completion();
    window.enqueue(BATCH_ROWS, 100).unwrap();
    window.poll_previous(|| panic!("no predecessor")).unwrap();
    // Three immediate requests, one slow consumer, then four requests
    // already waiting. The interruption discards the earlier streak.
    for ordinal in 1..=8 {
        assert_eq!(window.enqueue(BATCH_ROWS, 100).unwrap(), ordinal);
        let mut polls = 0;
        let received = window
            .poll_previous(|| {
                polls += 1;
                Ok((ordinal != 4).then_some(ordinal - 1))
            })
            .unwrap();
        assert_eq!(received, (ordinal != 4).then_some(ordinal - 1));
        assert_eq!(polls, 1);
        if ordinal == 4 {
            assert!(window.requires_acknowledgment());
            assert_eq!(window.oldest_ordinal(), Some(3));
            window.acknowledge(3).unwrap();
        }
        assert_eq!(window.oldest_ordinal(), Some(ordinal));
        assert_eq!(window.requires_acknowledgment(), ordinal == 8);
        assert!(completion.verify(9 * BATCH_ROWS as u64 + 1, 10).is_err());
    }
    assert!(window.enqueue(1, 8).is_err());
    assert!(window.acknowledge(7).is_err());
    window.acknowledge(8).unwrap();
    assert_eq!(window.enqueue(1, 8).unwrap(), 9);
    window
        .poll_previous(|| panic!("single outstanding batch"))
        .unwrap();
    assert!(window.requires_acknowledgment());
    assert!(window.finish().is_err());
    window.acknowledge(9).unwrap();
    window.finish().unwrap();
    completion.verify(9 * BATCH_ROWS as u64 + 1, 10).unwrap();
    drop((window, completion));
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn credit_window_only_samples_unfinished_physical_pairs_and_preserves_errors() {
    let pool = LiveMemoryPool::new(4096).unwrap();
    for (partition, rows) in [
        (Partition::Native, 3 * BATCH_ROWS),
        (Partition::Physical, 2 * BATCH_ROWS),
    ] {
        let mut window =
            OutputCreditWindow::admitted(rows, partition, pool.reserve(METADATA_BYTES).unwrap());
        window.enqueue(BATCH_ROWS, 4).unwrap();
        window.enqueue(BATCH_ROWS, 8).unwrap();
        window.poll_previous(|| panic!("native or final")).unwrap();
        assert_eq!(window.oldest_ordinal(), Some(0));
    }
    let mut window = OutputCreditWindow::admitted(
        9 * BATCH_ROWS,
        Partition::Physical,
        pool.reserve(METADATA_BYTES).unwrap(),
    );
    window.enqueue(BATCH_ROWS, 4).unwrap();
    window.enqueue(BATCH_ROWS, 8).unwrap();
    assert!(window.poll_previous(|| Ok(Some(1))).is_err());
    assert_eq!(window.oldest_ordinal(), Some(0));
    let error = window
        .poll_previous(|| Err(failed("consumer closed")))
        .unwrap_err();
    assert!(error.to_string().contains("consumer closed"));
    assert_eq!(window.oldest_ordinal(), Some(0));
    assert_eq!(window.bytes, 12);
    drop(window);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

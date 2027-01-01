//! A held reader is eligible only when its physical directory proves completion.
use super::*;
use std::cell::RefCell;

const ROWS: usize = 5_157;

/// Run the real projected scan through completion, including every FIFO
/// acknowledgment. Both the sequential text and held message readers use it.
pub(super) fn verify_held_rows(prepared: &PreparedVortexRelational, rows: usize) {
    let ledger = RefCell::new(None::<OutputCreditWindow>);
    let mut next = 0;
    let result =
        prepared
            .for_each_arrow_batch_with_output_window(
                &CancellationToken::default(),
                || OutputConsumer::TEST_FIFO,
                |window| {
                    let admitted = window.expect("complete fixed-width delivery");
                    assert_eq!(admitted.expected_rows(), rows);
                    *ledger.borrow_mut() = Some(admitted);
                    Ok(())
                },
                |batch| {
                    let mut guard = ledger.borrow_mut();
                    let window = guard.as_mut().unwrap();
                    window.enqueue(batch.num_rows(), batch.get_array_memory_size())?;
                    let ids = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    assert!(ids.iter().eq(
                        (next..next + batch.num_rows()).map(|i| Some(i64::try_from(i).unwrap()))
                    ));
                    next += batch.num_rows();
                    while window.requires_acknowledgment() {
                        window.acknowledge(window.oldest_ordinal().unwrap())?;
                    }
                    Ok(())
                },
            )
            .unwrap();
    ledger.borrow().as_ref().unwrap().finish().unwrap();
    assert_eq!(next, rows);
    assert!(result.execution.native_io_certificate.is_certified());
}

fn held_input() -> ParquetFixture {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(
                0..i64::try_from(ROWS).unwrap(),
            )),
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                "a", ROWS,
            ))),
        ],
    )
    .unwrap();
    ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 1_031)
}

#[test]
fn credit_window_held_scan_references_survive_both_logical_credits() {
    let fixture = held_input();
    let prepared = fixture.prepare(&fixture.scan(&["n"], None));
    let pool = prepared.session.shared_memory_pool();
    let ledger = RefCell::new(None::<OutputCreditWindow>);
    let mut retained = None;
    let mut values = Vec::<i64>::new();
    let mut sizes = Vec::new();
    let completed = prepared
        .for_each_arrow_batch_with_output_window(
            &CancellationToken::default(),
            || OutputConsumer::TEST_FIFO,
            |window| {
                let window = window.expect("held complete scan admitted");
                assert_eq!(window.expected_rows(), ROWS);
                *ledger.borrow_mut() = Some(window);
                Ok(())
            },
            |batch| {
                let mut guard = ledger.borrow_mut();
                let window = guard.as_mut().unwrap();
                let ordinal = window.enqueue(batch.num_rows(), batch.get_array_memory_size())?;
                assert_eq!(ordinal, sizes.len());
                if ordinal == 0 {
                    retained = Some(batch.slice(2, 3));
                }
                sizes.push(batch.num_rows());
                values.extend_from_slice(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values(),
                );
                while window.requires_acknowledgment() {
                    window.acknowledge(window.oldest_ordinal().unwrap())?;
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(values.len(), ROWS);
    assert!(values.into_iter().eq(0..i64::try_from(ROWS).unwrap()));
    assert_eq!(sizes, [1_031, 1_031, 1_031, 1_031, 1_031, 2]);
    assert!(completed.execution.native_io_certificate.is_certified());
    ledger.borrow().as_ref().unwrap().finish().unwrap();
    assert_eq!(prepared.snapshot().completed_executions, 1);
    drop((completed, prepared, ledger));
    assert!(pool.snapshot().reserved_bytes > 0);
    let slice = retained.unwrap();
    assert_eq!(
        slice
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[2, 3, 4]
    );
    drop(slice);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn credit_window_held_consumer_readiness_changes_only_the_outstanding_count() {
    let fixture = held_input();
    let prepared = fixture.prepare(&fixture.scan(&["n"], None));
    let pool = prepared.session.shared_memory_pool();
    let before = pool.snapshot().reserved_bytes;
    for ready in [false, true] {
        let ledger = RefCell::new(None::<OutputCreditWindow>);
        let mut next = 0;
        let mut barriers = Vec::new();
        let mut sent = Vec::new();
        let completed = prepared
            .for_each_arrow_batch_with_output_window(
                &CancellationToken::default(),
                || OutputConsumer::TEST_FIFO,
                |window| {
                    *ledger.borrow_mut() = window;
                    Ok(())
                },
                |batch| {
                    let mut guard = ledger.borrow_mut();
                    let window = guard.as_mut().unwrap();
                    let ordinal =
                        window.enqueue(batch.num_rows(), batch.get_array_memory_size())?;
                    sent.push(batch.num_rows());
                    let previous = window.poll_previous(|| Ok(ready.then_some(next)))?;
                    if let Some(previous) = previous {
                        assert_eq!(previous, next);
                        next += 1;
                    }
                    while window.requires_acknowledgment() {
                        assert_eq!(window.oldest_ordinal(), Some(next));
                        barriers.push((ordinal, next));
                        window.acknowledge(next)?;
                        next += 1;
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(sent, [1_031, 1_031, 1_031, 1_031, 1_031, 2]);
        assert_eq!(next, sent.len());
        if ready {
            assert_eq!(barriers, [(4, 4), (5, 5)]);
        } else {
            assert_eq!(barriers, [(1, 0), (2, 1), (3, 2), (4, 3), (5, 4), (5, 5)]);
        }
        ledger.borrow().as_ref().unwrap().finish().unwrap();
        assert!(completed.execution.native_io_certificate.is_certified());
        drop((ledger, completed));
        // The prepared source can keep optional column coverage across successful
        // reads. Neither delivery mode may retain any other allocation.
        let snapshot = prepared.snapshot();
        assert_eq!(
            snapshot.memory.reserved_bytes,
            before + snapshot.columnar_coverage_bytes
        );
        pool.reclaim_optional_memory();
        assert_eq!(pool.snapshot().reserved_bytes, before);
    }
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn credit_window_requires_exact_unfiltered_source_and_available_credit() {
    let fixture = held_input();
    let scan = fixture.scan(&["n"], None);
    for plan in [
        fixture.scan(&["n"], Some(equal("n", 5))),
        fixture.scan(&["s"], None),
        VortexRelationalPlan::Limit(Box::new(crate::relational_query::VortexRelationalLimit {
            input: scan.clone(),
            offset: 1,
            count: ROWS - 1,
        })),
    ] {
        assert!(
            fixture
                .prepare(&plan)
                .output_credit_window(OutputConsumer::TEST_FIFO)
                .unwrap()
                .is_none()
        );
    }
    let prepared = fixture.prepare(&scan);
    assert!(
        prepared
            .output_credit_window(OutputConsumer::Direct)
            .unwrap()
            .is_none()
    );
    let fixed_only = OutputConsumer::Fifo {
        capacity: 2,
        batch_bytes: 2 << 20,
        window_bytes: 4 << 20,
        variable_batches: false,
    };
    assert!(prepared.output_credit_window(fixed_only).unwrap().is_none());
    let pool = prepared.session.shared_memory_pool();
    let before = pool.snapshot();
    let pressure = pool
        .reserve(before.limit_bytes - before.reserved_bytes - (4 << 20))
        .unwrap();
    assert!(
        prepared
            .output_credit_window(OutputConsumer::TEST_FIFO)
            .unwrap()
            .is_none()
    );
    drop(pressure);
    assert!(
        prepared
            .output_credit_window(OutputConsumer::TEST_FIFO)
            .unwrap()
            .is_some()
    );
    assert_eq!(pool.snapshot().reserved_bytes, before.reserved_bytes);
    assert_eq!(prepared.snapshot().completed_executions, 0);
}

#[test]
fn credit_window_refusal_or_cancellation_at_two_credits_releases_and_retries() {
    let fixture = held_input();
    let prepared = fixture.prepare(&fixture.scan(&["n"], None));
    let before = prepared.snapshot().memory.reserved_bytes;
    for cancel in [false, true] {
        let token = CancellationToken::default();
        let ledger = RefCell::new(None::<OutputCreditWindow>);
        let mut seen = 0;
        let result = prepared.for_each_arrow_batch_with_output_window(
            &token,
            || OutputConsumer::TEST_FIFO,
            |window| {
                *ledger.borrow_mut() = window;
                Ok(())
            },
            |batch| {
                let mut guard = ledger.borrow_mut();
                let window = guard.as_mut().unwrap();
                window.enqueue(batch.num_rows(), batch.get_array_memory_size())?;
                seen += 1;
                if seen == 2 {
                    assert!(window.requires_acknowledgment());
                    if cancel {
                        token.cancel();
                        return token.check();
                    }
                    return Err(failed("consumer refused held output"));
                }
                Ok(())
            },
        );
        let message = result.err().unwrap().to_string();
        assert_eq!(seen, 2);
        assert!(
            message.contains(if cancel { "cancel" } else { "consumer refused" }),
            "{message}"
        );
        drop(ledger);
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
    }
    prepared
        .for_each_arrow_batch(&CancellationToken::default(), |_| Ok(()))
        .unwrap();
    assert_eq!(prepared.snapshot().completed_executions, 1);
}

#[test]
fn credit_window_late_corrupt_chunk_preserves_the_prefix_and_never_certifies_it() {
    let fixture = held_input();
    fixture.corrupt_chunk(5, 0);
    let prepared = fixture.prepare(&fixture.scan(&["n"], None));
    let pool = prepared.session.shared_memory_pool();
    let before = pool.snapshot().reserved_bytes;
    let mut first = None;
    for requested in [false, true] {
        let ledger = RefCell::new(None::<OutputCreditWindow>);
        let mut delivered = 0;
        let result = prepared.for_each_arrow_batch_with_output_window(
            &CancellationToken::default(),
            || {
                if requested {
                    OutputConsumer::TEST_FIFO
                } else {
                    OutputConsumer::Direct
                }
            },
            |window| {
                assert_eq!(window.is_some(), requested);
                *ledger.borrow_mut() = window;
                Ok(())
            },
            |batch| {
                if let Some(window) = ledger.borrow_mut().as_mut() {
                    let ordinal =
                        window.enqueue(batch.num_rows(), batch.get_array_memory_size())?;
                    window.acknowledge(ordinal)?;
                }
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for &value in values.values().as_ref() {
                    assert_eq!(value, i64::try_from(delivered).unwrap());
                    delivered += 1;
                }
                Ok(())
            },
        );
        let error = result
            .err()
            .expect("corrupt final group was accepted")
            .to_string();
        assert_eq!(first.get_or_insert_with(|| error.clone()), &error);
        assert_eq!(delivered, ROWS - 2);
        if let Some(window) = ledger.borrow().as_ref() {
            assert!(window.finish().is_err());
        }
        drop(ledger);
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(pool.snapshot().reserved_bytes, before);
    }
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn credit_window_generation_change_after_final_ack_prevents_success() {
    let fixture = held_input();
    let prepared = fixture.prepare(&fixture.scan(&["n"], None));
    let ledger = RefCell::new(None::<OutputCreditWindow>);
    let before = prepared.snapshot().memory.reserved_bytes;
    let mut delivered = 0;
    let result = prepared.for_each_arrow_batch_with_output_window(
        &CancellationToken::default(),
        || OutputConsumer::TEST_FIFO,
        |window| {
            *ledger.borrow_mut() = window;
            Ok(())
        },
        |batch| {
            let mut guard = ledger.borrow_mut();
            let window = guard.as_mut().unwrap();
            let ordinal = window.enqueue(batch.num_rows(), batch.get_array_memory_size())?;
            window.acknowledge(ordinal)?;
            delivered += batch.num_rows();
            if delivered == ROWS {
                window.finish()?;
                let replacement = fixture.0.join("replacement.parquet");
                fs::copy(fixture.path(), &replacement).unwrap();
                fs::rename(replacement, fixture.path()).unwrap();
            }
            Ok(())
        },
    );
    drop(ledger);
    assert_eq!(delivered, ROWS);
    assert!(result.is_err());
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
}

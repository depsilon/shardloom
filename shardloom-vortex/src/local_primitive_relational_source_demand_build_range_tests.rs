//! The streamed build owns exactly one detached copy. No borrowed reader
//! batch may escape its worker, including failed or cancelled consumers.

use super::*;

#[test]
fn projected_build_compacts_one_native_owner_or_keeps_the_complete_original() {
    use crate::local_primitives::{
        logical_field_from_native_array,
        native_relational_index::{Ordinals, ProbeMembership},
        native_relational_probe_filter::ProbeRuntimeFilter,
    };
    use vortex::array::arrays::Primitive;
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            let filter = ProbeRuntimeFilter {
                probe_columns: vec!["n".into()],
                empty_build: false,
                key_predicate: None,
                membership: Some(Arc::new(ProbeMembership::Ordinals(
                    Ordinals::spanning(1, 2, 2).unwrap(),
                ))),
            };
            let initial = ctx.memory().snapshot();
            let values = PrimitiveArray::from_iter([7_i64, 2, 4, 1, 5, 1, 8, 9]).into_array();
            let record = single("n", values);
            for retention in [BuildRetention::Native, BuildRetention::Detach] {
                let (held, detached) = retention
                    .hold_selected(record.clone(), Some(&filter), ctx, |_| false)?
                    .unwrap();
                assert!(detached);
                let keys = logical_field_from_native_array(&held, "n")?;
                assert_eq!(
                    keys.as_opt::<Primitive>().unwrap().as_slice::<i64>(),
                    &[2, 1, 1]
                );
                assert!(ctx.memory().snapshot().reserved_bytes > initial.reserved_bytes);
                drop((keys, held));
                assert_eq!(
                    ctx.memory().snapshot().reserved_bytes,
                    initial.reserved_bytes
                );
                let empty = single("n", PrimitiveArray::from_iter([8_i64, 9]).into_array());
                assert!(
                    retention
                        .hold_selected(empty, Some(&filter), ctx, |_| false)?
                        .is_none()
                );
            }
            for data in [[1_i64, 2, 2, 9], [1, 1, 2, 2]] {
                let dense = single("n", PrimitiveArray::from_iter(data).into_array());
                let (held, detached) = BuildRetention::Native
                    .hold_selected(dense, Some(&filter), ctx, |_| false)?
                    .unwrap();
                assert!(!detached);
                assert_eq!(held.len(), data.len());
            }
            // A declined optional mask keeps every value for the ordinary join.
            let lease = ctx
                .memory()
                .reserve(initial.limit_bytes - initial.reserved_bytes - 128)?;
            let (held, detached) = BuildRetention::Native
                .hold_selected(record, Some(&filter), ctx, |_| false)?
                .unwrap();
            assert!(!detached);
            assert_eq!(held.len(), 8);
            drop((held, lease));
            let current = ctx.memory().snapshot();
            assert_eq!(current.reserved_bytes, initial.reserved_bytes);
            assert_eq!(current.denied_reservations, initial.denied_reservations);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn projected_build_preserves_unobserved_native_decimals_and_checks_reader_values() {
    use crate::{
        local_primitives::{
            logical_field_from_native_array,
            native_relational_index::{Ordinals, ProbeMembership},
            native_relational_probe_filter::ProbeRuntimeFilter,
        },
        native_provider_memory::decimal::Leaf,
    };
    use vortex::{
        array::{arrays::StructArray, dtype::DecimalDType},
        encodings::decimal_byte_parts::DecimalByteParts,
    };
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let keys = PrimitiveArray::from_iter([3_i64, 2, 4, 1, 3, 8]).into_array();
            let amounts = DecimalByteParts::try_new(
                PrimitiveArray::from_iter([110_i8, -9, 11, 120, 3, 22]).into_array(),
                DecimalDType::new(2, 0),
            )
            .unwrap()
            .into_array();
            let record = StructArray::from_fields(&[("n", keys), ("amount", amounts)])
                .unwrap()
                .into_array();
            let filter = ProbeRuntimeFilter {
                probe_columns: vec!["n".into()],
                empty_build: false,
                key_predicate: None,
                membership: Some(Arc::new(ProbeMembership::Ordinals(
                    Ordinals::spanning(1, 2, 2).unwrap(),
                ))),
            };
            let before = ctx.memory().snapshot().reserved_bytes;
            let (held, detached) = BuildRetention::Native
                .hold_selected(record.clone(), Some(&filter), ctx, |_| false)?
                .unwrap();
            assert!(detached);
            let amounts = logical_field_from_native_array(&held, "amount")?;
            let stored = Leaf::bind(&amounts).expect("stored decimal");
            assert_eq!(stored.buffer::<i128>().as_slice(), &[-9, 120]);
            drop((stored, amounts, held));
            assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
            let error = BuildRetention::Detach
                .hold_selected(record.clone(), Some(&filter), ctx, |_| false)
                .unwrap_err();
            assert!(error.to_string().contains("120"), "{error}");
            // An existing replay owner alone can lend the complete native input.
            let (original, detached) = BuildRetention::Replay(7)
                .hold_selected(record, Some(&filter), ctx, |owner| owner == 7)?
                .unwrap();
            assert!(!detached);
            assert_eq!(original.len(), 6);
            drop(original);
            assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn only_the_bound_replay_can_lend_a_record_and_the_schema_credit_follows_it() {
    let session = ResidentVortexSession::new(16 << 20, 2).unwrap();
    let cancel = CancellationToken::default();
    session
        .with_native_execution_context(&cancel, |ctx| {
            let policy = BuildRetention::Replay(3);
            let values = PrimitiveArray::from_iter(0..8192_i64).into_array();
            // A projection has its own record, even while replay and another
            // reader retain the same columns. A shared record itself must fail.
            let source = single("n", values.clone());
            let current = || ctx.memory().snapshot().reserved_bytes;
            let initial = current();
            let schema = crate::native_payload_schema::schema_bytes(source.dtype(), ctx)?;
            assert!(
                policy
                    .hold(source.clone(), ctx, |index| index == 3)
                    .is_err()
            );
            assert_eq!(current(), initial);
            let (lent, detached) =
                policy.hold(single("n", values.clone()), ctx, |index| index == 3)?;
            assert!(!detached);
            assert_eq!(current(), initial + schema);
            let retained = lent.clone();
            drop(lent);
            assert_eq!(current(), initial + schema);
            drop(retained);
            assert_eq!(current(), initial);

            for producer in [None, Some(4)] {
                let (owned, detached) =
                    policy.hold(source.clone(), ctx, |index| producer == Some(index))?;
                assert!(detached);
                assert!(current() > initial + schema);
                drop(owned);
                assert_eq!(current(), initial);
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_terminal_aggregate_uses_the_same_parallel_build_as_a_streamed_join() {
    let probe = [Some(-1), None, Some(3), Some(3), Some(1024)];
    let keys = (0..32768_i64).map(|i| Some(i / 4)).collect::<Vec<_>>();
    let left = key_fixture(&probe);
    let right = grouped_key_fixture(&keys, 4096);
    let plan = aggregate(joined(&left, &right, JoinKind::Inner), true);
    for lanes in [1, 4] {
        let prepared = prepare_with_resources(
            &[&left, &right],
            &plan,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap(),
        );
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            [json!({"rows":12, "sum":36.0, "min":2, "max":4})]
        );
        assert_eq!(result.execution.operator_workers, lanes as u64);
        let work = result.execution.native_io_certificate.join_work;
        assert_eq!(work.direct_aggregate.chains_considered, 1);
        assert_eq!(work.runtime_filter.ordered_range_rows, keys.len() as u64);
    }
}

#[test]
fn columnar_build_ranges_transfer_owned_records_in_order_and_refund_credits() {
    let probe = [Some(0), Some(4096), Some(4096), None, Some(6), Some(-1)];
    let keys: Vec<_> = (0..32768_i64).map(|i| Some((i + 1) / 2)).collect();
    let left = key_fixture(&probe);
    let right = grouped_key_fixture(&keys, 4096);
    let plan = project(
        joined(&left, &right, JoinKind::Left),
        &[("left_other", "l"), ("right_other", "r")],
    );
    let expected = expected_pairs(&probe, &keys, JoinKind::Left);
    for lanes in [1, 4] {
        let prepared = prepare_with_resources(
            &[&left, &right],
            &plan,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap(),
        );
        let initial = prepared.snapshot().memory.reserved_bytes;
        let cancel = CancellationToken::default();
        let failure = prepared.for_each_batch(&cancel, |_, ctx| {
            cancel.cancel();
            ctx.check_cancelled()
        });
        assert!(failure.is_err());
        assert!(cancel.is_cancelled());
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        assert_eq!(result.execution.operator_workers, lanes as u64);
        let input = result.execution.input.as_ref().unwrap();
        assert!(input.end_of_input_observed && input.output_ownership_detached);
        assert_eq!(input.join_build_rows_detached, keys.len() as u64);
        assert!(input.join_build_batches_detached > 1);
        assert_eq!(
            result
                .execution
                .native_io_certificate
                .join_work
                .runtime_filter
                .ordered_range_rows,
            keys.len() as u64
        );
        drop(result);
        // A completed read can publish a session cache entry. Join records
        // must be gone even if a caller had requested a large result.
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

#[test]
fn one_probe_group_hands_off_owned_batches_against_the_same_sealed_join() {
    let keys = (0..98_327_i64)
        .map(|i| (i % 13 != 0).then_some(i % 11))
        .collect::<Vec<_>>();
    let left = grouped_key_fixture(&keys, keys.len());
    let right = grouped_key_fixture(&[Some(1), Some(1), None, Some(7), Some(12)], 5);
    for kind in [JoinKind::Inner, JoinKind::Left] {
        let plan = aggregate(joined(&left, &right, kind), true);
        let run = |lanes| {
            prepare_with_resources(
                &[&left, &right],
                &plan,
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap(),
            )
            .collect_jsonl(&CancellationToken::default())
            .unwrap()
        };
        let serial = run(1);
        for lanes in [2, 4] {
            let result = run(lanes);
            assert_eq!(json_rows(&result), json_rows(&serial));
            let report = result.execution.input.as_ref().unwrap();
            assert_eq!(report.parallel_range_tasks, 0);
            assert_eq!(report.source_workers, 1);
            // A pushed inner-join filter can return fewer batches than lanes.
            // Count the admitted work that actually reached the consumer.
            let workers = report.persistent_aggregate_states.min(lanes as u64);
            assert!(workers >= 2);
            if kind == JoinKind::Left {
                assert_eq!(workers, lanes as u64);
            }
            assert_eq!(report.operator_workers, workers);
            assert_eq!(result.execution.operator_workers, workers);
            assert_eq!(report.replay_passes, 0);
            assert_eq!(
                report.columnar_rows_decoded,
                serial
                    .execution
                    .input
                    .as_ref()
                    .unwrap()
                    .columnar_rows_decoded
            );
        }
    }
}

//! A retained sort may already have checked every fallible output value.

use super::*;
use crate::local_primitives::{logical_field_from_native_array, native_relational_observation};
use vortex::array::{
    arrays::{ExtensionArray, Primitive, VarBinViewArray},
    dtype::Nullability,
};
use vortex::extension::datetime::{Date, TimeUnit, Timestamp};

#[path = "native_relational_sort_batch_tests.rs"]
mod batch_tests;

fn record(keys: ArrayRef, payload: ArrayRef) -> ArrayRef {
    let count = keys.len();
    StructArray::new(
        FieldNames::from(["order", "tie", "payload"]),
        vec![
            keys,
            PrimitiveArray::from_iter((0..count).map(|row| (row % 5) as u64)).into_array(),
            payload,
        ],
        count,
        Validity::NonNullable,
    )
    .into_array()
}

fn sorted_inputs(count: usize) -> (Vec<ArrayRef>, Vec<u64>) {
    let keys: Vec<_> = (0..count)
        .map(|row| (!row.is_multiple_of(17)).then_some((row * 71 + 3) % 7))
        .collect();
    let labels = [
        "a",
        "b",
        "long fixed label α",
        "long fixed label β",
        "z",
        "λ",
        "東",
    ];
    let mut expected = (0..count).collect::<Vec<_>>();
    expected.sort_by_key(|&row| (keys[row], std::cmp::Reverse(row % 5)));
    let numeric =
        PrimitiveArray::from_option_iter(keys.iter().map(|v| v.map(|k| i64::try_from(k).unwrap())))
            .into_array();
    let temporal = ExtensionArray::new(
        Timestamp::new(TimeUnit::Microseconds, Nullability::Nullable).erased(),
        numeric.clone(),
    )
    .into_array();
    let date = ExtensionArray::new(
        Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
        PrimitiveArray::from_option_iter(keys.iter().map(|v| v.map(|k| i32::try_from(k).unwrap())))
            .into_array(),
    )
    .into_array();
    let duration = ExtensionArray::new(
        crate::native_temporal::Duration::new(
            shardloom_core::temporal::TemporalUnit::Microseconds,
            Nullability::Nullable,
        )
        .erased(),
        numeric.clone(),
    )
    .into_array();
    let text = VarBinViewArray::from_iter_nullable_str(keys.iter().map(|v| v.map(|k| labels[k])))
        .into_array();
    (
        vec![numeric, temporal, date, duration, text],
        expected.into_iter().map(|i| i as u64).collect(),
    )
}

#[test]
fn sort_admission_skips_only_fully_covered_key_domains() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let (inputs, _) = sorted_inputs(8193);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for keys in inputs.into_iter().take(4) {
                let array = record(keys, PrimitiveArray::from_iter(0..8193_u64).into_array());
                let mut binding = spec(&array, &["order", "tie"]);
                binding.keys[1].nulls = None;
                let mut sort = Sort::new(&binding, ctx.memory())?;
                let observed = native_relational_observation::Session::start();
                sort.build(array.clone(), ctx)?;
                assert_eq!(
                    observed.finish().key_validation_cells,
                    0,
                    "{}",
                    array.dtype()
                );
                drop(sort);
                binding.keys[0].nulls = None;
                let mut restricted = Sort::new(&binding, ctx.memory())?;
                let error = restricted.build(array, ctx).unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("ORDER BY requires explicit NULLS")
                );
            }
            let array = record(
                PrimitiveArray::from_iter([1.0, 2.0, 3.0]).into_array(),
                PrimitiveArray::from_iter(0..3_u64).into_array(),
            );
            let binding = spec(&array, &["order", "tie"]);
            let observed = native_relational_observation::Session::start();
            Sort::new(&binding, ctx.memory())?.build(array, ctx)?;
            assert_eq!(observed.finish().key_validation_cells, 6);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn prepared_order_uses_only_winning_positions_after_complete_key_validation() {
    const ROWS: usize = 8193;
    let (inputs, expected) = sorted_inputs(ROWS);
    for keys in inputs {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let array = record(keys, PrimitiveArray::from_iter(0..ROWS as u64).into_array());
        let mut binding = spec(&array, &["order", "tie"]);
        binding.keys[1].descending = true;
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut sort = Sort::new(&binding, context.memory())?;
                for part in [0..1, 1..19, 19..19, 19..2049, 2049..8122, 8122..ROWS] {
                    sort.build(array.slice(part).map_err(vortex_error)?, context)?;
                }
                let snapshot = memory.snapshot();
                // The full permutation alone is over 64 KiB.
                let _held =
                    memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - (48 << 10))?;
                for limit in [0, 1, 31] {
                    let mut observed = Vec::new();
                    let work = native_relational_observation::Session::start();
                    sort.finish_prefix(context, 7, Some(limit), false, &mut |batch| {
                        let payload = logical_field_from_native_array(&batch, "payload")?;
                        observed.extend_from_slice(payload.as_::<Primitive>().as_slice::<u64>());
                        Ok(())
                    })?;
                    let counters = work.finish();
                    assert_eq!(observed, expected[..limit]);
                    assert_eq!(
                        counters.sort_retained_ordinals, limit as u64,
                        "{counters:?}"
                    );
                    assert_eq!(counters.sort_output_rows_constructed, limit as u64);
                    assert_eq!(counters.order_checks, 1);
                    assert_eq!(counters.sort_payload_rows_validated, limit as u64);
                }
                assert_eq!(
                    memory.snapshot().denied_reservations,
                    snapshot.denied_reservations
                );
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn prepared_order_declines_unobserved_fields_and_deferred_integer_payloads() {
    use vortex::array::arrays::DictArray;
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let key = || PrimitiveArray::from_iter([7_i64, 0, 3, 1, 2, 4, 6, 5]).into_array();
            let plain = || PrimitiveArray::from_iter(0_i64..8).into_array();
            let codes = PrimitiveArray::from_iter([5_u8, 5, 1, 7, 0, 1, 3, 4]).into_array();
            let deferred = DictArray::try_new(codes, plain())
                .map_err(vortex_error)?
                .into_array();
            for (payload, hidden, policy) in [
                (deferred, false, CopyPolicy::ValidateValues),
                (plain(), true, CopyPolicy::ValidateValues),
                (plain(), false, CopyPolicy::PreserveUnobserved),
            ] {
                let input = record(key(), payload);
                let mut binding = spec(&input, &["order"]);
                binding.copy_policy = policy;
                if hidden {
                    binding.unobserved_fields.push(2);
                }
                let mut sort = Sort::new(&binding, context.memory())?;
                sort.build(input, context)?;
                let work = native_relational_observation::Session::start();
                let mut rows = 0;
                sort.finish_prefix(context, 4, Some(1), false, &mut |batch| {
                    rows += batch.len();
                    Ok(())
                })?;
                let counts = work.finish();
                let output = if hidden || policy == CopyPolicy::PreserveUnobserved {
                    8
                } else {
                    1
                };
                assert_eq!(rows, output);
                assert_eq!(counts.sort_payload_rows_validated, 8);
                assert_eq!(counts.sort_retained_ordinals, 8);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn prepared_order_keeps_proven_forward_and_reverse_views_for_small_prefixes() {
    for reverse in [false, true] {
        let key =
            PrimitiveArray::from_iter((0_u64..257).map(|i| if reverse { 256 - i } else { i }))
                .into_array();
        let input = record(key, PrimitiveArray::from_iter(0_u64..257).into_array());
        let binding = spec(&input, &["order"]);
        let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut sort = Sort::new(&binding, context.memory())?;
                sort.build(input.clone(), context)?;
                let work = native_relational_observation::Session::start();
                let mut observed = Vec::new();
                sort.finish_prefix(context, 5, Some(7), false, &mut |batch| {
                    let payload = logical_field_from_native_array(&batch, "payload")?;
                    observed.extend_from_slice(payload.as_::<Primitive>().as_slice::<u64>());
                    Ok(())
                })?;
                let counts = work.finish();
                assert_eq!(
                    observed,
                    (0_u64..7)
                        .map(|i| if reverse { 256 - i } else { i })
                        .collect::<Vec<_>>()
                );
                assert_eq!(counts.sort_retained_ordinals, 0);
                assert_eq!(counts.order_checks, 1);
                assert_eq!(counts.strict_reverse_orders, u64::from(reverse));
                assert_eq!(counts.sort_payload_rows_validated, 7);
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

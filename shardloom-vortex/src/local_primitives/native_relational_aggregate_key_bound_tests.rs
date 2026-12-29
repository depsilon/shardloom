//! A key cutoff never consumes an unproven measure or uncredited row.
use super::{super::compact_tests::measure, *};
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use std::sync::Arc;
use vortex::array::{
    IntoArray as _,
    arrays::{ChunkedArray, ConstantArray, PrimitiveArray, SliceArray, StructArray},
    dtype::FieldNames,
    scalar::Scalar,
    validity::Validity,
};

#[path = "native_relational_aggregate_mixed_bound_tests.rs"]
mod mixed;

fn declaration(input: PType) -> Spec {
    let groups = vec![(
        "g".into(),
        DType::Primitive(PType::U64, Nullability::NonNullable),
    )];
    let mut sum = measure(Function::Sum, Some("v"));
    sum.input_ptype = Some(input);
    Spec {
        fields: vec![groups[0].clone(), ("s".into(), sum.dtype.clone())],
        groups: groups.into(),
        group_names: vec!["g".into()].into(),
        measures: vec![sum],
    }
}

#[test]
fn ordered_group_bounds_require_infallible_updates_even_for_eliminated_keys() {
    for input in [PType::I64, PType::I32, PType::U32, PType::I8] {
        assert!(Program::new(declaration(input)).admits_key_bound());
    }
    for input in [PType::U64, PType::F32, PType::F64] {
        assert!(!Program::new(declaration(input)).admits_key_bound());
    }
    let mut filtered = declaration(PType::I32);
    filtered.measures[0].filter_column = Some("eligible".into());
    assert!(!Program::new(filtered).admits_key_bound());
    let mut unknown = declaration(PType::I64);
    unknown.measures[0].input_ptype = None;
    assert!(!Program::new(unknown).admits_key_bound());
}

fn input(first: u64, deferred: bool) -> ArrayRef {
    let values = if deferred {
        ConstantArray::new(Scalar::from(7_i64), 64).into_array()
    } else {
        PrimitiveArray::from_iter(0_i64..64).into_array()
    };
    StructArray::try_new(
        FieldNames::from(["g", "v"]),
        vec![
            PrimitiveArray::from_iter(first..first + 64).into_array(),
            values,
        ],
        64,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

#[test]
fn ordered_group_bounds_validate_only_the_selected_primitive_leaf() {
    let first = PrimitiveArray::from_iter(0_i64..80).into_array();
    let deferred = ConstantArray::new(Scalar::from(3_i64), 80).into_array();
    let chunks = ChunkedArray::try_new(vec![first.clone(), deferred], first.dtype().clone())
        .unwrap()
        .into_array();
    let spec = declaration(PType::I64);
    let batch = |offset| {
        let values = SliceArray::try_new(chunks.clone(), offset..offset + 64)
            .unwrap()
            .into_array();
        StructArray::try_new(
            FieldNames::from(["g", "v"]),
            vec![PrimitiveArray::from_iter(0_u64..64).into_array(), values],
            64,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array()
    };
    assert!(resident_measures(&spec, &batch(16)));
    // Crossing a chunk or selecting the deferred encoding must not drop work.
    assert!(!resident_measures(&spec, &batch(17)));
    assert!(!resident_measures(&spec, &batch(90)));
}

#[test]
fn completed_totals_never_prune_ranges_and_decline_without_losing_state() {
    for input in [PType::U64, PType::F32, PType::F64] {
        assert!(!Program::new(declaration(input)).admits_total_prefix(1));
    }
    let mut unknown = declaration(PType::I64);
    unknown.measures[0].input_ptype = None;
    assert!(!Program::new(unknown).admits_total_prefix(1));

    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let error = session
        .with_native_execution_context(&token, |context| {
            let mut order = ReservedVec::new(context.memory())?;
            order.push(OrderColumn {
                slot: 1,
                descending: true,
                nulls: None,
            })?;
            let mut program = Program::new(declaration(PType::I64));
            assert!(!program.admits_total_prefix(0));
            assert!(program.admits_total_prefix(1));
            program.prefix = Some(CompletedPrefix {
                limit: 7,
                order: Arc::new(order),
            });
            let prefix = program.prefix.as_ref().unwrap();
            let mut aggregate = program.start(context.memory())?;
            assert!(aggregate.key_bound.is_none());
            aggregate.consume_batch(&input(0, false), context, 64, false)?;
            aggregate.consume_batch(&input(64, false), context, 64, false)?;
            // The last contribution promotes groups absent from the earlier winners.
            aggregate.consume_batch(&input(32, false), context, 64, false)?;
            assert_eq!(aggregate.groups.as_ref().unwrap().rows(), 128);
            let before = memory.snapshot();
            let blocked = memory.reserve(before.limit_bytes - before.reserved_bytes - 1)?;
            assert!(aggregate.select_groups(prefix, context)?.is_none());
            drop(blocked);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            let selected = aggregate.select_groups(prefix, context)?.unwrap();
            let expected = {
                let mut groups = (0..128usize).collect::<Vec<_>>();
                groups.sort_by_key(|&id| {
                    std::cmp::Reverse(id % 64 + if (32..96).contains(&id) { id - 32 } else { 0 })
                });
                groups.truncate(7);
                groups.sort_unstable();
                groups
            };
            assert!(selected.rows().iter().eq(expected));
            drop(selected);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            token.cancel();
            aggregate.select_groups(prefix, context).map(drop)
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"), "{error}");
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_group_bounds_retry_without_mutation_and_release_all_credit_on_cancel() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let error = session
        .with_native_execution_context(&token, |context| {
            let mut order = ReservedVec::new(context.memory())?;
            order.push(OrderColumn {
                slot: 0,
                descending: false,
                nulls: None,
            })?;
            let mut program = Program::new(declaration(PType::I64));
            program.prefix = Some(CompletedPrefix {
                limit: 7,
                order: Arc::new(order),
            });
            let mut aggregate = program.start(context.memory())?;
            // Above the precise f64 domain. Only the last tied key must survive.
            let start = u64::MAX - 256;
            aggregate.consume_batch(&input(start, false), context, 64, false)?;
            let table = aggregate.groups.as_ref().unwrap().table();
            let bound = aggregate.key_bound.as_mut().unwrap();
            let batch = input(start + 6, false);
            let before = memory.snapshot();
            let blocked = memory.reserve(before.limit_bytes - before.reserved_bytes - 1)?;
            assert!(bound.select(&program, table, &batch, context)?.is_none());
            assert!(bound.heap.is_none());
            drop(blocked);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            let deferred = input(start + 64, true);
            assert!(!resident_measures(&program, &deferred));
            assert!(
                bound
                    .select(&program, table, &deferred, context)?
                    .unwrap()
                    .is_empty()
            );
            let after_heap = memory.snapshot();
            // A different physical measure cannot inherit the integer proof.
            assert!(
                bound
                    .select(&declaration(PType::I32), table, &deferred, context)?
                    .is_none()
            );
            assert_eq!(memory.snapshot().reserved_bytes, after_heap.reserved_bytes);
            let mixed = bound
                .select(&program, table, &input(start + 6, true), context)?
                .unwrap();
            assert!(mixed.rows().iter().eq([0]));
            drop(mixed);
            let retained = bound.select(&program, table, &batch, context)?.unwrap();
            assert!(retained.rows().iter().eq([0]));
            drop(retained);
            assert!(
                bound
                    .select(&program, table, &input(start + 64, false), context)?
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(table.rows(), 64);
            assert_eq!(bound.heap.as_ref().unwrap().values.len(), 7);
            token.cancel();
            bound.select(&program, table, &batch, context).map(drop)
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"), "{error}");
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

use super::*;
use crate::local_primitives::native_relational_probe_filter::apply_membership_mask;

fn probe_schema() -> [(String, DType); 2] {
    [
        (
            "key".to_owned(),
            DType::Primitive(PType::I64, Nullability::Nullable),
        ),
        (
            "id".to_owned(),
            DType::Primitive(PType::U32, Nullability::NonNullable),
        ),
    ]
}

#[test]
fn checked_integer_ordinals_share_the_build_with_source_and_join_without_another_grant() {
    for minimum in [i64::MIN, -64, i64::MAX - 127] {
        for reversed in [false, true] {
            let mut right = (0..128).map(|i| Some(minimum + i)).collect::<Vec<_>>();
            if reversed {
                right.reverse();
            }
            right.insert(7, None);
            // A repeated key may follow its first position in either direction.
            // The control below inserts it early in a descending build.
            right.insert(121, Some(minimum + 12));
            let outside = if minimum == i64::MIN {
                i64::MAX
            } else {
                i64::MIN
            };
            let left = [
                Some(minimum + 12),
                None,
                Some(outside),
                Some(minimum + 127),
                Some(minimum),
            ];
            let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
            let memory = session.memory().clone();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let binding = signed_spec(Kind::Inner);
                    let mut join = Join::new(&binding, context.memory())?;
                    for (i, rows) in right.chunks(17).enumerate() {
                        join.build(signed_input(rows, 17 * i, i % 3), context, 19)?;
                    }
                    let before = memory.snapshot().reserved_bytes;
                    let shared = join.into_shared(&probe_schema(), context)?;
                    let filters = shared.probe_runtime_filters(context)?;
                    assert_eq!(filters.len(), 1);
                    assert!(filters[0].key_predicate.is_some());
                    let reserved = memory.snapshot().reserved_bytes;
                    let input = signed_input(&left, 0, 1);
                    let mask = apply_membership_mask(&input, &filters, None, context)?.into_mask();
                    assert_eq!(
                        (0..left.len()).map(|i| mask.value(i)).collect::<Vec<_>>(),
                        [true, false, false, true, true]
                    );
                    let mut actual = Vec::new();
                    shared.consume_shared(input, context, 2, &mut |batch| {
                        actual.extend(pairs(&batch));
                        Ok(())
                    })?;
                    assert_eq!(actual, reference(&left, &right, Kind::Inner));
                    let work = shared.join_work()?.runtime_filter;
                    assert_eq!(
                        (reserved - before, work.retained_bytes, work.probe_rows),
                        (0, 0, 0),
                        "minimum {minimum}, reversed {reversed}"
                    );
                    Ok(())
                })
                .unwrap();
            drop(session);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn checked_integer_ordinals_reject_late_inversions_holes_and_other_probe_types() {
    let dense = (0..128).map(Some).collect::<Vec<Option<i64>>>();
    let mut swapped = dense.clone();
    swapped.swap(125, 126);
    let mut hole = dense.clone();
    hole[124] = Some(128);
    let mut gap = dense.clone();
    gap[127] = Some(129);
    let mut early_duplicate = dense.clone();
    early_duplicate.reverse();
    early_duplicate.insert(7, None);
    early_duplicate.insert(19, Some(12));
    let mut unsigned = probe_schema();
    unsigned[0].1 = DType::Primitive(PType::U64, Nullability::Nullable);
    for (keys, schema) in [
        (swapped, probe_schema()),
        (hole, probe_schema()),
        (gap, probe_schema()),
        (early_duplicate, probe_schema()),
        (dense, unsigned),
    ] {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let binding = signed_spec(Kind::Inner);
                let mut join = Join::new(&binding, context.memory())?;
                join.build(signed_input(&keys, 0, 0), context, 17)?;
                let shared = join.into_shared(&schema, context)?;
                let filters = shared.probe_runtime_filters(context)?;
                assert_eq!(shared.join_work()?.runtime_filter.retained_bytes, 256);
                let probes = [
                    Some(124),
                    Some(125),
                    Some(126),
                    None,
                    Some(128),
                    Some(129),
                    Some(12),
                ];
                let batch = if schema == probe_schema() {
                    signed_input(&probes, 0, 2)
                } else {
                    input(
                        &probes.map(|key| key.map(|k| u64::try_from(k).unwrap())),
                        &[0, 1, 2, 3, 4, 5, 6],
                    )
                };
                let mask = apply_membership_mask(&batch, &filters, None, context)?.into_mask();
                for (row, key) in probes.iter().enumerate() {
                    if key.is_some() && keys.contains(key) {
                        assert!(mask.value(row));
                    }
                }
                let mut actual = Vec::new();
                shared.consume_shared(batch, context, 2, &mut |batch| {
                    actual.extend(pairs(&batch));
                    Ok(())
                })?;
                assert_eq!(actual, reference(&probes, &keys, Kind::Inner));
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn checked_integer_ordinals_survive_remap_and_pressure_but_decline_an_incompatible_batch() {
    use crate::local_primitives::native_relational_probe_filter::ProbeSelection;
    use std::sync::Arc;
    use vortex::mask::Mask;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session.with_native_execution_context(&CancellationToken::default(), |context| {
        let binding = signed_spec(Kind::Inner);
        let mut join = Join::new(&binding, context.memory())?;
        join.build(signed_input(&(0..128).map(Some).collect::<Vec<_>>(), 0, 0), context, 32)?;
        let before = memory.snapshot();
        let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
        let shared = join.into_shared(&probe_schema(), context)?;
        let filters = shared.probe_runtime_filters(context)?;
        let remapped = filters[0].remap(|name| (name == "key").then(|| "alias".to_owned())).unwrap();
        assert!(Arc::ptr_eq(filters[0].membership.as_ref().unwrap(), remapped.membership.as_ref().unwrap()));
        assert_eq!(shared.join_work()?.runtime_filter.admitted, 1);
        assert_eq!(shared.join_work()?.runtime_filter.retained_bytes, 0);
        drop(pressure);
        drop(shared);
        let wrong = input(&[Some(512), None], &[0,1]);
        let pending = apply_membership_mask(&wrong, &filters, None, context)?;
        assert!(matches!(pending, ProbeSelection::Pending(mask) if mask.all_true()));
        drop(filters);
        let alias = StructArray::new(
            FieldNames::from(["alias"]),
            vec![PrimitiveArray::from_option_iter([Some(-1_i64),Some(0),None,Some(127),Some(128)]).into_array()],
            5,
            Validity::NonNullable,
        ).into_array();
        let prior = Mask::from_iter([true,false,true,true,true]);
        let applied = apply_membership_mask(&alias, &[remapped], Some(prior), context)?;
        assert!(matches!(applied, ProbeSelection::Complete(mask) if mask.true_count()==1 && mask.value(3)));
        Ok(())
    }).unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(memory.snapshot().denied_reservations, 0);
}

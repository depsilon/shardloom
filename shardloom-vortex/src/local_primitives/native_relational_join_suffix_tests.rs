use super::*;
use crate::local_primitives::native_relational_index::Prefix;

fn signed() -> DType {
    DType::Primitive(PType::I64, Nullability::Nullable)
}

fn record(rows: &[(Option<i64>, Option<i64>, u32)]) -> ArrayRef {
    StructArray::new(
        FieldNames::from(["key", "tag", "id"]),
        vec![
            PrimitiveArray::from_option_iter(rows.iter().map(|r| r.0)).into_array(),
            PrimitiveArray::from_option_iter(rows.iter().map(|r| r.1)).into_array(),
            PrimitiveArray::from_iter(rows.iter().map(|r| r.2)).into_array(),
        ],
        rows.len(),
        Validity::NonNullable,
    )
    .into_array()
}

fn parent(context: &NativeExecutionContext<'_>, duplicate: bool) -> Result<Join<'static>> {
    let mut root = spec(Kind::Inner);
    root.fields = vec![
        ("root".into(), signed()),
        ("label".into(), signed()),
        (
            "id".into(),
            DType::Primitive(PType::U32, Nullability::NonNullable),
        ),
    ];
    root.columns = vec![
        (Side::Left, "key".into()),
        (Side::Left, "tag".into()),
        (Side::Left, "id".into()),
    ];
    root.right_key_fields.clear();
    let fields = [("key".into(), signed())];
    let mut join = Join::bound(&root, &fields, context.memory())?;
    let mut values: Vec<_> = (0..256).map(|i| (Some(10 * i), None, 0)).collect();
    if duplicate {
        values.push(*values.last().unwrap());
    }
    join.build(record(&values), context, 73)?;
    join.into_shared(&fields, context)
}

fn prefix(
    parent: &Join<'_>,
    column: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Prefix>> {
    let filter = parent.probe_runtime_filters(context)?;
    Ok(Prefix::bind(
        filter[0].membership.as_deref().unwrap(),
        column,
    ))
}

fn child(column: usize) -> Spec {
    let mut spec = spec(Kind::Inner);
    spec.left_keys = vec!["root".into(), "label".into()];
    spec.right_keys = vec!["key".into(), "tag".into()];
    spec.left_keys.swap(0, column);
    spec.right_keys.swap(0, column);
    spec.right_key_fields.clear();
    spec
}

type Item = (Option<i64>, Option<i64>, u32);
fn values() -> Vec<Item> {
    let mut rows = Vec::new();
    for i in 1..255 {
        if i == 4 {
            continue;
        }
        for &v in &[i64::MAX, -2, i64::MIN][..=usize::try_from(i % 3).unwrap()] {
            rows.push((Some(10 * i), Some(v), u32::try_from(rows.len()).unwrap()));
        }
    }
    rows
}

fn build(
    parent: &Join<'_>,
    column: usize,
    values: &[Item],
    context: &NativeExecutionContext<'_>,
) -> Result<Join<'static>> {
    let spec = child(column);
    let mut join = Join::bound(&spec, parent.output_fields(), context.memory())?;
    for chunk in values.chunks(17) {
        join.hold_build(record(chunk), context)?;
    }
    join.index_by_prefix(prefix(parent, column, context)?.unwrap(), context)?;
    join.into_shared(parent.output_fields(), context)
}

#[test]
fn suffixes_borrow_only_the_exact_parent_across_aliases_pages_and_key_orders() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let first = parent(context, false)?;
            let other = parent(context, false)?;
            assert!(prefix(&parent(context, true)?, 0, context)?.is_none());
            let data = values();
            let probes = [
                (Some(0), Some(-2), 1),
                (Some(10), Some(-2), 2),
                (Some(20), Some(i64::MIN), 3),
                (Some(20), Some(-1), 4),
                (Some(30), None, 5),
                (Some(40), Some(i64::MAX), 6),
                (None, Some(-2), 7),
                (Some(2550), Some(-2), 8),
                (Some(31), Some(i64::MAX), 9),
                (Some(10), Some(-2), 10),
                (Some(2540), Some(i64::MIN), 11),
            ];
            let expected: Vec<_> = probes
                .iter()
                .filter_map(|p| {
                    let found = data.iter().find(|b| p.0 == b.0 && p.1 == b.1)?;
                    Some((Some(u64::from(p.2)), Some(u64::from(found.2))))
                })
                .collect();
            for column in [0, 1] {
                #[cfg(debug_assertions)]
                let counts = super::super::super::native_relational_observation::Session::start();
                let next = build(&first, column, &data, context)?;
                assert_eq!(next.probe_runtime_filters(context)?.len(), 1);
                assert_eq!(next.index.unique_rows(), data.len());
                assert!(next.index.entry_hash(0).is_none());
                assert!(!next.index.has_duplicates());
                assert_eq!(
                    next.join_work()?.runtime_filter.build_keys,
                    data.len() as u64
                );
                assert!(first.can_supply_prefix(&next));
                assert!(!other.can_supply_prefix(&next));
                let mut actual = Vec::new();
                assert!(
                    first
                        .try_adjacent(&next, record(&probes), context, 3, &mut |page| {
                            actual.extend(pairs(&page));
                            Ok(())
                        })?
                        .is_none()
                );
                assert_eq!(actual, expected);
                #[cfg(debug_assertions)]
                {
                    let obs = counts.finish();
                    assert_eq!(obs.join_suffix_build_rows, data.len() as u64);
                    assert_eq!(obs.join_build_hash_rows, 0);
                    assert_eq!(obs.join_parent_reuse, 9);
                    assert_eq!(obs.join_suffix_probes, 9);
                }
                actual.clear();
                first.consume_shared(record(&probes), context, 4, &mut |page| {
                    next.consume_shared(page, context, 1, &mut |out| {
                        actual.extend(pairs(&out));
                        Ok(())
                    })?;
                    Ok(())
                })?;
                assert_eq!(actual, expected);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn suffixes_share_one_exact_filter_with_the_scan_and_keep_the_prior_selection() {
    use crate::local_primitives::native_relational_probe_filter::{
        ProbeSelection, apply_membership_mask,
    };
    use vortex::mask::Mask;

    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let probes = record(&[
                (Some(10), Some(-2), 1),
                (Some(20), Some(i64::MIN), 2),
                (Some(20), Some(1), 3),
                (None, Some(-2), 4),
                (Some(40), Some(-2), 5),
                (Some(10), None, 6),
                (Some(20), Some(-2), 7),
            ]);
            for column in [0, 1] {
                let root = parent(context, false)?;
                let join = build(&root, column, &values(), context)?;
                let held = context.memory().snapshot().reserved_bytes;
                let remap = |name: &str| match name {
                    "root" => Some("key".to_owned()),
                    "label" => Some("tag".to_owned()),
                    _ => None,
                };
                let probe = join.probe_runtime_filters(context)?[0]
                    .remap(remap)
                    .unwrap();
                let work = join.join_work()?.runtime_filter;
                assert_eq!(
                    (work.considered, work.admitted, work.retained_bytes),
                    (1, 1, 0)
                );
                assert!(
                    probe
                        .with_columns(vec!["id".into(), "key".into()])
                        .admitted_membership(probes.dtype())
                        .is_none()
                );
                assert_eq!(context.memory().snapshot().reserved_bytes, held);
                drop(join);
                drop(root);
                let prior = Mask::from_indices(10, [1, 3, 4, 5, 6, 7, 9]).slice(1..8);
                let ProbeSelection::Complete(selected) =
                    apply_membership_mask(&probes, &[probe], Some(prior), context)?
                else {
                    panic!("sealed signed pair was not admitted");
                };
                assert_eq!(selected.true_count(), 2);
                assert!(selected.value(0) && selected.value(6));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn suffixes_discard_unpublished_state_before_recovering_duplicates_or_skew() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let parent = parent(context, false)?;
            let before = context.memory().snapshot().reserved_bytes;
            for tail in [
                vec![(Some(2540), Some(-2), 901)],
                vec![(None, Some(-2), 902)],
                vec![(Some(2540), None, 903)],
                vec![(Some(30), Some(-2), 904)],
                vec![(Some(2541), Some(-2), 905)],
                (0..9)
                    .map(|i| (Some(2550), Some(i), 1024 + u32::try_from(i).unwrap()))
                    .collect(),
            ] {
                let mut data = values();
                data.extend(tail);
                let next = build(&parent, 0, &data, context)?;
                assert!(next.index.suffixes().is_none());
                assert!(next.index.entry_hash(0).is_some());
                let probes = [
                    (Some(2540), Some(-2), 11),
                    (Some(30), Some(-2), 12),
                    (Some(2550), Some(8), 13),
                    (None, Some(-2), 14),
                    (Some(2540), None, 15),
                ];
                let expected: Vec<_> = probes
                    .iter()
                    .flat_map(|p| {
                        data.iter()
                            .filter(move |r| {
                                r.0.is_some() && r.1.is_some() && p.0 == r.0 && p.1 == r.1
                            })
                            .map(move |r| (Some(u64::from(p.2)), Some(u64::from(r.2))))
                    })
                    .collect();
                let mut actual = Vec::new();
                parent.consume_shared(record(&probes), context, 2, &mut |batch| {
                    next.consume_shared(batch, context, 1, &mut |out| {
                        actual.extend(pairs(&out));
                        Ok(())
                    })?;
                    Ok(())
                })?;
                assert_eq!(actual, expected);
                drop(next);
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn suffixes_decline_before_delivery_under_pressure_and_release_on_cancellation() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let cancel = CancellationToken::default();
    let mut delivered = 0;
    let result = session.with_native_execution_context(&cancel, |context| {
        let root = parent(context, false)?;
        let data = values();
        let next = build(&root, 0, &data, context)?;
        let candidate = prefix(&root, 0, context)?.unwrap();
        let batch = record(&[(Some(10), Some(-2), 11); 4]);
        let memory = context.memory();
        let before = memory.snapshot();
        {
            let _guard = memory.reserve(before.limit_bytes - before.reserved_bytes - 513)?;
            let held = memory.snapshot().reserved_bytes;
            assert!(candidate.complete(next.right_table(), context)?.is_none());
            let returned = root
                .try_adjacent(&next, batch.clone(), context, 4, &mut |_| {
                    panic!("declined position grant published a row")
                })?
                .unwrap();
            assert_eq!(returned.len(), batch.len());
            assert_eq!(memory.snapshot().reserved_bytes, held);
        }
        assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
        root.try_adjacent(&next, batch, context, 1, &mut |_| {
            delivered += 1;
            cancel.cancel();
            Ok(())
        })?;
        Ok(())
    });
    assert!(result.unwrap_err().to_string().contains("cancelled"));
    assert_eq!(delivered, 1);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

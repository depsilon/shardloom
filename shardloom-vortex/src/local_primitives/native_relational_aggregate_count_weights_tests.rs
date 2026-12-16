//! Reduced input and partial ranges share a checked weight update.
use super::*;
use crate::local_primitives::native_relational_aggregate::{Program, count_weights::Origin};

fn filtered(groups: &[i64], pass: i64) -> ArrayRef {
    StructArray::new(
        FieldNames::from(["g", "v", "keep"]),
        vec![
            PrimitiveArray::from_iter(groups.iter().copied()).into_array(),
            PrimitiveArray::from_option_iter(
                groups.iter().map(|&key| (key % 5 != 0).then_some(key)),
            )
            .into_array(),
            BoolArray::from_iter(groups.iter().map(|&key| match (key + pass) % 4 {
                0 => None,
                1 => Some(false),
                _ => Some(true),
            }))
            .into_array(),
        ],
        groups.len(),
        Validity::NonNullable,
    )
    .into_array()
}

#[test]
fn count_weights_merge_filtered_nullable_groups_in_retained_order_across_pages() {
    let mut spec = binding(
        &DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
    );
    spec.measures[0].filter_column = Some("keep".into());
    let program = Program::new(spec);
    assert!(program.mergeable);
    // Small ordinary state and large promoted state must both exchange
    // values with typed state. Non-page-aligned segments also cross pages.
    let large = i64::try_from((1 << 20) / size_of::<State>() + 17).unwrap();
    for groups in [37, large] {
        let left: Vec<_> = (0..groups).collect();
        let right: Vec<_> = (groups / 2..groups + groups / 2).rev().collect();
        let inputs = [filtered(&left, 0), filtered(&right, 1), filtered(&right, 2)];
        let mut keys = Vec::new();
        let mut oracle = BTreeMap::new();
        for (pass, rows) in [(0, &left), (1, &right), (2, &right)] {
            for &key in rows {
                let value = oracle.entry(key).or_insert_with(|| {
                    keys.push(key);
                    0_u64
                });
                if key % 5 != 0 && (key + pass) % 4 >= 2 {
                    *value += 1;
                }
            }
        }
        let expected: Vec<_> = keys
            .iter()
            .map(|&key| (i128::from(key), oracle[&key]))
            .collect();
        assert!(expected.iter().any(|(_, n)| *n == 0));
        for (typed_left, typed_right) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
            let memory = session.memory().clone();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let mut first = program.start(context.memory())?;
                    let mut second = program.start(context.memory())?;
                    first.specialize = typed_left;
                    second.specialize = typed_right;
                    first.consume(&inputs[0], context, 509)?;
                    second.consume(&inputs[1], context, 509)?;
                    second.consume(&inputs[2], context, 509)?;
                    assert_eq!(first.compact.is_some(), typed_left || groups == large);
                    assert_eq!(second.compact.is_some(), typed_right || groups == large);
                    #[cfg(debug_assertions)]
                    let observation =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let merged = first.merge_from(second, context, 509)?;
                    assert_eq!(merged, u64::try_from(groups).unwrap());
                    #[cfg(debug_assertions)]
                    {
                        let work = observation.finish();
                        assert_eq!(work.aggregate_merged_count_weights, merged);
                        assert_eq!(work.aggregate_count_contributions, 0);
                        assert_eq!(work.aggregate_count_updates, 0);
                    }
                    assert_eq!(values(&first, context)?, expected);
                    Ok(())
                })
                .unwrap();
            drop(session);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn count_weights_observe_cancellation_before_the_next_block() {
    let program = Program::new(binding(
        &DType::Primitive(PType::I64, Nullability::NonNullable),
        false,
    ));
    let data = input(PrimitiveArray::from_iter([3_i64]).into_array());
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let mut applied = None;
    let result = session.with_native_execution_context(&token, |context| {
        let mut target = program.start(context.memory())?;
        target.consume(&data, context, 1)?;
        let groups = [0_usize; 2048];
        let weights = (0..groups.len()).map(|i| {
            if i == 1024 {
                token.cancel();
            }
            1
        });
        let result = target.add_count_weights(&groups, weights, Origin::Merge, context);
        applied = Some(target.extract_group_state(0, 0)?.count);
        result
    });
    assert!(result.unwrap_err().to_string().contains("cancel"));
    assert_eq!(applied, Some(1 + 1024));
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn count_weights_preserve_overflow_bounds_and_credit_without_materializing_partials() {
    let program = Program::new(binding(
        &DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
    ));
    let data = input(PrimitiveArray::from_iter([11_i64, 13]).into_array());
    for typed in [false, true] {
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut target = program.start(context.memory())?;
                let mut source = program.start(context.memory())?;
                target.specialize = typed;
                source.specialize = typed;
                target.consume(&data, context, 2)?;
                source.consume(&data, context, 2)?;
                let state = memory.snapshot();
                let held = memory.reserve(state.limit_bytes - state.reserved_bytes)?;
                assert!(
                    target
                        .merge_count_range(&source, usize::MAX, &[0], context)
                        .is_err()
                );
                assert!(
                    target
                        .merge_count_range(&source, 1, &[0, 1], context)
                        .is_err()
                );
                assert!(target.merge_count_range(&source, 0, &[2], context).is_err());
                assert!(
                    target
                        .add_count_weights(&[0, 1], [1].into_iter(), Origin::Input, context)
                        .is_err()
                );
                target.merge_count_range(&source, 1, &[1], context)?;
                drop(held);
                assert_eq!(memory.snapshot().reserved_bytes, state.reserved_bytes);
                source.add_count_weights(
                    &[0],
                    [u64::MAX - 1].into_iter(),
                    Origin::Input,
                    context,
                )?;
                let error = target.merge_from(source, context, 2).unwrap_err();
                assert!(error.to_string().contains("aggregate count overflow"));
                assert_eq!(values(&target, context)?, [(11, 1), (13, 2)]);
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

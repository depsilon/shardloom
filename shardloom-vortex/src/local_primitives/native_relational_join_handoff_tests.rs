//! Only an adjacent, unchanged, fully checked join page may lend its leaves.

use super::*;
use vortex::{array::dtype::DecimalDType, buffer::Buffer};

const KEYS: [Option<i64>; 3] = [Some(1), Some(2), Some(3)];

fn amounts(values: [i128; 3]) -> ArrayRef {
    crate::native_provider_memory::decimal::fixture(
        Buffer::from(values.to_vec()),
        DecimalDType::new(2, 0),
        Validity::NonNullable,
    )
}

fn sealed(
    context: &NativeExecutionContext<'_>,
    keys: &[Option<i64>],
    hidden: bool,
) -> Result<Join<'static>> {
    let mut binding = signed_spec(Kind::Inner);
    binding.fields[0] = ("id".to_owned(), amounts([0; 3]).dtype().clone());
    let key = (
        "key".to_owned(),
        DType::Primitive(PType::I64, Nullability::Nullable),
    );
    binding.fields.push(key.clone());
    binding.columns.push((Side::Left, "key".into()));
    binding.retained = Some(vec![!hidden, true, true]);
    let mut join = Join::new(&binding, context.memory())?;
    join.build(signed_input(keys, 20, 0), context, 4)?;
    join.into_shared(&[key], context)
}

fn values(output: &ArrayRef, context: &NativeExecutionContext<'_>) -> Vec<i128> {
    let mut execution = context.native_session().create_execution_ctx();
    (0..output.len())
        .map(|row| {
            output
                .execute_scalar(row, &mut execution)
                .unwrap()
                .as_decimal()
                .decimal_value()
                .unwrap()
                .cast::<i128>()
                .unwrap()
        })
        .collect()
}

#[test]
fn adjacent_joins_lend_exact_checked_columns_through_hidden_and_visible_consumers() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let mut held = None;
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let producer = sealed(context, &KEYS, false)?;
            let consumer = sealed(context, &[KEYS[2], KEYS[0], KEYS[1]], false)?;
            let hidden = sealed(context, &KEYS, true)?;
            let input = probe(&KEYS, amounts([42, -7, 0]));
            #[cfg(debug_assertions)]
            let work = native_relational_observation::Session::start();
            let rows = producer.consume_chain(input, None, context, 4, &mut |first| {
                let original = logical_field_from_native_array(first.page(), "id")?;
                assert_eq!(values(&original, context), [42, -7, 0]);
                let rows = consumer.consume_chain(
                    first.page().clone(),
                    Some(&first),
                    context,
                    4,
                    &mut |second| {
                        let amount = logical_field_from_native_array(second.page(), "id")?;
                        assert!(ArrayRef::ptr_eq(&original, &amount));
                        held = Some(amount);
                        assert_eq!(
                            hidden.consume_chain(
                                second.page().clone(),
                                Some(&second),
                                context,
                                4,
                                &mut |last| {
                                    assert!(
                                        logical_field_from_native_array(last.page(), "id").is_err()
                                    );
                                    Ok(())
                                }
                            )?,
                            3
                        );
                        Ok(())
                    },
                )?;
                assert_eq!(rows, 3);
                Ok(())
            })?;
            assert_eq!(rows, 3);
            #[cfg(debug_assertions)]
            {
                let counts = work.finish();
                assert_eq!(counts.join_inherited_cells, 12);
                assert_eq!(counts.join_inherited_decimal_cells, 6);
                assert_eq!(counts.join_inherited_hidden_cells, 3);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(held);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn partial_duplicate_and_equal_length_substitute_pages_cannot_use_a_prior_proof() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let producer = sealed(context, &KEYS, false)?;
            let input = probe(&KEYS, amounts([42, -7, 0]));
            producer.consume_chain(input, None, context, 4, &mut |first| {
                let original = logical_field_from_native_array(first.page(), "id")?;
                for (build, limit, replacement, expected) in [
                    (&KEYS[..], 2, false, vec![42, -7, 0]),
                    (&KEYS[1..], 4, false, vec![-7, 0]),
                    (&[Some(1), Some(1), Some(3)][..], 4, false, vec![42, 42, 0]),
                    (&KEYS[..], 4, true, vec![0, -7, 42]),
                ] {
                    let join = sealed(context, build, false)?;
                    let page = if replacement {
                        probe(&KEYS, amounts([0, -7, 42]))
                    } else {
                        first.page().clone()
                    };
                    let mut seen = Vec::new();
                    #[cfg(debug_assertions)]
                    let work = native_relational_observation::Session::start();
                    join.consume_chain(page, Some(&first), context, limit, &mut |output| {
                        let column = logical_field_from_native_array(output.page(), "id")?;
                        assert!(!ArrayRef::ptr_eq(&original, &column));
                        seen.extend(values(&column, context));
                        Ok(())
                    })?;
                    assert_eq!(seen, expected);
                    #[cfg(debug_assertions)]
                    assert_eq!(work.finish().join_inherited_cells, 0);
                }
                let hidden = sealed(context, &KEYS, true)?;
                let error = hidden
                    .consume_chain(
                        probe(&KEYS, amounts([0, 1, 999])),
                        Some(&first),
                        context,
                        4,
                        &mut |_| panic!("invalid hidden decimal reached a consumer"),
                    )
                    .unwrap_err();
                assert!(error.to_string().contains("precision"), "{error}");
                Ok(())
            })?;
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn a_different_grant_copies_the_exact_page_and_owns_its_credits() {
    let first_session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let next_session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let (first_grant, next_grant) = (
        first_session.memory().clone(),
        next_session.memory().clone(),
    );
    let mut held = None;
    first_session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let producer = sealed(context, &KEYS, false)?;
            producer.consume_chain(
                probe(&KEYS, amounts([2, 4, 7])),
                None,
                context,
                4,
                &mut |first| {
                    let original = logical_field_from_native_array(first.page(), "id")?;
                    next_session.with_native_execution_context(
                        &CancellationToken::default(),
                        |other| {
                            let consumer = sealed(other, &KEYS, false)?;
                            consumer.consume_chain(
                                first.page().clone(),
                                Some(&first),
                                other,
                                4,
                                &mut |next| {
                                    let copy = logical_field_from_native_array(next.page(), "id")?;
                                    assert!(!ArrayRef::ptr_eq(&copy, &original));
                                    assert_eq!(values(&copy, other), [2, 4, 7]);
                                    held = Some(copy);
                                    Ok(())
                                },
                            )?;
                            Ok(())
                        },
                    )
                },
            )?;
            Ok(())
        })
        .unwrap();
    drop((first_session, next_session));
    assert_eq!(first_grant.snapshot().reserved_bytes, 0);
    assert!(next_grant.snapshot().reserved_bytes > 0);
    drop(held);
    assert_eq!(next_grant.snapshot().reserved_bytes, 0);
}

#[test]
fn cancellation_before_the_next_probe_releases_every_join_credit() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let memory = session.memory().clone();
    let result = session.with_native_execution_context(&token, |context| {
        let producer = sealed(context, &KEYS, false)?;
        let consumer = sealed(context, &KEYS, false)?;
        producer.consume_chain(
            probe(&KEYS, amounts([2, 4, 8])),
            None,
            context,
            4,
            &mut |first| {
                token.cancel();
                consumer.consume_chain(
                    first.page().clone(),
                    Some(&first),
                    context,
                    4,
                    &mut |_| panic!("cancelled before the next probe"),
                )?;
                Ok(())
            },
        )
    });
    assert!(result.unwrap_err().to_string().contains("cancel"));
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

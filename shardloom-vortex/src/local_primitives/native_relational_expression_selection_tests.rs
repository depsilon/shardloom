//! A lazy expression must evaluate only live coordinates and own its result.

use super::*;
#[cfg(debug_assertions)]
use crate::local_primitives::native_relational_observation::Session as Observer;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::arrays::{BoolArray, Primitive, PrimitiveArray, VarBinViewArray};

fn column(name: &str, array: &ArrayRef) -> Expression {
    Expression::new(array.dtype().clone(), Kind::Column(name.into()))
}

#[test]
fn lazy_guard_keeps_an_unguarded_or_contiguous_subquery_inside_a_small_grant() {
    use crate::local_primitives::native_relational_subquery::{Kind as QueryKind, Spec};

    let count = 8192;
    let flags = BoolArray::from_iter(
        (0..count).map(|row| if row < 2048 { None } else { Some(row >= 6144) }),
    )
    .into_array();
    let input = StructArray::from_fields(&[("skip", flags.clone())])
        .unwrap()
        .into_array();
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for guard in [
        Some(Expression::new(
            flags.dtype().clone(),
            Kind::Unary(UnaryOp::Not, Box::new(column("skip", &flags))),
        )),
        None,
    ] {
        let spec = Spec {
            kind: QueryKind::Exists,
            guard,
            fields: vec![],
            retained: None,
            left_keys: vec![],
            right_keys: vec![],
            correlation: 0,
            negated: false,
        };
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let available = memory.snapshot();
                let _pressure = memory
                    .reserve(available.limit_bytes - available.reserved_bytes - (24 << 10))?;
                let baseline = memory.snapshot().reserved_bytes;
                let selected = spec.selected_rows(&input, context)?;
                assert_eq!(memory.snapshot().reserved_bytes, baseline);
                let expected = if spec.guard.is_some() {
                    2048..6144
                } else {
                    0..count
                };
                assert!(selected.iter().eq(expected));
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn lazy_case_uses_shifted_bits_and_removes_hidden_true_values() {
    use vortex::buffer::BitBuffer;
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let n = 217;
    let bits = BitBuffer::from_iter((0..n).map(|i| i % 7 != 2));
    let valid = BoolArray::from_iter((0..n).map(|i| i % 3 != 1)).into_array();
    for (validity, nullable) in [
        (Validity::NonNullable, false),
        (Validity::Array(valid), true),
    ] {
        let array = BoolArray::new(bits.clone(), validity)
            .into_array()
            .slice(5..204)
            .unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mask = true_mask(&array, context)?;
                assert_eq!(mask.len(), array.len());
                for row in 0..mask.len() {
                    let source = row + 5;
                    assert_eq!(
                        mask.value(row),
                        source % 7 != 2 && (!nullable || source % 3 != 1)
                    );
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn lazy_case_uses_only_gapped_coordinates_and_restores_nullable_condition_order() {
    for flags in [
        vec![],
        vec![Some(true); 5],
        vec![None; 5],
        vec![None, Some(false), Some(true), Some(true), Some(true)],
        vec![Some(true), Some(true), Some(false), None, Some(false)],
        vec![Some(true), None, Some(true), Some(false), Some(true)],
    ] {
        let n = flags.len();
        let condition = BoolArray::from_iter(flags.iter().copied()).into_array();
        let yes = VarBinViewArray::from_iter_str((0..n).map(|i| format!("yes-{i}"))).into_array();
        let no = VarBinViewArray::from_iter_str((0..n).map(|i| format!("no-{i}"))).into_array();
        let expr = Expression::new(
            yes.dtype().clone(),
            Kind::Conditional(
                Box::new(column("guard", &condition)),
                Box::new(column("a", &yes)),
                Box::new(column("b", &no)),
            ),
        );
        let input = StructArray::from_fields(&[
            ("guard", condition),
            ("a", yes.clone()),
            ("b", no.clone()),
        ])
        .unwrap()
        .into_array();
        let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let result = session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                #[cfg(debug_assertions)]
                let work = Observer::start();
                let output = expr.evaluate(&input, context)?;
                #[cfg(debug_assertions)]
                {
                    // Alternating branches take n positions in total, then restore
                    // n more. Both operate on a source small enough for u16.
                    let gaps = flags
                        .windows(2)
                        .filter(|pair| (pair[0] == Some(true)) != (pair[1] == Some(true)))
                        .count();
                    let work = work.finish();
                    assert_eq!(
                        work.take_index_bytes,
                        if gaps > 1 { 4 * n as u64 } else { 0 },
                        "{flags:?}"
                    );
                    if gaps <= 1 {
                        assert_eq!(work.local_selection_capacity_bytes, 0);
                    }
                }
                assert_eq!(output.len(), n);
                let mut execution = context.native_session().create_execution_ctx();
                for (row, flag) in flags.iter().enumerate() {
                    let expected = if *flag == Some(true) { &yes } else { &no };
                    assert_eq!(
                        output
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?,
                        expected
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?
                    );
                }
                Ok(output)
            })
            .unwrap();
        drop((input, session));
        if n != 0 {
            assert!(memory.snapshot().reserved_bytes > 0);
        }
        drop(result);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn lazy_case_uses_a_boolean_mask_and_rejects_only_a_live_bad_cast() {
    let flags =
        BoolArray::from_iter([Some(true), None, Some(false), Some(true), Some(false)]).into_array();
    let guard = Expression::new(
        flags.dtype().clone(),
        Kind::Unary(UnaryOp::Not, Box::new(column("skip", &flags))),
    );
    assert!(guard.filter_recipe().is_some());
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let cast = |name: &str| {
        Expression::new(
            dtype.clone(),
            Kind::Cast {
                input: Box::new(Expression::new(
                    DType::Utf8(Nullability::NonNullable),
                    Kind::Column(name.into()),
                )),
                tolerant: false,
                temporal: None,
            },
        )
    };
    let expression = Expression::new(
        dtype.clone(),
        Kind::Conditional(Box::new(guard), Box::new(cast("yes")), Box::new(cast("no"))),
    );
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for last in ["5", "bad", "5"] {
        let batch = StructArray::from_fields(&[
            ("skip", flags.clone()),
            (
                "yes",
                VarBinViewArray::from_iter_str(["bad", "bad", "3", "bad", last]).into_array(),
            ),
            (
                "no",
                VarBinViewArray::from_iter_str(["1", "2", "bad", "4", "bad"]).into_array(),
            ),
        ])
        .unwrap()
        .into_array();
        let evaluated =
            session.with_native_execution_context(&CancellationToken::default(), |context| {
                #[cfg(debug_assertions)]
                let work = Observer::start();
                let output = expression.evaluate(&batch, context)?;
                #[cfg(debug_assertions)]
                assert_eq!(work.finish().predicate_boolean_rows, 0);
                let mut execution = context.native_session().create_execution_ctx();
                for row in 0..batch.len() {
                    assert_eq!(
                        output
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?
                            .as_primitive()
                            .as_::<i64>(),
                        Some(i64::try_from(row).unwrap() + 1)
                    );
                }
                Ok(())
            });
        if last == "bad" {
            assert!(
                evaluated
                    .unwrap_err()
                    .to_string()
                    .contains("value cannot be converted")
            );
        } else {
            evaluated.unwrap();
        }
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn lazy_coalesce_uses_parent_validity_and_the_original_source_row_for_every_operand() {
    use vortex::array::dtype::FieldNames;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let n = 33;
    let make = |operand: usize| {
        let valid = |row: usize| row % 4 == operand;
        StructArray::new(
            FieldNames::from(["x"]),
            vec![
                PrimitiveArray::from_iter((0..n).map(|row| {
                    if valid(row) {
                        f64::from(u32::try_from(operand * 100 + row).unwrap())
                    } else {
                        f64::NAN
                    }
                }))
                .into_array(),
            ],
            n,
            Validity::from_iter((0..n).map(valid)),
        )
        .into_array()
    };
    let [a, b, c, empty] = [make(0), make(1), make(2), make(4)];
    let batch = StructArray::from_fields(&[
        ("a", a.clone()),
        ("b", b.clone()),
        ("c", c.clone()),
        ("empty", empty.clone()),
    ])
    .unwrap()
    .into_array();
    for (operands, expected) in [
        (vec!["empty", "a", "empty", "b", "c"], [&a, &b, &c, &empty]),
        (vec!["empty", "empty"], [&empty; 4]),
        (vec!["empty", "c"], [&empty, &empty, &c, &empty]),
    ] {
        let expression = Expression::new(
            a.dtype().clone(),
            Kind::Coalesce(operands.into_iter().map(|name| column(name, &a)).collect()),
        );
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let result = expression.evaluate(&batch, context)?;
                assert_eq!(result.dtype(), a.dtype());
                let mut execution = context.native_session().create_execution_ctx();
                for row in 0..n {
                    assert_eq!(
                        result
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?,
                        expected[row % 4]
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?
                    );
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn lazy_case_uses_checked_scratch_and_releases_it_after_denial_or_cancellation() {
    let count = 4097;
    let guard =
        BoolArray::from_iter((0..count).map(|row: usize| row.is_multiple_of(2))).into_array();
    let left = VarBinViewArray::from_iter_str((0..count).map(|_| "left")).into_array();
    let right = VarBinViewArray::from_iter_str((0..count).map(|_| "right")).into_array();
    let expression = Expression::new(
        left.dtype().clone(),
        Kind::Conditional(
            Box::new(column("guard", &guard)),
            Box::new(column("a", &left)),
            Box::new(column("b", &right)),
        ),
    );
    let input = StructArray::from_fields(&[("guard", guard), ("a", left), ("b", right)])
        .unwrap()
        .into_array();
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for cancelled in [false, true] {
        let token = CancellationToken::default();
        let error = session
            .with_native_execution_context(&token, |context| {
                let before = memory.snapshot();
                let _hold = if cancelled {
                    token.cancel();
                    None
                } else {
                    Some(memory.reserve(before.limit_bytes - before.reserved_bytes - 2048)?)
                };
                expression.evaluate(&input, context)
            })
            .unwrap_err();
        assert!(
            error.to_string().contains(if cancelled {
                "cancel"
            } else {
                "memory reservation denied"
            }),
            "{error}"
        );
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        let output = session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                expression.evaluate(&input, context)
            })
            .unwrap();
        assert_eq!(output.len(), count);
        drop(output);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn lazy_coalesce_keeps_a_complete_later_operand_under_a_tight_grant() {
    let count = 32_768_usize;
    let empty = PrimitiveArray::from_option_iter((0..count).map(|_| None::<i64>)).into_array();
    let value = PrimitiveArray::from_iter(0..i64::try_from(count).unwrap()).into_array();
    let expression = Expression::new(
        value.dtype().clone(),
        Kind::Coalesce(vec![
            column("empty", &empty),
            column("value", &value),
            column("must_not_run", &value),
        ]),
    );
    let input = StructArray::from_fields(&[("empty", empty), ("value", value)])
        .unwrap()
        .into_array();
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let result = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let before = memory.snapshot();
            let pressure =
                memory.reserve(before.limit_bytes - before.reserved_bytes - (384 << 10))?;
            #[cfg(debug_assertions)]
            let work = Observer::start();
            let result = expression.evaluate(&input, context)?;
            #[cfg(debug_assertions)]
            assert_eq!(work.finish().take_index_bytes, 0);
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            drop(pressure);
            Ok(result)
        })
        .unwrap();
    drop((session, input));
    assert!(memory.snapshot().reserved_bytes > 0);
    assert_eq!(
        result.as_opt::<Primitive>().unwrap().as_slice::<i64>()[count - 1],
        32_767
    );
    drop(result);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn lazy_coalesce_concatenates_source_prefixes_and_can_still_restore_late_gaps() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for scattered in [false, true] {
        for final_missing in [false, true] {
            let row_count = 12_usize;
            let source = |row: usize| match row {
                0..4 => Some(0),
                4..7 => Some(1),
                7..10 if !scattered || row != 8 => Some(2),
                _ => (!final_missing).then_some(3),
            };
            let make = |operand: usize| {
                PrimitiveArray::from_option_iter((0..row_count).map(|row| {
                    (source(row) == Some(operand)).then_some((100 * operand + row) as u64)
                }))
                .into_array()
            };
            let [first, second, third, last, empty] = [make(0), make(1), make(2), make(3), make(4)];
            let expr = Expression::new(
                first.dtype().clone(),
                Kind::Coalesce(
                    ["a", "b", "empty", "c", "d"]
                        .into_iter()
                        .map(|name| column(name, &first))
                        .collect(),
                ),
            );
            let input = StructArray::from_fields(&[
                ("a", first),
                ("b", second),
                ("empty", empty),
                ("c", third),
                ("d", last),
            ])
            .unwrap()
            .into_array();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    #[cfg(debug_assertions)]
                    let work = Observer::start();
                    let result = expr.evaluate(&input, context)?;
                    #[cfg(debug_assertions)]
                    {
                        let work = work.finish();
                        assert_eq!(
                            work.take_index_bytes,
                            if scattered {
                                // One three-row take, then restore the twelve rows.
                                (row_count as u64 + 3) * 2
                            } else {
                                0
                            }
                        );
                        if !scattered {
                            assert_eq!(work.local_selection_capacity_bytes, 0);
                        }
                    }
                    let mut execution = context.native_session().create_execution_ctx();
                    for row in 0..row_count {
                        let value = result
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?;
                        assert_eq!(
                            value.as_primitive().as_::<u64>(),
                            source(row).map(|op| (100 * op + row) as u64)
                        );
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn lazy_coalesce_uses_the_source_extent_of_each_take_and_restoration() {
    // The first two sizes straddle the width boundary for the concatenated
    // branches. The original input crosses it only at the final size.
    for n in [49_152usize, 49_153, 65_536, 65_537] {
        let first = PrimitiveArray::from_option_iter(
            (0..n).map(|i| (!i.is_multiple_of(3)).then_some(i as u64)),
        )
        .into_array();
        let second = PrimitiveArray::from_option_iter(
            (0..n).map(|i| (!i.is_multiple_of(6)).then_some(i as u64 + 100_000)),
        )
        .into_array();
        let expr = Expression::new(
            first.dtype().clone(),
            Kind::Coalesce(vec![column("a", &first), column("b", &second)]),
        );
        let input = StructArray::from_fields(&[("a", first), ("b", second)])
            .unwrap()
            .into_array();
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                #[cfg(debug_assertions)]
                let work = Observer::start();
                let result = expr.evaluate(&input, context)?;
                #[cfg(debug_assertions)]
                {
                    let missing = n.div_ceil(3);
                    let source_width = if n <= 65_536 { 2 } else { 4 };
                    let restore_width = if n + missing <= 65_536 { 2 } else { 4 };
                    assert_eq!(
                        work.finish().take_index_bytes,
                        (n * restore_width + missing * source_width) as u64,
                        "source {n}, concatenated {}",
                        n + missing,
                    );
                }
                let mut execution = context.native_session().create_execution_ctx();
                for i in 0..n {
                    let expected = match i % 6 {
                        0 => None,
                        3 => Some(i as u64 + 100_000),
                        _ => Some(i as u64),
                    };
                    assert_eq!(
                        result
                            .execute_scalar(i, &mut execution)
                            .map_err(vortex_error)?
                            .as_primitive()
                            .as_::<u64>(),
                        expected
                    );
                }
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

//! A range prefix is an optimization of grouping, never of value checks.
use super::*;
use crate::relational_query::VortexRelationalNullOrder as Nulls;
use vortex::array::arrays::{DictArray, VarBinViewArray};

fn batch(start: i64, codes: [Option<u8>; 64]) -> ArrayRef {
    let labels = VarBinViewArray::from_iter_nullable_str([Some("α"), None, Some("α"), Some("b")]);
    let text = DictArray::try_new(
        PrimitiveArray::from_option_iter(codes.iter().copied()).into_array(),
        labels.into_array(),
    )
    .unwrap()
    .into_array();
    StructArray::from_fields(&[
        ("label", text),
        (
            "id",
            PrimitiveArray::from_iter((start..).take(codes.len())).into_array(),
        ),
    ])
    .unwrap()
    .into_array()
}

fn binding(
    context: &NativeExecutionContext<'_>,
    leading: usize,
    nulls: Option<Nulls>,
) -> Result<Program> {
    let groups = vec![
        ("label".into(), DType::Utf8(Nullability::Nullable)),
        (
            "id".into(),
            DType::Primitive(PType::I64, Nullability::NonNullable),
        ),
    ];
    let count = measure(Function::Count, None);
    let mut fields = groups.clone();
    fields.push(("total".into(), count.dtype.clone()));
    let mut program = Program::new(Spec {
        fields,
        groups: groups.into(),
        group_names: vec!["label".into(), "id".into()].into(),
        measures: vec![count],
    });
    let mut order = ReservedVec::new(context.memory())?;
    for slot in [leading, 1 - leading] {
        order.push(OrderColumn {
            slot,
            descending: false,
            nulls,
        })?;
    }
    program.prefix = Some(CompletedPrefix {
        limit: 4,
        order: Arc::new(order),
    });
    Ok(program)
}

fn check_text_order(
    array: &ArrayRef,
    expected: &[Option<&str>],
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    use vortex::array::VortexSessionExecute as _;
    let memory = context.memory();
    let mut execution = context.native_session().create_execution_ctx();
    let KeyColumn::Variable(values) =
        KeyColumn::for_membership(array, &mut execution, memory, context.cancellation())?
    else {
        panic!("expected text")
    };
    for pressure in [false, true] {
        let before = memory.snapshot();
        let grant = if pressure {
            Some(memory.reserve(before.limit_bytes - before.reserved_bytes)?)
        } else {
            None
        };
        for descending in [false, true] {
            for nulls in [Nulls::First, Nulls::Last] {
                let order = OrderColumn {
                    slot: 0,
                    descending,
                    nulls: Some(nulls),
                };
                let mut visited = 0;
                #[cfg(debug_assertions)]
                let observation =
                    crate::local_primitives::native_relational_observation::Session::start();
                text::visit(
                    &values,
                    Some("a"),
                    &order,
                    array.len(),
                    context,
                    |row, cmp| {
                        assert_eq!(row, visited);
                        assert_eq!(cmp, order.compare(expected[row], Some("a"), Ord::cmp)?);
                        visited += 1;
                        Ok(())
                    },
                )?;
                assert_eq!(visited, expected.len());
                #[cfg(debug_assertions)]
                {
                    let cached = array.is::<vortex::array::arrays::Dict>() && !pressure;
                    let lookups = observation.finish().variable_key_indices;
                    assert_eq!(lookups, if cached { 0 } else { visited as u64 });
                }
            }
        }
        drop(grant);
        assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
    }
    Ok(())
}

#[test]
fn text_bound_uses_checked_positions_once_and_preserves_lexicographic_order_under_pressure() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let labels = [
        Some("β"),
        Some("a\0"),
        None,
        Some("a"),
        Some("東京 long label λ"),
    ];
    let codes = [
        Some(4_u8),
        None,
        Some(0),
        Some(1),
        Some(3),
        Some(2),
        Some(3),
        Some(1),
    ];
    let dictionary = DictArray::try_new(
        PrimitiveArray::from_option_iter(codes).into_array(),
        VarBinViewArray::from_iter_nullable_str(labels).into_array(),
    )
    .unwrap()
    .into_array();
    let expected = codes.map(|i| i.and_then(|at| labels[usize::from(at)]));
    let plain = VarBinViewArray::from_iter_nullable_str(expected).into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            check_text_order(&dictionary, &expected, context)?;
            check_text_order(&plain, &expected, context)
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn mixed_bound_preserves_bad_codes_even_behind_a_losing_leading_key() {
    for leading in [0, 1] {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut program = binding(context, leading, Some(Nulls::Last))?;
                let mut errors = vec![];
                for _ in 0..2 {
                    let mut state = program.start(context.memory())?;
                    state.consume_batch(&batch(0, [Some(3); 64]), context, 64, false)?;
                    let mut codes = [Some(0); 64];
                    codes[63] = Some(9);
                    errors.push(
                        state
                            .consume_batch(&batch(600, codes), context, 64, false)
                            .unwrap_err()
                            .to_string(),
                    );
                    program.prefix = None;
                }
                assert_eq!(errors[0], errors[1]);
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn mixed_bound_honors_null_codes_equal_labels_and_a_late_better_key() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for nulls in [Some(Nulls::First), Some(Nulls::Last), None] {
                let program = binding(context, 0, nulls)?;
                let mut state = program.start(context.memory())?;
                let initial = batch(0, [Some(0); 64]);
                state.consume_batch(&initial, context, 64, false)?;
                let overlap = batch(0, [Some(2); 64]);
                state.consume_batch(&overlap, context, 64, false)?;
                let mut codes = [Some(0); 64];
                codes[0] = Some(3);
                codes[1] = Some(1);
                codes[2] = None;
                state.consume_batch(&batch(-50, codes), context, 64, false)?;
                let state = program.seal_range(state, context, 2)?;
                let table = state.groups.as_ref().unwrap().table();
                if nulls.is_none() {
                    assert!(
                        table.rows() > 4,
                        "unspecified NULL order must reach the output validator"
                    );
                    continue;
                }
                assert_eq!(table.rows(), 4);
                let counts = state.completed_counts(0)?;
                assert_eq!((0..4).map(|i| counts.at(i)).sum::<u64>(), 4);
                assert_eq!(
                    (0..4).filter(|&i| table.key_is_null(i, 0).unwrap()).count(),
                    if nulls == Some(Nulls::First) { 2 } else { 0 }
                );
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn sealing_a_mixed_range_without_credit_keeps_the_original_state() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let failure = session
        .with_native_execution_context(&token, |context| {
            let program = binding(context, 0, Some(Nulls::Last))?;
            let mut state = program.start(context.memory())?;
            state.consume_batch(&batch(0, [Some(0); 64]), context, 64, false)?;
            let before = memory.snapshot();
            let blocked = memory.reserve(before.limit_bytes - before.reserved_bytes - 1)?;
            let state = program.seal_range(state, context, 8)?;
            assert_eq!(state.groups.as_ref().unwrap().rows(), 64);
            drop(blocked);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            token.cancel();
            program.seal_range(state, context, 8).map(drop)
        })
        .unwrap_err();
    assert!(failure.to_string().contains("cancel"));
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

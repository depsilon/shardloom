//! Conservative filtering at the transfer boundary of an earlier join.
use super::*;
use crate::local_primitives::native_payload;
use crate::local_primitives::native_relational_probe_filter::{
    ProbeRuntimeFilter, apply_membership_mask,
};
use vortex::{
    array::{
        ArrayParts,
        arrays::{VarBin, VarBinArray},
        dtype::DecimalDType,
    },
    encodings::decimal_byte_parts::DecimalByteParts,
};

fn restriction(context: &NativeExecutionContext<'_>) -> Result<ProbeRuntimeFilter> {
    let mut downstream = spec(Kind::Inner);
    downstream.left_keys = vec!["id".into()];
    let mut join = Join::new(&downstream, context.memory())?;
    join.build(input(&[Some(11), None], &[8, 9]), context, 2)?;
    join.finish_build(None, context)?;
    let mut filters = join.probe_runtime_filters(context)?;
    assert_eq!(filters.len(), 1);
    Ok(filters.remove(0))
}

#[test]
fn output_filter_keeps_possible_positions_in_duplicate_order_across_batches() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let filter = restriction(context)?;
            let binding = spec(Kind::Inner);
            let mut join = Join::new(&binding, context.memory())?;
            let mut expected = vec![];
            for start in [0, 10, 0] {
                let ids: Vec<_> = (start..start + 8).chain([11]).collect();
                let right = input(&[Some(7); 9], &ids);
                let possible =
                    apply_membership_mask(&right, std::slice::from_ref(&filter), None, context)?
                        .into_mask();
                expected.extend(
                    ids.into_iter()
                        .enumerate()
                        .filter_map(|(i, id)| possible.value(i).then_some(u64::from(id))),
                );
                join.build(right, context, 3)?;
            }
            assert!(expected.len() < 13);
            assert_eq!(expected.iter().filter(|&&v| v == 11).count(), 4);
            join.finish_build(None, context)?;
            join.restrict_output(&filter, context)?;
            assert!(matches!(join.coverage, Some(Coverage::Possible(_))));
            let join = join.into_shared(&[], context)?;
            #[cfg(debug_assertions)]
            let counters = crate::local_primitives::native_relational_observation::Session::start();
            for rows in [1, 4, 64] {
                let mut got = vec![];
                join.consume_shared(
                    input(&[Some(7), None, Some(7)], &[4, 5, 6]),
                    context,
                    rows,
                    &mut |out| {
                        got.extend(pairs(&out));
                        Ok(())
                    },
                )?;
                assert_eq!(
                    got,
                    [4, 6]
                        .into_iter()
                        .flat_map(|id| expected.iter().map(move |&v| (Some(id), Some(v))))
                        .collect::<Vec<_>>()
                );
            }
            #[cfg(debug_assertions)]
            assert_eq!(
                counters.finish().join_output_rejections,
                6 * (27 - expected.len() as u64)
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn output_filter_validates_even_the_rejected_hidden_text() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let filter = restriction(context)?;
            let mut binding = spec(Kind::Inner);
            binding.retained = Some(vec![false, true]);
            binding.fields[0].1 = DType::Utf8(Nullability::NonNullable);
            let mut join = Join::new(&binding, context.memory())?;
            let ids: Vec<u32> = (0..32).collect();
            let right = input(&(0..32).map(Some).collect::<Vec<_>>(), &ids);
            let possible =
                apply_membership_mask(&right, std::slice::from_ref(&filter), None, context)?
                    .into_mask();
            let missing = (0..32).find(|&i| !possible.value(i)).unwrap();
            let mut reference = Join::new(&binding, context.memory())?;
            reference.build(right.clone(), context, 32)?;
            join.build(right, context, 32)?;
            join.finish_build(None, context)?;
            join.restrict_output(&filter, context)?;
            assert!(matches!(join.coverage, Some(Coverage::Possible(_))));
            let binary = VarBinArray::from(vec![&b"ok"[..], &b"\xff"[..]]);
            let slots = binary.slots().iter().cloned().collect();
            let text = VarBinArray::try_from_parts(ArrayParts::new(
                VarBin,
                DType::Utf8(Nullability::NonNullable),
                2,
                binary.into_data(),
                slots,
            ))
            .unwrap()
            .into_array();
            let left = StructArray::try_new(
                FieldNames::from(["key", "id"]),
                vec![
                    PrimitiveArray::from_option_iter([Some(11_u64), Some(missing as u64)])
                        .into_array(),
                    text,
                ],
                2,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            let original = reference
                .consume(left.clone(), context, 8, &mut |_| {
                    panic!("invalid reference input was emitted")
                })
                .unwrap_err();
            let error = join
                .consume(left, context, 8, &mut |_| {
                    panic!("invalid input was emitted")
                })
                .unwrap_err();
            assert!(original.to_string().contains("utf-8"), "{original}");
            assert_eq!(error.to_string(), original.to_string());
            Ok(())
        })
        .unwrap();
}

#[test]
fn output_filter_declines_preserving_joins_and_dense_domains() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let filter = restriction(context)?;
            for kind in [Kind::Left, Kind::Right, Kind::Full, Kind::Inner] {
                let binding = spec(kind);
                let mut join = Join::new(&binding, context.memory())?;
                let ids = if kind == Kind::Inner {
                    [11; 4]
                } else {
                    [1, 2, 3, 11]
                };
                join.build(input(&[Some(1); 4], &ids), context, 4)?;
                join.finish_build(None, context)?;
                join.restrict_output(&filter, context)?;
                assert!(!matches!(join.coverage, Some(Coverage::Possible(_))));
                assert_eq!(
                    matches!(join.coverage, Some(Coverage::Matched(_))),
                    matches!(kind, Kind::Right | Kind::Full)
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn cancelled_output_filter_never_publishes_a_partial_selection() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let memory = session.memory().clone();
    let result = session.with_native_execution_context(&token, |context| {
        let filter = restriction(context)?;
        let binding = spec(Kind::Inner);
        let mut join = Join::new(&binding, context.memory())?;
        join.build(input(&[Some(1); 4], &[1, 2, 11, 3]), context, 4)?;
        join.finish_build(None, context)?;
        token.cancel();
        let result = join.restrict_output(&filter, context);
        assert!(join.coverage.is_none());
        result
    });
    assert!(result.is_err());
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn coefficient_proof_requires_the_entire_physical_domain_to_fit() {
    let make = |precision| {
        DecimalByteParts::try_new(
            PrimitiveArray::from_iter([i32::MIN, 0, i32::MAX]).into_array(),
            DecimalDType::new(precision, 2),
        )
        .unwrap()
        .into_array()
    };
    assert!(native_payload::narrow_coefficients(&make(15)));
    assert!(native_payload::narrow_coefficients(&make(10)));
    assert!(!native_payload::narrow_coefficients(&make(9)));
    let nullable = DecimalByteParts::try_new(
        PrimitiveArray::from_option_iter([Some(1_i32), None]).into_array(),
        DecimalDType::new(15, 2),
    )
    .unwrap()
    .into_array();
    assert!(!native_payload::narrow_coefficients(&nullable));
}

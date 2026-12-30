use super::super::{Program, compact_tests::measure};
use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    IntoArray as _, VortexSessionExecute as _,
    arrays::{PrimitiveArray, StructArray},
    dtype::FieldNames,
    scalar::Scalar,
    validity::Validity,
};

fn binding() -> Spec {
    let signed = DType::Primitive(PType::I64, Nullability::Nullable);
    let groups = vec![("zone".to_owned(), signed.clone())];
    let mut fields = groups.clone();
    let mut measures = Vec::new();
    for (name, function) in [
        ("rows", Function::Count),
        ("present", Function::Count),
        ("sum", Function::Sum),
        ("avg", Function::Avg),
        ("least", Function::Min),
        ("greatest", Function::Max),
    ] {
        let mut m = measure(function, (name != "rows").then_some("amount"));
        if function != Function::Count {
            m.input_ptype = Some(PType::I64);
        }
        if matches!(function, Function::Min | Function::Max) {
            m.dtype = signed.clone();
        }
        fields.push((name.to_owned(), m.dtype.clone()));
        measures.push(m);
    }
    Spec {
        fields,
        groups: groups.into(),
        group_names: vec!["zone".into()].into(),
        measures,
    }
}

fn page(rows: usize, key: impl Fn(usize) -> Option<i64>) -> ArrayRef {
    let zone = PrimitiveArray::from_option_iter((0..rows).map(&key));
    let amount = PrimitiveArray::from_option_iter((0..rows).map(|row| {
        if key(row) == Some(-3) || row.is_multiple_of(11) {
            return None;
        }
        Some(match row % 5 {
            1 => i64::MAX,
            2 => i64::MIN,
            _ => i64::try_from(row).unwrap() - 172,
        })
    }));
    StructArray::new(
        FieldNames::from(["zone", "amount"]),
        vec![zone.into_array(), amount.into_array()],
        rows,
        Validity::NonNullable,
    )
    .into_array()
}

fn collect(aggregate: &Aggregate<'_>, context: &NativeExecutionContext<'_>) -> Result<Vec<Scalar>> {
    let mut values = Vec::new();
    let mut execution = context.native_session().create_execution_ctx();
    aggregate.finish(context, 17, &mut |batch| {
        let fields = batch.as_opt::<Struct>().unwrap();
        for row in 0..batch.len() {
            for index in 0..aggregate.spec.fields.len() {
                values.push(
                    fields
                        .unmasked_field(index)
                        .execute_scalar(row, &mut execution)
                        .map_err(crate::local_primitives::vortex_error)?,
                );
            }
        }
        Ok(())
    })?;
    Ok(values)
}

#[test]
fn first_seen_groups_keep_nullable_counts_exact_sums_and_extrema_across_ranges() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let program = Program::new(binding());
    let inputs = [
        page(4097, |i| {
            (!i.is_multiple_of(17)).then_some(i64::try_from(i % 64).unwrap() - 40)
        }),
        page(8191, |i| Some(i64::try_from(i % 5).unwrap() - 6)),
        page(4096, |_| None),
        page(2048, |i| Some(i64::MAX - i64::try_from(i % 3).unwrap())),
        page(4096, |i| Some(i64::MIN + i64::try_from(i % 4).unwrap())),
        page(513, |i| (i % 2 == 0).then_some(-3)),
        page(13, |i| Some(i64::try_from(i).unwrap() - 7)),
    ];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut expected = program.start(ctx.memory())?;
            let mut actual = program.start(ctx.memory())?;
            for (number, input) in inputs.iter().enumerate() {
                // The reference always uses ordinary ordinals and typed updates.
                for start in (0..input.len()).step_by(113) {
                    expected.consume(
                        &input.slice(start..(start + 113).min(input.len())).unwrap(),
                        ctx,
                        19,
                    )?;
                }
                let mut worker = program.start(ctx.memory())?;
                let target = if number % 2 == 0 {
                    &mut actual
                } else {
                    &mut worker
                };
                #[cfg(debug_assertions)]
                let observation =
                    crate::local_primitives::native_relational_observation::Session::start();
                target.consume(input, ctx, 19)?;
                #[cfg(debug_assertions)]
                {
                    let counts = observation.finish();
                    let reps = [65, 5, 1, 3, 4, 2, 0][number];
                    assert_eq!(counts.small_group_representatives, reps);
                    assert_eq!(
                        counts.small_group_input_rows,
                        if reps > 0 { input.len() as u64 } else { 0 }
                    );
                    assert_eq!(
                        counts.group_ordinal_rows,
                        if reps == 0 { input.len() as u64 } else { 0 }
                    );
                }
                if number % 2 != 0 {
                    actual.merge_from(worker, ctx, 37)?;
                }
                assert_eq!(collect(&actual, ctx)?, collect(&expected, ctx)?);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn decline_wide_late_key_filtered_measure_and_low_credit_before_group_mutation() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let wide = page(4096, |i| Some(if i == 4095 { i64::MIN } else { i64::MAX }));
    let small = page(4096, |i| Some(i64::try_from(i % 64).unwrap()));
    let mut spec = binding();
    spec.measures[2].filter_column = Some("which".into());
    assert!(inputs(&spec, &small).is_none());
    let program = Program::new(binding());
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut agg = program.start(ctx.memory())?;
            let memory = ctx.memory();
            let snapshot = memory.snapshot();
            assert!(!try_consume(&mut agg, &wide, ctx, 51)?);
            assert_eq!(memory.snapshot().reserved_bytes, snapshot.reserved_bytes);
            let pressure =
                memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 32768)?;
            let tight = memory.snapshot();
            assert!(!try_consume(&mut agg, &small, ctx, 51)?);
            assert_eq!(memory.snapshot().reserved_bytes, tight.reserved_bytes);
            assert_eq!(agg.partial_group_count(), 0);
            drop(pressure);
            agg.consume(&wide, ctx, 51)?;
            assert_eq!(agg.partial_group_count(), 2);
            assert!(try_consume(&mut agg, &small, ctx, 51)?);
            assert_eq!(agg.partial_group_count(), 66);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn checked_merge_rejects_overflow_before_touching_later_measures() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let spec = binding();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut agg = Aggregate::new(&spec, ctx.memory())?;
            let first = page(1, |_| Some(17));
            agg.consume(&first, ctx, 8)?;
            let state = State {
                count: u64::MAX - 1,
                ..Default::default()
            };
            agg.merge_group_state(0, &spec.measures[0], 0, &state, ctx)?;
            let full = page(1024, |i| Some(17 + i64::try_from(i % 2).unwrap()));
            let err = try_consume(&mut agg, &full, ctx, 8).unwrap_err();
            assert!(
                err.to_string().contains("aggregate count overflow"),
                "{err}"
            );
            assert_eq!(agg.extract_group_state(0, 0)?.count, u64::MAX);
            assert_eq!(agg.extract_group_state(2, 0)?.count, 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn cancellation_releases_small_integer_group_credit() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |ctx| {
        let input = page(4096, |i| Some(i64::try_from(i % 64).unwrap()));
        let program = Program::new(binding());
        let mut agg = program.start(ctx.memory())?;
        assert!(try_consume(&mut agg, &input, ctx, 128)?);
        token.cancel();
        agg.consume(&input, ctx, 128)
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

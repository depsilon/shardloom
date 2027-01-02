//! One immutable aggregate program, independent arithmetic states, and
//! value owners confined to a single input and filter selection.
use super::*;
use crate::native_provider_memory::decimal;
use vortex::array::arrays::BoolArray;

fn program(columns: &[(&str, Function, Option<&str>)]) -> Program {
    let functions: Vec<_> = columns.iter().map(|(_, op, _)| *op).collect();
    let mut spec = Arc::try_unwrap(decimal_program(false, &functions).spec)
        .ok()
        .unwrap();
    for (measure, &(name, _, filter)) in spec.measures.iter_mut().zip(columns) {
        measure.column = Some(name.into());
        measure.filter_column = filter.map(str::to_owned);
    }
    Program::new(spec)
}

fn input(values: &[Option<i64>], scale: i8) -> ArrayRef {
    let mut data = vec![0_i64];
    data.extend(values.iter().map(|v| v.unwrap_or(i64::MIN)));
    let valid =
        Validity::from_iter(std::iter::once(false).chain(values.iter().map(Option::is_some)));
    decimal::fixture(Buffer::from(data), DecimalDType::new(20, scale), valid)
        .slice(1..values.len() + 1)
        .unwrap()
}

fn batch(x: ArrayRef, y: ArrayRef) -> ArrayRef {
    StructArray::from_fields(&[("x", x), ("y", y)])
        .unwrap()
        .into_array()
}

#[test]
fn prepared_inputs_survive_interleaving_but_never_cross_deliveries() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = program(&[
        ("x", Function::Sum, None),
        ("y", Function::Sum, None),
        ("x", Function::Avg, None),
        ("y", Function::Avg, None),
    ]);
    let first = batch(
        input(&[Some(300), None, Some(-100)], 2),
        input(&[Some(600), Some(200), None], 2),
    );
    let last = batch(
        decimal::fixture(
            Buffer::from(vec![700_i128]),
            DecimalDType::new(20, 2),
            Validity::AllValid,
        ),
        input(&[Some(-200)], 2),
    );
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut agg = spec.start(ctx.memory())?;
            let before = memory.snapshot().reserved_bytes;
            #[cfg(feature = "native-plan-observation")]
            let observe = crate::native_physical_observation::Scope::enter();
            for array in [&first, &last] {
                agg.consume(array, ctx, 1024)?;
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            #[cfg(feature = "native-plan-observation")]
            {
                let mut report = crate::native_physical_observation::Work::default();
                observe.complete(&mut report);
                let work = report.computation;
                assert_eq!(work.aggregate_value_preparations, 4);
                assert_eq!(work.aggregate_column_reuses, 4);
                assert_eq!(work.aggregate_numeric_state_reuses, 0);
            }
            assert_eq!(agg.decimal_totals.as_ref().unwrap().values.len(), 4);
            for (index, expected) in [900, 600, 3_000_000_000_000, 2_000_000_000_000]
                .into_iter()
                .enumerate()
            {
                assert_eq!(decimal_results(&agg, ctx, index), [Some(expected)]);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn projected_decimal_total_retains_error_order_and_releases_private_partials() {
    use crate::local_primitives::native_relational_expression::{Expression, Kind};
    use shardloom_core::BinaryOp;
    const N: usize = 4099;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let source = DecimalDType::new(10, 1);
    let input = |bad: bool| {
        let mut right = vec![7_i64; N];
        if bad {
            right[N - 1] = 10_000_000_000;
        }
        // A NULL on the left does not excuse a bad coefficient on the right.
        batch(
            decimal::fixture(
                Buffer::from(vec![-6_i64; N]),
                source,
                Validity::from_iter((0..N).map(|i| i < N - 1)),
            ),
            decimal::fixture(Buffer::from(right), source, Validity::AllValid),
        )
    };
    let next = |name: &str| {
        Box::new(Expression::new(
            DType::Decimal(source, Nullability::Nullable),
            Kind::Column(name.into()),
        ))
    };
    let dtype = DType::Decimal(DecimalDType::new(20, 2), Nullability::Nullable);
    let expression = Expression::new(
        dtype.clone(),
        Kind::Binary(next("x"), BinaryOp::Multiply, next("y")),
    );
    let fields = [("d".to_owned(), dtype)];
    let admits =
        |spec: Program| spec.admits_decimal_projection(&fields, std::slice::from_ref(&expression));
    for op in [Function::Sum, Function::Avg] {
        assert!(admits(decimal_program(false, &[op])));
        assert!(!admits(decimal_program(true, &[op])));
        assert!(!admits(decimal_program(false, &[op, Function::Count])));
        assert!(!admits(program(&[("d", op, Some("keep"))])));
        assert!(!admits(program(&[("other", op, None)])));
    }
    assert!(!admits(decimal_program(false, &[Function::SumDistinct])));
    let good = input(false);
    let bad = input(true);
    let spec = decimal_program(false, &[Function::Sum]);
    let result = session.with_native_execution_context(&token, |ctx| {
        let mut state = spec.start(ctx.memory())?;
        let before = memory.snapshot();
        let expected = expression.evaluate(&bad, ctx).unwrap_err();
        let actual = state
            .consume_decimal_projection(&expression, &bad, ctx)
            .unwrap_err();
        assert_eq!(actual.to_string(), expected.to_string());
        assert!(actual.to_string().contains("declared precision"));
        assert_eq!(state.decimal_totals.as_ref().unwrap().values[0].count(), 0);
        assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
        let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes - 32_768)?;
        assert!(expression.evaluate(&good, ctx).is_err());
        state.consume_decimal_projection(&expression, &good, ctx)?;
        drop(pressure);
        assert_eq!(
            decimal_results(&state, ctx, 0),
            [Some(-42 * (N as i128 - 1))]
        );
        assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
        token.cancel();
        state.consume_decimal_projection(&expression, &good, ctx)
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut state = decimal_program(false, &[Function::Avg]).start(ctx.memory())?;
            state.consume_decimal_projection(&expression, &good, ctx)?;
            assert_eq!(decimal_results(&state, ctx, 0), [Some(-420_000_000_000)]);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn only_proven_aliases_survive_an_intervening_measure() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let binding = program(&[
        ("x", Function::Sum, None),
        ("y", Function::Sum, None),
        ("alias", Function::Avg, None),
    ]);
    assert!(binding.inputs.start().is_none());
    let spec = Arc::try_unwrap(binding.spec).ok().unwrap();
    let spec = Program::with_projection(spec, |a, b| (a, b) == ("alias", "x"));
    let source = input(&[Some(400), None, Some(200)], 2);
    let y = input(&[None, Some(-50), None], 2);
    let other = input(&[Some(-900), None, Some(-700)], 2);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for (alias, expected) in [(source.clone(), 300_i128), (other, -800)] {
                #[cfg(feature = "native-plan-observation")]
                let same = ArrayRef::ptr_eq(&alias, &source);
                let array = StructArray::from_fields(&[
                    ("x", source.clone()),
                    ("y", y.clone()),
                    ("alias", alias),
                ])
                .unwrap()
                .into_array();
                let mut state = spec.start(ctx.memory())?;
                let before = memory.snapshot().reserved_bytes;
                #[cfg(feature = "native-plan-observation")]
                let observe = crate::native_physical_observation::Scope::enter();
                state.consume(&array, ctx, 1024)?;
                assert_eq!(memory.snapshot().reserved_bytes, before);
                #[cfg(feature = "native-plan-observation")]
                {
                    let mut work = crate::native_physical_observation::Work::default();
                    observe.complete(&mut work);
                    assert_eq!(work.computation.aggregate_column_reuses, u64::from(same));
                    assert_eq!(
                        work.computation.aggregate_value_preparations,
                        3 - u64::from(same)
                    );
                }
                assert_eq!(decimal_results(&state, ctx, 0), [Some(600)]);
                assert_eq!(decimal_results(&state, ctx, 1), [Some(-50)]);
                assert_eq!(
                    decimal_results(&state, ctx, 2),
                    [Some(expected * 10_000_000_000)]
                );
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn preparation_credit_denial_keeps_the_same_independent_totals() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = program(&[
        ("x", Function::Sum, None),
        ("y", Function::Sum, None),
        ("x", Function::Avg, None),
    ]);
    let array = batch(input(&[Some(200); 128], 2), input(&[Some(500); 128], 2));
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for blocked in [true, false] {
                let mut state = spec.start(ctx.memory())?;
                let before = memory.snapshot();
                // Leave room for the ordinary checked decimal owners while
                // denying the additional overlap through the next measure.
                let pressure = blocked
                    .then(|| memory.reserve(before.limit_bytes - before.reserved_bytes - 32_768))
                    .transpose()?;
                #[cfg(feature = "native-plan-observation")]
                let observe = crate::native_physical_observation::Scope::enter();
                state.consume(&array, ctx, 1024)?;
                drop(pressure);
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                #[cfg(feature = "native-plan-observation")]
                {
                    let mut work = crate::native_physical_observation::Work::default();
                    observe.complete(&mut work);
                    let c = work.computation;
                    assert_eq!(c.aggregate_input_credit_declines, u64::from(blocked));
                    assert_eq!(c.aggregate_inputs_retained, u64::from(!blocked));
                    assert_eq!(c.aggregate_value_preparations, 2 + u64::from(blocked));
                    assert_eq!(c.aggregate_column_reuses, u64::from(!blocked));
                }
                assert_eq!(decimal_results(&state, ctx, 0), [Some(25_600)]);
                assert_eq!(decimal_results(&state, ctx, 1), [Some(64_000)]);
                assert_eq!(decimal_results(&state, ctx, 2), [Some(2_000_000_000_000)]);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn input_links_exclude_incompatible_decimal_bindings_and_single_use() {
    let spec = program(&[
        ("x", Function::Sum, None),
        ("y", Function::Sum, None),
        ("x", Function::Avg, None),
    ]);
    assert!(spec.inputs.start().is_some());
    let mut spec = Arc::try_unwrap(spec.spec).ok().unwrap();
    spec.measures[2].decimal_source = Some(DecimalDType::new(20, 3));
    assert!(Program::new(spec).inputs.start().is_none());
    for names in [["x", "y", "z"], ["x", "x", "y"], ["x", "y", "y"]] {
        let spec = program(&names.map(|n| (n, Function::Sum, None)));
        assert!(spec.inputs.start().is_none());
    }
}

#[test]
fn prepared_input_reuse_respects_filter_and_validity_domains() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = program(&[
        ("x", Function::Sum, Some("keep")),
        ("y", Function::Sum, Some("keep")),
        ("x", Function::Avg, Some("keep")),
        ("x", Function::Count, Some("keep")),
        ("x", Function::Sum, Some("rest")),
    ]);
    let array = StructArray::from_fields(&[
        ("x", input(&[Some(100), Some(200), None, Some(300)], 2)),
        ("y", input(&[Some(-20), None, Some(700), Some(-30)], 2)),
        (
            "keep",
            BoolArray::from_iter([true, false, true, true]).into_array(),
        ),
        (
            "rest",
            BoolArray::from_iter([false, true, false, false]).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut agg = spec.start(ctx.memory())?;
            #[cfg(feature = "native-plan-observation")]
            let observe = crate::native_physical_observation::Scope::enter();
            agg.consume(&array, ctx, 1024)?;
            #[cfg(feature = "native-plan-observation")]
            {
                let mut report = crate::native_physical_observation::Work::default();
                observe.complete(&mut report);
                assert_eq!(report.computation.aggregate_value_preparations, 3);
                assert_eq!(report.computation.aggregate_validity_preparations, 1);
                assert_eq!(report.computation.aggregate_column_reuses, 1);
            }
            assert_eq!(decimal_results(&agg, ctx, 0), [Some(400)]);
            assert_eq!(decimal_results(&agg, ctx, 1), [Some(650)]);
            assert_eq!(decimal_results(&agg, ctx, 2), [Some(2_000_000_000_000)]);
            assert_eq!(
                collect_scalars(&agg, ctx, 3)[0].as_primitive().as_::<u64>(),
                Some(2)
            );
            assert_eq!(decimal_results(&agg, ctx, 4), [Some(200)]);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn prepared_inputs_keep_late_failure_order_and_refund_on_recovery() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = program(&[
        ("x", Function::Sum, None),
        ("y", Function::Sum, None),
        ("x", Function::Avg, None),
    ]);
    let x = input(&[Some(400), None], 2);
    let bad = batch(
        x.clone(),
        decimal::fixture(
            Buffer::from(vec![100_i128, 10_i128.pow(20)]),
            DecimalDType::new(20, 2),
            Validity::AllValid,
        ),
    );
    let good = batch(x.clone(), input(&[None, Some(-50)], 2));
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            let mut agg = spec.start(ctx.memory())?;
            let before = memory.snapshot().reserved_bytes;
            let error = agg.consume(&bad, ctx, 1024).unwrap_err();
            assert!(error.to_string().contains("declared precision"), "{error}");
            assert_eq!(memory.snapshot().reserved_bytes, before);
            let totals = &agg.decimal_totals.as_ref().unwrap().values;
            assert_eq!(totals[0].count(), 1);
            assert_eq!(totals[2].count(), 0);
            token.cancel();
            agg.consume(&good, ctx, 1024)
        })
        .unwrap_err();
    let missing = StructArray::from_fields(&[("x", x)]).unwrap().into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut state = spec.start(ctx.memory())?;
            assert!(state.consume(&missing, ctx, 1024).is_err());
            assert_eq!(state.decimal_totals.as_ref().unwrap().values[0].count(), 1);
            drop(state);
            let mut recovered = spec.start(ctx.memory())?;
            recovered.consume(&good, ctx, 1024)?;
            assert_eq!(decimal_results(&recovered, ctx, 0), [Some(400)]);
            assert_eq!(decimal_results(&recovered, ctx, 1), [Some(-50)]);
            assert_eq!(
                decimal_results(&recovered, ctx, 2),
                [Some(4_000_000_000_000)]
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

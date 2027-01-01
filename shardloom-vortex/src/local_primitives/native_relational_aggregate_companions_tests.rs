//! Multi-measure controls exercise the same bound dispatch with and without
//! an eligible count domain.
use super::*;
#[cfg(debug_assertions)]
use crate::local_primitives::native_relational_observation::Session;

#[test]
fn integer_companions_keep_star_nullable_and_independent_counts_in_both_orders() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for groups in [1, 13, 1025] {
                let column = PrimitiveArray::from_option_iter((0..4096).map(|i| match i % 7 {
                    0 => None,
                    2 => Some(i64::MIN),
                    3 => Some(i64::MAX),
                    _ => Some(i64::from(i)),
                }))
                .into_array();
                let input = batch(&column, groups);
                for (functions, star) in [
                    (&[Function::Count, Function::Sum][..], true),
                    (&[Function::Avg, Function::Count][..], false),
                    (&[Function::Count, Function::Avg, Function::Count][..], true),
                    (
                        &[Function::Count, Function::Count, Function::Sum][..],
                        false,
                    ),
                ] {
                    let mut spec = binding(&column, functions);
                    for m in &mut spec.measures {
                        if star && m.function == Function::Count {
                            m.column = None;
                            m.input_ptype = None;
                        }
                    }
                    let mut expected = Aggregate::new(&spec, ctx.memory())?;
                    expected.specialize = false;
                    let mut actual = Aggregate::new(&spec, ctx.memory())?;
                    for _ in 0..2 {
                        expected.consume(&input, ctx, 1024)?;
                        #[cfg(debug_assertions)]
                        let session = Session::start();
                        actual.consume(&input, ctx, 1024)?;
                        #[cfg(debug_assertions)]
                        {
                            let observed = session.finish();
                            assert_eq!(observed.grouped_additive_blocks, 1);
                            assert_eq!(observed.grouped_additive_rows, 4096);
                            assert_eq!(
                                observed.grouped_count_traversals_saved,
                                functions.len() as u64 - 1
                            );
                        }
                        assert_aggregate(&actual, &expected);
                    }
                    assert_eq!(results(&actual, ctx)?, results(&expected, ctx)?);
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn grouped_star_and_additive_share_the_prepared_logical_domain_across_wrappers() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let labels = PrimitiveArray::from_option_iter([None, Some(-7i32), Some(90), Some(3)])
                .into_array();
            let ids = PrimitiveArray::from_iter((0..2055).map(|i| u8::try_from(i % 4).unwrap()))
                .into_array();
            let dict = DictArray::try_new(ids, labels).unwrap().into_array();
            let encoded = batch(&dict, 17);
            let wrapped = ChunkedArray::try_new(
                vec![
                    encoded.slice(0..307).unwrap(),
                    encoded.slice(307..2055).unwrap(),
                ],
                encoded.dtype().clone(),
            )
            .unwrap()
            .into_array();
            for source in [&encoded, &wrapped, &wrapped.slice(3..2053).unwrap()] {
                for (order, star) in [
                    ([Function::Avg, Function::Count], true),
                    ([Function::Count, Function::Sum], true),
                    ([Function::Sum, Function::Count], false),
                ] {
                    let mut spec = binding(&dict, &order);
                    if star {
                        let count = spec
                            .measures
                            .iter_mut()
                            .find(|m| m.function == Function::Count)
                            .unwrap();
                        count.column = None;
                        count.input_ptype = None;
                    }
                    let mut expected = Aggregate::new(&spec, ctx.memory())?;
                    expected.specialize = false;
                    expected.consume(source, ctx, 128)?;
                    let mut actual = Aggregate::new(&spec, ctx.memory())?;
                    #[cfg(debug_assertions)]
                    let observation = Session::start();
                    actual.consume(source, ctx, 128)?;
                    #[cfg(debug_assertions)]
                    {
                        let work = observation.finish();
                        assert_eq!(
                            work.grouped_additive_rows,
                            if star { source.len() as u64 } else { 0 }
                        );
                        assert_eq!(work.aggregate_value_preparations, 1);
                    }
                    assert_aggregate(&actual, &expected);
                    assert_eq!(results(&actual, ctx)?, results(&expected, ctx)?);
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn incompatible_count_domains_filters_and_float_obligations_keep_measure_order() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let nullable =
                PrimitiveArray::from_option_iter([Some(3_i64), None, Some(2), None, Some(1)])
                    .into_array();
            let floats = PrimitiveArray::from_iter([0.0_f64, -0.0, 0.5, 8.0]).into_array();
            for (variant, column) in [(0, &nullable), (1, &nullable), (2, &floats)] {
                let mut spec = binding(column, &[Function::Count, Function::Avg, Function::Count]);
                if variant == 0 {
                    spec.measures[0].column = None;
                }
                if variant == 1 {
                    spec.measures[0].filter_column = Some("keep".into());
                }
                let input = batch(column, 2);
                let mut expected = Aggregate::new(&spec, ctx.memory())?;
                expected.specialize = false;
                expected.consume(&input, ctx, 1024)?;
                let mut actual = Aggregate::new(&spec, ctx.memory())?;
                #[cfg(debug_assertions)]
                let session = Session::start();
                actual.consume(&input, ctx, 1024)?;
                #[cfg(debug_assertions)]
                assert_eq!(session.finish().grouped_additive_blocks, 0);
                assert_aggregate(&actual, &expected);
                assert_eq!(results(&actual, ctx)?, results(&expected, ctx)?);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn companion_headroom_declines_before_first_update_and_leaves_error_order_intact() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    for first in [Function::Sum, Function::Count] {
        let second = if first == Function::Sum {
            Function::Count
        } else {
            Function::Sum
        };
        let column = PrimitiveArray::from_iter([1_u64, 1, 1, 1]).into_array();
        let input = batch(&column, 1);
        let spec = binding(&column, &[first, second]);
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let mut state = Aggregate::new(&spec, ctx.memory())?;
                state.consume(&input, ctx, 1024)?;
                let table = state.compact.as_mut().unwrap().typed.as_mut().unwrap();
                table.counts[0] = u64::MAX - 1;
                table.integers[0].sum = CompactI128::from_i128(i128::MAX);
                #[cfg(debug_assertions)]
                let observation = Session::start();
                let error = state.consume(&input, ctx, 1024).unwrap_err();
                #[cfg(debug_assertions)]
                assert_eq!(observation.finish().grouped_additive_blocks, 0);
                let table = state.compact.as_ref().unwrap().typed.as_ref().unwrap();
                if first == Function::Sum {
                    assert!(error.to_string().contains("sum overflowed i128"), "{error}");
                    assert_eq!(table.counts[0], u64::MAX - 1);
                    assert_eq!(table.integers[0].count, 5);
                } else {
                    assert!(error.to_string().contains("count overflow"), "{error}");
                    assert_eq!(table.counts[0], u64::MAX);
                    assert_eq!(table.integers[0].count, 4);
                }
                Ok(())
            })
            .unwrap();
    }
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

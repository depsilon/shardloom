//! Cross-check exact integer cardinality against independent sets before
//! and after filtered, range-local and dictionary-backed inputs.

use super::*;
use std::collections::BTreeSet;

fn program(ptype: PType) -> Program {
    let mut spec = specification(false);
    spec.measures.truncate(3);
    spec.fields.truncate(3);
    for measure in &mut spec.measures {
        measure.input_ptype = Some(ptype);
        Arc::make_mut(&mut measure.distinct_fields)[1].1 =
            DType::Primitive(ptype, Nullability::Nullable);
    }
    Program::new(spec)
}

fn reference(all: usize, filtered: usize) -> Vec<Vec<Cell>> {
    vec![vec![
        Cell::NonnegativeInteger(all as u64),
        Cell::NonnegativeInteger(all as u64),
        Cell::NonnegativeInteger(filtered as u64),
    ]]
}

#[test]
fn scalar_integer_distinct_unions_equal_shifted_and_sparse_domains_and_keeps_filters() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let plan = program(PType::I64);
            assert!(plan.mergeable);
            let mut merged = plan.start(context.memory())?;
            let mut serial = plan.start(context.memory())?;
            assert!(matches!(
                serial.distinct.values[0],
                Some(Distinct::Integer(_))
            ));
            assert!(serial.distinct.values[1].is_none());
            let mut all = BTreeSet::new();
            let mut filtered = BTreeSet::new();
            let mut partial = plan.start(context.memory())?;
            partial.consume(
                &input(
                    &[None; 9],
                    PrimitiveArray::from_option_iter([None::<i64>; 9]).into_array(),
                    &[None; 9],
                ),
                context,
                7,
            )?;
            merged.merge_from(partial, context, 7)?;
            assert_eq!(output(&merged, context)?, reference(0, 0));
            // Match within a word, across a word and through the signed boundary.
            // Then mix overlapping intervals, sparse outliers and a later dense
            // segment containing a value that was an outlier in the first range.
            for (lane, (base, step, len)) in [
                (0_i64, 1_i64, 4096_usize),
                (63, 1, 4096),
                (-8192, 3, 4096),
                (i64::MIN, 1, 4096),
                (i64::MAX - 2047, 1, 4096),
                (-2_000_000, 12_343, 2048),
                (60, 3, 31),
                (0, 1, 4096),
            ]
            .into_iter()
            .enumerate()
            {
                let mut local = plan.start(context.memory())?;
                for repeat in 0..2 {
                    let values = (0..len)
                        .map(|row| {
                            (row % 17 != 0)
                                .then_some(base + i64::try_from(row % 2048).unwrap() * step)
                        })
                        .collect::<Vec<_>>();
                    let keep = (0..len)
                        .map(|row| (row % 13 != 0).then_some((row + lane + repeat) % 4 == 1))
                        .collect::<Vec<_>>();
                    for (&value, &admit) in values.iter().zip(&keep) {
                        if let Some(value) = value {
                            all.insert(value);
                            if admit == Some(true) {
                                filtered.insert(value);
                            }
                        }
                    }
                    let values = PrimitiveArray::from_option_iter(values).into_array();
                    let values = if repeat == 0 {
                        values
                    } else {
                        DictArray::try_new(
                            PrimitiveArray::from_iter(0..len as u64).into_array(),
                            values,
                        )
                        .map_err(vortex_error)?
                        .into_array()
                    };
                    let array = input(&vec![None; len], values, &keep);
                    serial.consume(&array, context, 31)?;
                    local.consume(&array, context, 7)?;
                }
                merged.merge_from(local, context, 7)?;
                let expected = reference(all.len(), filtered.len());
                assert_eq!(output(&serial, context)?, expected);
                assert_eq!(output(&merged, context)?, expected);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn scalar_integer_distinct_preserves_each_physical_width_and_unsigned_extremes() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            macro_rules! check {
                ($t:ty,$p:expr) => {{
                    let plan = program($p);
                    let mut state = plan.start(context.memory())?;
                    let source = [
                        Some(<$t>::MIN),
                        Some(<$t>::MAX),
                        Some(0),
                        None,
                        Some(1),
                        Some(64),
                    ];
                    let keep = [
                        None,
                        Some(true),
                        Some(false),
                        Some(true),
                        Some(true),
                        Some(false),
                    ];
                    let mut expected = BTreeSet::new();
                    expected.extend(source.iter().copied().flatten());
                    let batch = input(
                        &[None; 6],
                        PrimitiveArray::from_option_iter(source).into_array(),
                        &keep,
                    );
                    for _ in 0..3 {
                        state.consume(&batch, context, 1)?;
                        let mut other = plan.start(context.memory())?;
                        other.consume(&batch, context, 2)?;
                        state.merge_from(other, context, 1)?;
                    }
                    assert_eq!(output(&state, context)?, reference(expected.len(), 2));
                }};
            }
            check!(i8, PType::I8);
            check!(i16, PType::I16);
            check!(i32, PType::I32);
            check!(i64, PType::I64);
            check!(u8, PType::U8);
            check!(u16, PType::U16);
            check!(u32, PType::U32);
            check!(u64, PType::U64);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn scalar_integer_distinct_admits_coverage_before_pressure_and_refunds_sparse_growth() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let completion = session.with_native_execution_context(&token, |context| {
        let plan = program(PType::U64);
        let make = || {
            let Some(Distinct::Integer(set)) =
                Distinct::for_scalar(&plan.measures[0], context.memory()).unwrap()
            else {
                panic!("missing exact integer set")
            };
            set
        };
        let mut first = make();
        let mut second = make();
        let mut sparse = make();
        let values =
            PrimitiveArray::from_iter((0..8192_u64).map(|i| u64::MAX - i % 4096)).into_array();
        let raw = keys(&values, context)?;
        let late = keys(
            &PrimitiveArray::from_iter([1_u64, 7, u64::MAX]).into_array(),
            context,
        )?;
        let baseline = memory.snapshot().reserved_bytes;
        assert_eq!(first.consume(&raw, values.len(), context)?, 4096);
        let held = memory.snapshot().reserved_bytes - baseline;
        assert_eq!(held, 8192);
        assert_eq!(second.consume(&raw, values.len(), context)?, 4096);
        assert_eq!(sparse.consume(&late, 3, context)?, 3);
        let available = memory.snapshot().limit_bytes - memory.snapshot().reserved_bytes;
        let pressure = memory.reserve(available)?;
        assert_eq!(first.consume(&raw, values.len(), context)?, 0);
        assert_eq!(first.merge(&mut second, context)?, 0);
        assert!(first.merge(&mut sparse, context).is_err());
        drop(pressure);
        assert_eq!(first.merge(&mut sparse, context)?, 2);
        assert_eq!(first.consume(&late, 3, context)?, 0);
        token.cancel();
        assert!(first.merge(&mut second, context).is_err());
        first.consume(&raw, values.len(), context)
    });
    assert!(completion.unwrap_err().to_string().contains("cancel"));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

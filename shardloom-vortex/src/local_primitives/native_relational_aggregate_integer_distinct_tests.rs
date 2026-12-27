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
fn grouped_integer_blocks_remap_filter_and_count_only_new_members() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut spec = specification(true);
            spec.measures.truncate(3);
            spec.fields.truncate(4);
            for measure in &mut spec.measures {
                measure.input_ptype = Some(PType::I64);
                Arc::make_mut(&mut measure.distinct_fields)[1].1 =
                    DType::Primitive(PType::I64, Nullability::Nullable);
            }
            let plan = Program::new(spec);
            assert!(plan.mergeable);
            let mut target = plan.start(context.memory())?;
            assert!(matches!(
                target.distinct.values[0],
                Some(Distinct::GroupedInteger(_))
            ));
            assert!(target.distinct.values[1].is_none());
            let mut order = Vec::new();
            let mut expected = std::collections::BTreeMap::new();
            for part in [0, 1, 2, 1, 7, 0] {
                let mut groups = Vec::new();
                let mut values = Vec::new();
                let mut keep = Vec::new();
                for row in 0..4096_i64 {
                    let g = (row + part) % 19;
                    let group = (g != 0).then_some(g);
                    let value = match (g, row % 211) {
                        (18, _) | (_, 0) => None,
                        (_, 1) => Some(i64::MIN),
                        (_, 2) => Some(i64::MAX),
                        (_, 3) => Some(-1),
                        _ => Some((row + 17 * part) % 521 - 260),
                    };
                    let selected = (row % 23 != 0).then_some((row + part) % 3 == 0);
                    groups.push(group);
                    values.push(value);
                    keep.push(selected);
                    let pair = expected.entry(group).or_insert_with(|| {
                        order.push(group);
                        (BTreeSet::new(), BTreeSet::new())
                    });
                    if let Some(v) = value {
                        pair.0.insert(v);
                        if selected == Some(true) {
                            pair.1.insert(v);
                        }
                    }
                }
                let batch = input(
                    &groups,
                    PrimitiveArray::from_option_iter(values).into_array(),
                    &keep,
                );
                let mut local = plan.start(context.memory())?;
                local.consume(&batch, context, 193)?;
                target.merge_from(local, context, 193)?;
                let wanted = order
                    .iter()
                    .map(|g| {
                        let (all, filtered) = &expected[g];
                        let mut row = reference(all.len(), filtered.len()).pop().unwrap();
                        row.insert(
                            0,
                            g.map_or(Cell::Null, |v| {
                                Cell::NonnegativeInteger(u64::try_from(v).unwrap())
                            }),
                        );
                        row
                    })
                    .collect::<Vec<_>>();
                assert_eq!(output(&target, context)?, wanted);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn grouped_integer_union_declines_unmapped_ordinals_and_refunds_growth() {
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |context| {
        let plan = program(PType::U64);
        let make = || {
            let Some(Distinct::GroupedInteger(set)) =
                Distinct::for_integer(&plan.measures[0], true, context.memory()).unwrap()
            else {
                panic!("missing grouped integer owner")
            };
            set
        };
        let mut target = make();
        let mut source = make();
        let values = PrimitiveArray::from_iter([u64::MAX, u64::MAX - 1, 0, 1, 2, 2]).into_array();
        let raw = keys(&values, context)?;
        let mut groups = ReservedVec::with_capacity(context.memory(), values.len())?;
        groups.values.extend([0, 0, 0, 0, 0, 0]);
        let ordinals = GroupOrdinals::Grouped(groups);
        source.consume(&raw, &ordinals, context, |_, _| Ok(()))?;
        assert!(target.merge(&source, &[], context, |_, _| Ok(())).is_err());
        let available = memory.snapshot().limit_bytes - memory.snapshot().reserved_bytes;
        let pressure = memory.reserve(available)?;
        assert!(target.merge(&source, &[1], context, |_, _| Ok(())).is_err());
        drop(pressure);
        let mut seen = Vec::new();
        for _ in 0..2 {
            target.merge(&source, &[1], context, |g, n| {
                seen.push((g, n));
                Ok(())
            })?;
        }
        seen.sort_unstable();
        assert_eq!(seen, [(1, 2), (1, 3)]);
        token.cancel();
        target.merge(&source, &[1], context, |_, _| Ok(()))
    });
    assert!(result.unwrap_err().to_string().contains("cancel"));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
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
                Distinct::for_integer(&plan.measures[0], false, context.memory()).unwrap()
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

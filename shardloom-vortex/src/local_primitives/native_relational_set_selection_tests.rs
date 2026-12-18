//! First-occurrence publication preserves source order across pending and prior keys.
use super::*;
#[cfg(debug_assertions)]
use crate::local_primitives::native_relational_observation::Session as Observation;
use crate::{
    local_primitives::{native_relational_keys::Cell, native_relational_rows::DistinctMeasureRows},
    resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    IntoArray as _,
    arrays::{PrimitiveArray, StructArray},
    dtype::{Nullability, PType},
};

fn record(values: impl Iterator<Item = u64>) -> ArrayRef {
    StructArray::from_fields(&[("key", PrimitiveArray::from_iter(values).into_array())])
        .unwrap()
        .into_array()
}

#[test]
fn first_occurrence_order_uses_runs_and_only_gathers_gapped_chunks() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let fields = vec![(
        "key".to_owned(),
        DType::Primitive(PType::U64, Nullability::NonNullable),
    )];
    let names = vec!["key".to_owned()];
    for size in [21_usize, 65536, 65537] {
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut set = RowSet::new(&fields, &names, context.memory())?;
                for (input, expected, new, indices) in [
                    (vec![8_u64, 9, 10, 11, 12], vec![0, 1, 2, 3, 4], 5, 0),
                    (
                        vec![8, 10, 13, 14, 15, 9, 9],
                        vec![0, 2, 5, 6, 7, 1, 1],
                        3,
                        0,
                    ),
                    (vec![15, 8, 13, 12, 11], vec![7, 0, 5, 4, 3], 0, 0),
                    (
                        vec![16, 8, 17, 18, 19, 20, 18],
                        vec![8, 0, 9, 10, 11, 12, 10],
                        5,
                        3,
                    ),
                ] {
                    let count = input.len();
                    let values = input
                        .into_iter()
                        .chain(std::iter::repeat_n(8, size - count));
                    let before = set.rows();
                    #[cfg(debug_assertions)]
                    let work = Observation::start();
                    let ordinals = set.intern_batch(record(values), context, 3)?;
                    assert_eq!(set.rows(), before + new);
                    assert_eq!(ordinals.values.len(), size);
                    assert_eq!(&ordinals.values[..count], &expected);
                    assert!(ordinals.values[count..].iter().all(|ordinal| *ordinal == 0));
                    #[cfg(debug_assertions)]
                    {
                        let work = work.finish();
                        let width = if size <= 65536 { 2 } else { 4 };
                        assert_eq!(work.take_index_bytes, indices * width);
                        assert_eq!(work.local_selection_capacity_bytes > 0, indices != 0);
                    }
                    #[cfg(not(debug_assertions))]
                    let _ = indices;
                }
                let mut count = 0;
                for (start, batch) in set.table().batches() {
                    assert_eq!(start, count);
                    assert!(batch.array.len() <= 3);
                    for row in 0..batch.array.len() {
                        assert_eq!(
                            batch.raw_cell(row, 0)?,
                            Cell::NonnegativeInteger(8 + count as u64)
                        );
                        count += 1;
                    }
                }
                assert_eq!(count, 13);
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn first_occurrence_small_domain_preserves_headroom_and_refunds_after_denial() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let fields = vec![(
        "key".to_owned(),
        DType::Primitive(PType::U64, Nullability::NonNullable),
    )];
    let names = vec!["key".to_owned()];
    let rows = 32768_u64;
    let source = record((0..rows).map(|i| i % 3));
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut set = RowSet::new(&fields, &names, context.memory())?;
            let snapshot = memory.snapshot();
            let grant =
                |bytes| memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - bytes);
            let pressure = grant(32 << 10)?;
            let denied = set
                .insert_batch(source.clone(), None, context, 3, None)
                .unwrap_err();
            assert!(denied.to_string().contains("memory reservation denied"));
            assert_eq!(set.rows(), 0);
            assert_eq!(set.index()?.unique_rows(), 0);
            drop(pressure);
            let _pressure = grant(160 << 10)?;
            let new = set.insert_batch(source.clone(), None, context, 3, None)?;
            assert_eq!(new, 3);
            assert_eq!(set.rows(), 3);
            assert_eq!(set.index()?.unique_rows(), 3);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn distinct_contribution_coverage_crosses_pages_and_probes_outliers_exactly() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let fields = vec![
        (
            "group".into(),
            DType::Primitive(PType::U64, Nullability::NonNullable),
        ),
        (
            "value".into(),
            DType::Primitive(PType::I64, Nullability::Nullable),
        ),
    ];
    let names = vec!["group".to_owned(), "value".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut set = RowSet::new(&fields, &names, context.memory())?;
            let mut published = vec![];
            let mut insert =
                |set: &mut RowSet<'_>, values: ArrayRef, groups: &[usize], group_count| {
                    let keys = crate::local_primitives::native_relational_expression::keys(
                        &values, context,
                    )?;
                    let rows = DistinctMeasureRows {
                        measure_column: &values,
                        measure_values: &keys,
                        group_count,
                        group_at: |row| Ok((groups[row % groups.len()], None)),
                    };
                    set.insert_rows(&rows, context, 1, &mut |batch| {
                        assert_eq!(batch.array.len(), 1);
                        published.push((batch.raw_cell(0, 0)?, batch.raw_cell(0, 1)?));
                        Ok(())
                    })
                };
            let repeated = PrimitiveArray::from_option_iter(
                [Some(-2_i64), Some(1), None, Some(-2), Some(1), Some(1)]
                    .into_iter()
                    .cycle()
                    .take(6144),
            )
            .into_array();
            #[cfg(debug_assertions)]
            let work = Observation::start();
            insert(&mut set, repeated.clone(), &[1, 1, 0, 0, 0, 1], 2)?;
            assert!(matches!(set.epoch_domain, Some(Domain::Contributions(_))));
            insert(&mut set, repeated, &[0, 0, 1, 1, 1, 0], 2)?;
            #[cfg(debug_assertions)]
            assert_eq!(work.finish().key_exact_lookups, 4);
            let late = PrimitiveArray::from_option_iter([
                Some(i64::MAX),
                Some(-2),
                None,
                Some(i64::MIN),
                Some(1),
                Some(1),
            ])
            .into_array();
            insert(&mut set, late.clone(), &[1, 2, 0, 1, 0, 2], 3)?;
            set.release_transient_caches();
            assert!(set.epoch_domain.is_none());
            insert(&mut set, late, &[1, 2, 0, 1, 0, 2], 3)?;
            assert_eq!(set.rows(), 8);
            assert_eq!(
                published,
                [
                    (1, -2),
                    (1, 1),
                    (0, -2),
                    (0, 1),
                    (1, i64::MAX),
                    (2, -2),
                    (1, i64::MIN),
                    (2, 1),
                ]
                .map(|(g, v)| (
                    Cell::NonnegativeInteger(g),
                    if v < 0 {
                        Cell::NegativeInteger(v)
                    } else {
                        Cell::NonnegativeInteger(u64::try_from(v).unwrap())
                    }
                ))
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn distinct_contribution_credit_and_density_decline_before_the_first_probe() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for (width, groups, available) in [
                (4096, 1, 8000),
                (4096, 2, 512 << 10),
                (2, usize::MAX, 512 << 10),
            ] {
                let array =
                    PrimitiveArray::from_iter((0_i64..4096).map(|v| v % width)).into_array();
                let keys =
                    crate::local_primitives::native_relational_expression::keys(&array, context)?;
                let rows = DistinctMeasureRows {
                    measure_column: &array,
                    measure_values: &keys,
                    group_count: groups,
                    group_at: |_| Ok((0, None)),
                };
                let before = memory.snapshot();
                let _held =
                    memory.reserve(before.limit_bytes - before.reserved_bytes - available)?;
                let result =
                    rows.visit_contributions(None, context, |_| panic!("unexpected probe"))?;
                assert!(result.is_none());
                assert_eq!(
                    memory.snapshot().denied_reservations,
                    before.denied_reservations
                );
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn first_occurrence_distinct_preserves_group_translation_and_drops_unselected_nulls() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let values =
        PrimitiveArray::from_option_iter([None, Some(10_u64), Some(10), Some(20), Some(20), None])
            .into_array();
    let fields = vec![
        (
            "group".to_owned(),
            DType::Primitive(PType::U64, Nullability::NonNullable),
        ),
        ("value".to_owned(), values.dtype().clone()),
    ];
    let names = vec!["group".to_owned(), "value".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut set = RowSet::new(&fields, &names, context.memory())?;
            let keys =
                crate::local_primitives::native_relational_expression::keys(&values, context)?;
            let mapping = [9, 0, 1, 0, 0, 2];
            let rows = DistinctMeasureRows {
                measure_column: &values,
                measure_values: &keys,
                group_count: 10,
                group_at: |row| Ok((mapping[row], None)),
            };
            let mut output = vec![];
            #[cfg(debug_assertions)]
            let work = Observation::start();
            set.insert_rows(&rows, context, 2, &mut |retained| {
                for row in 0..retained.array.len() {
                    output.push((retained.raw_cell(row, 0)?, retained.raw_cell(row, 1)?));
                }
                Ok(())
            })?;
            #[cfg(debug_assertions)]
            {
                let work = work.finish();
                // Only the published group IDs are U64, the values are one range.
                assert_eq!(work.take_index_bytes, 3 * 8);
                assert_eq!(work.local_selection_capacity_bytes, 0);
            }
            assert_eq!(
                output,
                [(0, 10), (1, 10), (0, 20)].map(|(group, value)| (
                    Cell::NonnegativeInteger(group),
                    Cell::NonnegativeInteger(value)
                ))
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

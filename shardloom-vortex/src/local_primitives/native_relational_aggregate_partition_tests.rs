//! Real aggregate-state overlap cases for contiguous partition boundaries.
//!
use super::super::super::super::Program;
use super::*;

const ROWS: usize = 32_768;

#[derive(Clone, Copy)]
enum Shape {
    Consecutive,
    Interleaved,
    AlternatingBanks,
}

impl Shape {
    fn label(self, row: usize) -> i64 {
        match self {
            Self::Consecutive => i64::try_from(row / 32).unwrap(),
            Self::Interleaved => i64::try_from(row % 1024).unwrap(),
            Self::AlternatingBanks => i64::try_from((row / 2048 % 2) * 512 + row % 512).unwrap(),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Consecutive => "consecutive",
            Self::Interleaved => "interleaved",
            Self::AlternatingBanks => "alternating-banks",
        }
    }
}

fn partition_batch(start: usize, end: usize, shape: Shape, values: &[i64]) -> ArrayRef {
    let keys = (start..end).map(|row| shape.label(row));
    let values = PrimitiveArray::from_iter(values[start..end].iter().copied()).into_array();
    StructArray::try_new(
        FieldNames::from(["g", "n"]),
        vec![PrimitiveArray::from_iter(keys).into_array(), values],
        end - start,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

fn expected_overlap(rows: usize, partitions: usize, shape: Shape) -> usize {
    use std::collections::BTreeSet;

    let width = rows / partitions;
    let mut seen = BTreeSet::new();
    let mut overlaps = 0;
    for part in 0..partitions {
        let groups = (part * width..(part + 1) * width)
            .map(|row| shape.label(row))
            .collect::<BTreeSet<_>>();
        if part > 0 {
            overlaps += groups.intersection(&seen).count();
        }
        seen.extend(groups);
    }
    overlaps
}

#[test]
fn ordered_contiguous_partition_merges_match_one_state_for_i64_aggregates() {
    let values = (0..ROWS)
        .map(|row| i64::try_from(row % 19).unwrap() - 9)
        .collect::<Vec<_>>();
    let value_array = PrimitiveArray::from_iter(values.iter().copied()).into_array();
    let shapes = [
        Shape::Consecutive,
        Shape::Interleaved,
        Shape::AlternatingBanks,
    ];
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();

    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for shape in shapes {
                for partitions in [1, 4, 16] {
                    let width = ROWS / partitions;
                    let spec = binding(
                        &value_array,
                        &[Function::Count, Function::Sum, Function::Avg],
                    );
                    let program = Program::new(spec);
                    let mut single = program.start(context.memory())?;
                    single.specialize = false;
                    let all_rows = partition_batch(0, ROWS, shape, &values);
                    single.consume(&all_rows, context, 1024)?;

                    let mut merged: Option<Aggregate<'static>> = None;
                    #[cfg(feature = "native-plan-observation")]
                    let scope = crate::native_physical_observation::Scope::enter();
                    let mut incoming = 0;
                    for part in 0..partitions {
                        let start = part * width;
                        let batch = partition_batch(start, start + width, shape, &values);
                        let mut local = program.start(context.memory())?;
                        local.consume(&batch, context, 1024)?;
                        if let Some(accumulated) = merged.as_mut() {
                            incoming += accumulated.merge_from(local, context, 1024)?;
                        } else {
                            merged = Some(local);
                        }
                    }
                    #[cfg(feature = "native-plan-observation")]
                    let work = {
                        let mut report = crate::native_physical_observation::Work::default();
                        scope.complete(&mut report);
                        report.computation
                    };
                    let merged = merged.expect("partition count is nonzero");
                    assert_aggregate(&merged, &single);
                    assert_eq!(
                        results(&merged, context)?,
                        results(&single, context)?,
                        "shape={}, partitions={partitions}",
                        shape.name()
                    );

                    let overlaps = expected_overlap(ROWS, partitions, shape);
                    assert_eq!(
                        incoming,
                        ((partitions - 1) * 1024
                            / match shape {
                                Shape::Consecutive => partitions,
                                Shape::AlternatingBanks if partitions == 16 => 2,
                                Shape::AlternatingBanks | Shape::Interleaved => 1,
                            }) as u64
                    );
                    #[cfg(feature = "native-plan-observation")]
                    {
                        assert_eq!(work.existing_group_matches, overlaps as u64);
                        assert_eq!(work.merge_mapping_entries, incoming);
                        assert_eq!(
                            work.general_measure_merges + work.typed_measure_merges,
                            2 * incoming
                        );
                        assert_eq!(
                            work.general_measure_merges,
                            0,
                            "shape={}, partitions={partitions}",
                            shape.name()
                        );
                    }
                    if partitions > 1 && matches!(shape, Shape::Consecutive) {
                        assert_eq!(overlaps, 0, "disjoint contiguous partitions");
                    }
                    if partitions > 1 && !matches!(shape, Shape::Consecutive) {
                        assert!(overlaps > 0, "expected overlapping group keys");
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn typed_partial_preserves_the_promoting_merge_and_count_errors() {
    let mut state = Integer {
        count: 3,
        sum: CompactI128::from_i128(i128::MAX),
    };
    let unit = Integer {
        count: 1,
        sum: CompactI128::from_i128(1),
    };
    assert!(!state.merge(unit).unwrap());
    assert_eq!(state.count, 3);
    assert_eq!(state.sum.into_i128(), i128::MAX);
    state.sum = CompactI128::from_i128(-1);
    state.count = u64::MAX;
    assert!(
        state
            .merge(unit)
            .unwrap_err()
            .to_string()
            .contains("count overflow")
    );
    assert_eq!(state.sum.into_i128(), -1);
    assert_eq!(state.count, u64::MAX);
    assert!(state.merge(Integer::default()).unwrap());
}

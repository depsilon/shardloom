//! FILTER retains source-relative group IDs and consumes only live operands.

use super::*;
use crate::local_primitives::native_capacity::ReservedVec;
use crate::local_primitives::native_relational_aggregate::{Function, compact_tests::measure};
#[cfg(debug_assertions)]
use crate::local_primitives::native_relational_observation::Session as Observation;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    IntoArray as _, VortexSessionExecute as _,
    arrays::{BoolArray, PrimitiveArray, StructArray},
};

fn source(keep: impl Iterator<Item = Option<bool>>) -> ArrayRef {
    let keep = BoolArray::from_iter(keep).into_array();
    let rows = PrimitiveArray::from_iter(0..u64::try_from(keep.len()).unwrap()).into_array();
    StructArray::from_fields(&[("keep", keep), ("n", rows)])
        .unwrap()
        .into_array()
}

#[test]
fn filter_domain_uses_no_positions_for_an_all_missing_full_or_single_run() {
    let size = 32768_usize;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let mut measure = measure(Function::Sum, Some("n"));
    measure.filter_column = Some("keep".into());
    for interval in [0..size, 0..0, 512..size - 1, 0..size / 2] {
        let input = source((0..size).map(|row| {
            if interval.contains(&row) {
                Some(true)
            } else if row.is_multiple_of(2) {
                None
            } else {
                Some(false)
            }
        }));
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let before = memory.snapshot();
                let _pressure =
                    memory.reserve(before.limit_bytes - before.reserved_bytes - (128 << 10))?;
                #[cfg(debug_assertions)]
                let work = Observation::start();
                let original = GroupOrdinals::Scalar(input.len());
                let selected = select(&input, &original, &measure, context)?;
                if interval.len() == size {
                    assert!(selected.is_none());
                } else {
                    let selected = selected.unwrap();
                    assert_eq!(selected.array.len(), interval.len());
                    assert_eq!(selected.groups.len(), interval.len());
                }
                #[cfg(debug_assertions)]
                {
                    let work = work.finish();
                    assert_eq!(work.aggregate_filter_selections, 1);
                    assert_eq!(work.take_index_bytes, 0);
                    assert_eq!(work.local_selection_capacity_bytes, 0);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn filter_domain_preserves_group_and_row_coordinates_across_a_late_gap() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let mut measure = measure(Function::Sum, Some("n"));
    measure.filter_column = Some("keep".into());
    for size in [19_usize, 65536, 65537] {
        for gap in [true, false] {
            let keep = |row: usize| row >= 3 && (!gap || row != size - 2);
            let input = source((0..size).map(|row| keep(row).then_some(true)));
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let mut groups = ReservedVec::new(context.memory())?;
                    groups.reserve(size)?;
                    groups.values.extend((0..size).map(|row| row % 7));
                    let original = GroupOrdinals::Grouped(groups);
                    let before = memory.snapshot();
                    let _pressure = (!gap && size >= 65536)
                        .then(|| {
                            memory.reserve(before.limit_bytes - before.reserved_bytes - (128 << 10))
                        })
                        .transpose()?;
                    #[cfg(debug_assertions)]
                    let work = Observation::start();
                    let selected = select(&input, &original, &measure, context)?.unwrap();
                    #[cfg(debug_assertions)]
                    {
                        let work = work.finish();
                        let index_width = if !gap {
                            0
                        } else if size <= 65536 {
                            2
                        } else {
                            4
                        };
                        assert_eq!(
                            work.take_index_bytes,
                            index_width * selected.array.len() as u64
                        );
                    }
                    let rows = logical_field_from_native_array(&selected.array, "n")?;
                    let mut execution = context.native_session().create_execution_ctx();
                    let values = rows.execute::<PrimitiveArray>(&mut execution).unwrap();
                    let wanted = (0..size).filter(|row| keep(*row));
                    let mut count = 0;
                    for (offset, row) in wanted.enumerate() {
                        assert_eq!(values.as_slice::<u64>()[offset], row as u64);
                        assert_eq!(selected.groups.at(offset), row % 7);
                        count += 1;
                    }
                    assert_eq!(count, selected.array.len());
                    assert_eq!(count, selected.groups.len());
                    Ok(())
                })
                .unwrap();
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

//! Equivalent day groups with a changing physical domain on each delivery.
use super::*;
#[cfg(debug_assertions)]
use crate::local_primitives::native_relational_observation::Session;

const DAYS: usize = 365;

fn days(start: usize, rows: usize, reverse: bool) -> ArrayRef {
    // Two codes for day zero. The last slot is never referenced.
    let labels = (0..DAYS)
        .map(|day| if reverse { DAYS - 1 - day } else { day })
        .map(|day| i64::try_from(day).unwrap())
        .chain([0, i64::MIN]);
    let codes = (start..start + rows).map(|row| {
        let day = row % DAYS;
        let slot = if day == 0 && row.is_multiple_of(2) {
            DAYS
        } else if reverse {
            DAYS - 1 - day
        } else {
            day
        };
        u16::try_from(slot).unwrap()
    });
    let padded = PrimitiveArray::from_iter([u16::MAX].into_iter().chain(codes).chain([u16::MAX]))
        .into_array();
    let codes = padded.slice(1..1 + rows).unwrap();
    input(
        DictArray::try_new(codes, PrimitiveArray::from_iter(labels).into_array())
            .unwrap()
            .into_array(),
    )
}

#[test]
fn count_partial_dictionary_consumes_only_the_visible_codes_under_one_open_state() {
    const ROWS: usize = 32_789;
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    for argument in [true, false] {
        let spec = binding(&dtype, argument);
        for sizes in [
            &[ROWS][..],
            &[0, 1, 2, 365, 366, 1_025, 2_048, 8_191, 13, 20_778],
        ] {
            session
                .with_native_execution_context(&CancellationToken::default(), |ctx| {
                    let mut aggregate = Aggregate::new(&spec, ctx.memory())?;
                    let mut start = 0;
                    for (part, &len) in sizes.iter().enumerate() {
                        let input = days(start, len, part % 2 == 1);
                        #[cfg(debug_assertions)]
                        let observer = Session::start();
                        aggregate.consume_range_batch(&input, ctx, 2048, true, ROWS)?;
                        #[cfg(debug_assertions)]
                        {
                            let counts = observer.finish();
                            if len >= 1024 {
                                assert_eq!(counts.aggregate_count_partial_input_rows, len as u64);
                                assert_eq!(counts.aggregate_count_partial_groups, DAYS as u64);
                                // One retained pair per referenced ID, before
                                // merging duplicate labels. Never one per row.
                                assert_eq!(
                                    counts.aggregate_count_partial_capacity_bytes,
                                    numeric_count_partial::partial_bytes::<i64>(DAYS + 1)?
                                );
                            }
                        }
                        start += len;
                    }
                    assert_eq!(start, ROWS);
                    let mut actual = values(&aggregate, ctx)?;
                    actual.sort_unstable();
                    let expected: Vec<_> = (0..DAYS)
                        .map(|day| (day as i128, (day..ROWS).step_by(DAYS).count() as u64))
                        .collect();
                    assert_eq!(actual, expected);
                    Ok(())
                })
                .unwrap();
            assert_eq!(session.memory().snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn count_partial_dictionary_requires_credit_and_validates_only_the_committed_interval() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let spec = binding(&dtype, false);
    let token = CancellationToken::default();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&token, |ctx| {
            let mut aggregate = Aggregate::new(&spec, ctx.memory())?;
            let make = |last: u8| {
                let codes = PrimitiveArray::from_iter(
                    [u8::MAX]
                        .into_iter()
                        .chain((0..4096).map(|i| u8::try_from(i % 4).unwrap()))
                        .chain([last, u8::MAX]),
                )
                .into_array();
                let labels = PrimitiveArray::from_iter([7_i64, -3, 7, i64::MAX]).into_array();
                let dict = DictArray::try_new(codes, labels).unwrap().into_array();
                input(dict.slice(1..4098).unwrap())
            };
            let good = make(2);
            let initial = memory.snapshot().reserved_bytes;
            let budget = numeric_count_partial::dictionary_bytes::<i64>(4)?;
            let held = memory.reserve(memory.snapshot().limit_bytes - initial - budget + 1)?;
            assert!(!try_consume(&mut aggregate, &good, ctx, 1024)?);
            assert_eq!(memory.snapshot().reserved_bytes, initial + held.bytes());
            drop(held);
            assert_eq!(memory.snapshot().reserved_bytes, initial);
            assert_eq!(aggregate.groups.as_ref().unwrap().rows(), 0);
            let malformed = make(4);
            let error = try_consume(&mut aggregate, &malformed, ctx, 1024).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("dictionary code exceeded values length"),
                "{error}"
            );
            assert_eq!(aggregate.groups.as_ref().unwrap().rows(), 0);
            assert_eq!(memory.snapshot().reserved_bytes, initial);
            assert!(try_consume(&mut aggregate, &good, ctx, 1024)?);
            assert_eq!(
                values(&aggregate, ctx)?,
                [(-3, 1024), (7, 2049), (i128::from(i64::MAX), 1024)]
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn count_partial_sparse_view_keeps_selected_preparation_and_does_not_build_a_histogram() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            // Price both counters and weighted pairs. Four slots can fit in
            // the credit for six visible i64 pairs, but not in five.
            for rows in [5, 6] {
                let labels = PrimitiveArray::from_iter(0..4_i64).into_array();
                let codes =
                    PrimitiveArray::from_iter([3_u8, 1, 1, 2, 0, 0][..rows].iter().copied())
                        .into_array();
                let key = DictArray::try_new(codes, labels).unwrap().into_array();
                assert_eq!(super::super::dictionary(&key, ctx)?.is_some(), rows == 6);
                let spec = binding(key.dtype(), false);
                let mut aggregate = Aggregate::new(&spec, ctx.memory())?;
                aggregate.consume_reordered_count(&input(key), ctx, 1024)?;
                assert_eq!(
                    values(&aggregate, ctx)?,
                    [(0, rows as u64 - 4), (1, 2), (2, 1), (3, 1)]
                );
            }
            let labels = PrimitiveArray::from_iter(0..8192_i64).into_array();
            let codes = PrimitiveArray::from_iter([8191_u16, 1, 1]).into_array();
            let key = DictArray::try_new(codes, labels).unwrap().into_array();
            assert!(super::super::dictionary(&key, ctx)?.is_none());
            let spec = binding(key.dtype(), false);
            let mut aggregate = Aggregate::new(&spec, ctx.memory())?;
            aggregate.consume_reordered_count(&input(key), ctx, 1024)?;
            assert_eq!(values(&aggregate, ctx)?, [(1, 2), (8191, 1)]);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn count_partial_reuses_the_resolved_dictionary_mask() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mask = Validity::Array(BoolArray::from_iter([true; 12]).into_array());
            let codes =
                PrimitiveArray::new(vec![0_u8, 1, 0, 1, 1, 1, 0, 1, 0, 1, 1, 1], mask).into_array();
            let labels = PrimitiveArray::from_iter([9_i64, 7]).into_array();
            let key = DictArray::try_new(codes, labels).unwrap().into_array();
            let spec = binding(key.dtype(), false);
            let mut aggregate = Aggregate::new(&spec, context.memory())?;
            assert!(try_consume(&mut aggregate, &input(key), context, 1024)?);
            assert_eq!(values(&aggregate, context)?, [(7, 8), (9, 4)]);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

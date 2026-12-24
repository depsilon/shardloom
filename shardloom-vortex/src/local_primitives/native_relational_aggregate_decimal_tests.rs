//! A typed batch must match the ordered scalar reference, including the
//! committed prefix on malformed storage and the lifetime of each credit.

use super::*;
use crate::{
    local_primitives::native_local_selection::LocalSelection,
    resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{arrays::DecimalArray, dtype::i256, validity::Validity};

#[test]
fn decimal_batches_keep_typed_width_validity_and_filtered_group_positions() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut groups = ReservedVec::new(&memory)?;
            for group in [0, 1, 2, 0, 1, 2, 2] {
                groups.push(group)?;
            }
            let groups = GroupOrdinals::Grouped(groups);
            let mut selection = LocalSelection::new(7, context)?;
            for row in [5, 4, 3, 1, 5] {
                selection.push(row)?;
            }
            let ordinals = groups.select(selection);
            let dtype = DecimalDType::new(2, 1);
            macro_rules! batch {
                ($values:expr) => {{
                    let array = DecimalArray::new(
                        $values.into(),
                        dtype,
                        Validity::from_iter([true, false, true, true, true]),
                    )
                    .into_array();
                    let input = keys(&array, context)?;
                    let mut expected = [native_decimal_reduce::Total::default(); 6];
                    for (row, group) in ordinals.iter() {
                        if let Cell::Decimal(value, source) = input.raw_cell(row)? {
                            expected[group * 2 + 1].add(value, source)?;
                        }
                    }
                    let mut actual = [native_decimal_reduce::Total::default(); 6];
                    let pressure = memory.reserve(
                        memory.snapshot().limit_bytes - memory.snapshot().reserved_bytes,
                    )?;
                    let before = memory.snapshot();
                    #[cfg(debug_assertions)]
                    let observed =
                        crate::local_primitives::native_relational_observation::Session::start();
                    accumulate_decimal(&mut actual, &ordinals, &input, 2, 1, dtype, context)?;
                    #[cfg(debug_assertions)]
                    assert_eq!(observed.finish().decimal_operand_batches, 1);
                    assert_eq!(
                        before.denied_reservations,
                        memory.snapshot().denied_reservations
                    );
                    assert_eq!(actual, expected);
                    assert_eq!(actual[1].finish(dtype, false)?, Some(37));
                    assert_eq!(actual[3].finish(dtype, false)?, Some(-65));
                    assert_eq!(actual[5].finish(dtype, false)?, Some(46));
                    assert_eq!(actual[5].count(), 2);
                    drop(pressure);
                }};
            }
            batch!(vec![44_i8, i8::MIN, 37, -65, 2]);
            batch!(vec![44_i16, i16::MIN, 37, -65, 2]);
            batch!(vec![44_i32, i32::MIN, 37, -65, 2]);
            batch!(vec![44_i64, i64::MIN, 37, -65, 2]);
            batch!(vec![44_i128, i128::MIN, 37, -65, 2]);
            batch!(vec![
                i256::from_i128(44),
                i256::MIN,
                i256::from_i128(37),
                i256::from_i128(-65),
                i256::from_i128(2)
            ]);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_batches_preserve_failure_order_and_wide_cancellation() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |context| {
        let dtype = DecimalDType::new(38, 0);
        let max = 10_i128.pow(38) - 1;
        for (bad, later) in [
            (i256::MAX, i256::from_i128(max + 1)),
            (i256::from_i128(max + 1), i256::MIN),
        ] {
            let top = i256::from_i128(max);
            let array = DecimalArray::new(
                vec![top, top, i256::from_i128(-max), bad, later].into(),
                dtype,
                Validity::NonNullable,
            )
            .into_array();
            let input = keys(&array, context)?;
            let mut state = [native_decimal_reduce::Total::default()];
            let expected = input.raw_cell(3).unwrap_err();
            let error = accumulate_decimal(
                &mut state,
                &GroupOrdinals::Scalar(5),
                &input,
                1,
                0,
                dtype,
                context,
            )
            .unwrap_err();
            assert_eq!(expected.to_string(), error.to_string());
            assert_eq!(state[0].count(), 3);
            assert_eq!(state[0].finish(dtype, false)?, Some(max));
            let before = state;
            for (len, source) in [(4, dtype), (6, dtype), (5, DecimalDType::new(38, 1))] {
                assert!(
                    accumulate_decimal(
                        &mut state,
                        &GroupOrdinals::Scalar(len),
                        &input,
                        1,
                        0,
                        source,
                        context
                    )
                    .is_err()
                );
                assert_eq!(state, before);
            }
        }

        let array = DecimalArray::new(vec![i128::MIN; 2049].into(), dtype, Validity::AllInvalid)
            .into_array();
        let input = keys(&array, context)?;
        let mut state = [native_decimal_reduce::Total::default()];
        let rows = GroupOrdinals::Scalar(array.len());
        accumulate_decimal(&mut state, &rows, &input, 1, 0, dtype, context)?;
        token.cancel();
        let error =
            accumulate_decimal(&mut state, &rows, &input, 1, 0, dtype, context).unwrap_err();
        assert!(error.to_string().contains("cancel"));
        assert_eq!(state[0].count(), 0);
        Ok(())
    });
    assert!(result.unwrap_err().to_string().contains("cancel"));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

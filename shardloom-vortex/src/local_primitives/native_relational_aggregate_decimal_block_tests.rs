use super::*;
use crate::{
    local_primitives::{native_capacity::ReservedVec, native_relational_expression::keys},
    resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    array::{IntoArray as _, arrays::DecimalArray, dtype::i256, validity::Validity},
    buffer::Buffer,
};

#[test]
fn decimal_blocks_match_checked_totals_for_every_group_width_and_partial_tail() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for n in [0, 1, 127, 128, 1023, 1024, 1025, 2049] {
                for groups in [1, 2, GROUPS, GROUPS + 1] {
                    for precision in [4, 18, 35, 36, 38] {
                        let dtype = DecimalDType::new(precision, 2);
                        let max = 10_i128.pow(u32::from(precision)) - 1;
                        let mut data = Vec::new();
                        let mut valid = Vec::new();
                        let mut mapping = ReservedVec::new(ctx.memory())?;
                        mapping.reserve(n)?;
                        let mut expected = vec![Total::default(); groups * 3];
                        let mut actual = expected.clone();
                        for row in 0..n {
                            let group = (row * 17 + row / 9) % groups;
                            let present = row % 13 != 0 && (groups == 1 || group != groups - 1);
                            let value = match row % 5 {
                                0 | 1 => max,
                                2 => -max,
                                3 => -7,
                                _ => 0,
                            };
                            mapping.values.push(group);
                            valid.push(present);
                            data.push(if present { value } else { i128::MIN });
                            if present {
                                expected[group * 3 + 1].add(value, dtype)?;
                            }
                        }
                        let input = DecimalArray::try_new(
                            Buffer::from(data),
                            dtype,
                            Validity::from_iter(valid),
                        )
                        .unwrap()
                        .into_array();
                        let column = keys(&input, ctx)?;
                        let ordinals = if groups == 1 {
                            GroupOrdinals::Scalar(n)
                        } else {
                            GroupOrdinals::Grouped(mapping)
                        };
                        accumulate(&mut actual, &ordinals, &column, 3, 1, dtype, ctx)?;
                        assert_eq!(
                            actual, expected,
                            "rows {n}, groups {groups}, precision {precision}"
                        );
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_blocks_keep_the_valid_prefix_and_ignore_bad_null_payloads() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let dtype = DecimalDType::new(3, 2);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for bad in [0, 1, 127, 1023, 1024, 1025, 2328] {
                let mut data = vec![11_i128; 2329];
                data[bad] = -1000;
                let validity = Validity::from_iter((0..data.len()).map(|i| i == bad || i % 7 != 1));
                for (i, v) in data.iter_mut().enumerate() {
                    if i != bad && i % 7 == 1 {
                        *v = i128::MIN;
                    }
                }
                let mut reference = Total::default();
                for i in 0..bad {
                    if i % 7 != 1 {
                        reference.add(11, dtype)?;
                    }
                }
                let array = DecimalArray::try_new(Buffer::from(data), dtype, validity)
                    .unwrap()
                    .into_array();
                let column = keys(&array, ctx)?;
                let mut total = [Total::default()];
                let error = accumulate(
                    &mut total,
                    &GroupOrdinals::Scalar(array.len()),
                    &column,
                    1,
                    0,
                    dtype,
                    ctx,
                )
                .unwrap_err();
                let expected = column.raw_cell(bad).err().unwrap();
                assert_eq!(error.to_string(), expected.to_string());
                assert_eq!(total[0], reference);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_blocks_preserve_physical_width_nulls_and_ordered_precision_errors() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let dtype = DecimalDType::new(2, 0);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let n = 1025;
            let mut expected = Total::default();
            for _ in 0..n {
                expected.add(-3, dtype)?;
            }
            macro_rules! compare {
                ($value:expr) => {{
                    let input = DecimalArray::try_new(
                        Buffer::from(vec![$value; n]),
                        dtype,
                        Validity::NonNullable,
                    )
                    .unwrap()
                    .into_array();
                    let mut total = [Total::default()];
                    accumulate(
                        &mut total,
                        &GroupOrdinals::Scalar(n),
                        &keys(&input, ctx)?,
                        1,
                        0,
                        dtype,
                        ctx,
                    )?;
                    assert_eq!(total[0], expected);
                }};
            }
            compare!(-3_i8);
            compare!(-3_i16);
            compare!(-3_i32);
            compare!(-3_i64);
            compare!(-3_i128);
            compare!(i256::from_i128(-3_i128));
            let mut data = vec![i256::from_i128(8_i128); n];
            data[0] = i256::MAX;
            data[512] = i256::MIN;
            data[514] = i256::from_i128(100_i128);
            let array = DecimalArray::try_new(
                Buffer::from(data),
                dtype,
                Validity::from_iter((0..n).map(|i| i != 0)),
            )
            .unwrap()
            .into_array();
            let mut total = [Total::default()];
            let err = accumulate(
                &mut total,
                &GroupOrdinals::Scalar(n),
                &keys(&array, ctx)?,
                1,
                0,
                dtype,
                ctx,
            )
            .unwrap_err();
            assert!(err.to_string().contains("signed 128-bit storage"), "{err}");
            assert_eq!(total[0].count(), 511);
            assert_eq!(total[0].finish(dtype, false)?, Some(4088));
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_blocks_respect_cancellation_before_the_first_update() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let err = session
        .with_native_execution_context(&token, |ctx| {
            let dtype = DecimalDType::new(12, 2);
            let array = DecimalArray::try_new(
                Buffer::from(vec![7_i128; 1024]),
                dtype,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            let column = keys(&array, ctx)?;
            let mut total = [Total::default()];
            token.cancel();
            let result = accumulate(
                &mut total,
                &GroupOrdinals::Scalar(1024),
                &column,
                1,
                0,
                dtype,
                ctx,
            );
            assert_eq!(total[0].count(), 0);
            result
        })
        .unwrap_err();
    assert!(err.to_string().contains("cancel"));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

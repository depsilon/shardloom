use super::*;
use crate::{
    local_primitives::{native_capacity::ReservedVec, native_relational_expression::keys},
    native_provider_memory::decimal,
    resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    array::{dtype::i256, validity::Validity},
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
                        let input =
                            decimal::fixture(Buffer::from(data), dtype, Validity::from_iter(valid));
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
fn decimal_blocks_keep_exact_totals_when_a_wide_domain_has_small_values_and_late_outliers() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let domain = DecimalDType::new(38, 6);
            let large = 10_i128.pow(38) - 1;
            for stop in [0, 1, 1023, 1024, 1025, 4096] {
                let mut data = vec![254_000_000_i128; 4096];
                if stop < data.len() {
                    data[stop..stop + 4].copy_from_slice(&[large, large, -large, -large]);
                }
                let mut expected = Total::default();
                for &value in &data {
                    expected.add(value, domain)?;
                }
                let rows = data.len();
                let input = decimal::fixture(Buffer::from(data), domain, Validity::NonNullable);
                let prepared = keys(&input, ctx)?;
                let mut actual = [Total::default()];
                #[cfg(debug_assertions)]
                let observation =
                    crate::local_primitives::native_relational_observation::Session::start();
                accumulate(
                    &mut actual,
                    &GroupOrdinals::Scalar(rows),
                    &prepared,
                    1,
                    0,
                    domain,
                    ctx,
                )?;
                assert_eq!(actual[0], expected, "outlier {stop}");
                #[cfg(debug_assertions)]
                {
                    let work = observation.finish();
                    assert_eq!(work.decimal_sequential_adds, (rows - stop) as u64);
                    assert_eq!(work.decimal_block_rows, stop as u64);
                    assert_eq!(work.decimal_block_merges, stop.div_ceil(ROWS) as u64);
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
                let array = decimal::fixture(Buffer::from(data), dtype, validity);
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
                    let input = decimal::fixture(
                        Buffer::from(vec![$value; n]),
                        dtype,
                        Validity::NonNullable,
                    );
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
            let array = decimal::fixture(
                Buffer::from(data),
                dtype,
                Validity::from_iter((0..n).map(|i| i != 0)),
            );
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
fn decimal_blocks_keep_the_checked_prefix_across_large_values_and_nullable_storage() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let domain = DecimalDType::new(38, 2);
            let limit = i128::try_from(COEFFICIENT_LIMIT).unwrap();
            for signed in [limit, -limit] {
                for outlier in [None, Some(29), Some(1023), Some(1024)] {
                    let mut expected = vec![Total::default(); 4];
                    let mut actual = expected.clone();
                    let mut mapping = ReservedVec::new(ctx.memory())?;
                    let mut values = vec![signed; 2051];
                    mapping.reserve(values.len())?;
                    for (i, v) in values.iter_mut().enumerate() {
                        let slot = i % 2;
                        mapping.values.push(slot);
                        if i == 371 || i == 1749 {
                            *v = i128::MIN;
                        } else if i < 1749 {
                            if Some(i) == outlier {
                                *v += signed.signum();
                            }
                            expected[slot * 2 + 1].add(*v, domain)?;
                        }
                    }
                    let validity = Validity::from_iter((0..values.len()).map(|i| i != 371));
                    let input = decimal::fixture(Buffer::from(values), domain, validity);
                    let keys = keys(&input, ctx)?;
                    let err = accumulate(
                        &mut actual,
                        &GroupOrdinals::Grouped(mapping),
                        &keys,
                        2,
                        1,
                        domain,
                        ctx,
                    )
                    .unwrap_err();
                    assert_eq!(
                        err.to_string(),
                        keys.raw_cell(1749).unwrap_err().to_string()
                    );
                    assert_eq!(actual, expected);
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn touched_groups_preserve_uncommitted_suffix_and_first_decimal_error() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let dtype = DecimalDType::new(38, 2);
            let maximum = 10_i128.pow(38) - 1;
            let n = 2_201;
            for bad in [None, Some(0), Some(31), Some(1_029), Some(n - 1)] {
                let mut prior = vec![Total::default(); 175 * 3];
                let mut ids = ReservedVec::new(ctx.memory())?;
                let mut values = Vec::new();
                let mut valid = Vec::new();
                ids.reserve(n)?;
                for row in 0..n {
                    let group = match row {
                        47..=50 => 1,
                        114..=119 => 33,
                        _ => ((row / 3) * 16) % 175,
                    };
                    ids.values.push(group);
                    valid.push(Some(row) == bad || row % 31 != 17);
                    values.push(if Some(row) == bad || !valid[row] {
                        i128::MIN
                    } else {
                        match row {
                            47 | 48 => maximum,
                            49 | 50 => -maximum,
                            _ => i128::try_from(row).unwrap() - 5,
                        }
                    });
                }
                // Force sticky wide state before the first row for this slot.
                for x in [maximum, maximum, -maximum, -maximum] {
                    prior[33 * 3 + 2].add(x, dtype)?;
                }
                let array =
                    decimal::fixture(Buffer::from(values), dtype, Validity::from_iter(valid));
                let column = keys(&array, ctx)?;
                let mut expected = prior.clone();
                let mut error = None;
                for (row, &group) in ids.values.iter().enumerate() {
                    match column.raw_cell(row) {
                        Ok(Cell::Null) => {}
                        Ok(Cell::Decimal(value, t)) => expected[3 * group + 2].add(value, t)?,
                        Err(e) => {
                            error = Some(e.to_string());
                            break;
                        }
                        _ => unreachable!(),
                    }
                }
                let actual = accumulate(
                    &mut prior,
                    &GroupOrdinals::Grouped(ids),
                    &column,
                    3,
                    2,
                    dtype,
                    ctx,
                );
                assert_eq!(actual.err().map(|e| e.to_string()), error);
                assert_eq!(prior, expected, "first invalid slot {bad:?}");
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn touched_groups_resolve_duplicate_filtered_positions_before_updating() {
    use crate::local_primitives::native_local_selection::LocalSelection;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let dtype = DecimalDType::new(15, 2);
            let mut groups = ReservedVec::new(ctx.memory())?;
            let mut selection = LocalSelection::new(1000, ctx)?;
            let mut expected = vec![Total::default(); 1_000];
            let mut values = Vec::new();
            let mut valid = Vec::new();
            for i in 0..1000 {
                groups.push(999 - i)?;
            }
            for row in 0..2_205 {
                let pos = [18, 2, 34, 18, 133, 197, 18][row % 7];
                selection.push(pos)?;
                let x = i128::try_from(row).unwrap() - 215;
                let live = row % 29 != 0;
                if live {
                    expected[999 - pos].add(x, dtype)?;
                }
                values.push(if live { x } else { i128::MAX });
                valid.push(live);
            }
            let array = decimal::fixture(Buffer::from(values), dtype, Validity::from_iter(valid));
            let column = keys(&array, ctx)?;
            let mut actual = vec![Total::default(); 1_000];
            let source = GroupOrdinals::Grouped(groups);
            accumulate(
                &mut actual,
                &source.select(selection),
                &column,
                1,
                0,
                dtype,
                ctx,
            )?;
            assert_eq!(actual, expected);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[cfg(feature = "vortex-write")]
#[test]
fn touched_groups_stop_at_count_overflow_before_a_later_precision_error() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let dtype = DecimalDType::new(4, 2);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut totals = vec![Total::default(); 19];
            totals[18] = Total::from_spill_parts([0; 32], u64::MAX - 1);
            let mut mapping = ReservedVec::new(ctx.memory())?;
            let mut data = vec![1_i128; ROWS];
            data[66] = 10_000;
            for i in 0..ROWS {
                mapping.push(if i == 59 || i == 65 { 18 } else { i % 9 })?;
            }
            let values = decimal::fixture(Buffer::from(data), dtype, Validity::NonNullable);
            let mut expected = totals.clone();
            for &group in &mapping.values[..65] {
                expected[group].add(1, dtype)?;
            }
            let error = accumulate(
                &mut totals,
                &GroupOrdinals::Grouped(mapping),
                &keys(&values, ctx)?,
                1,
                0,
                dtype,
                ctx,
            )
            .unwrap_err();
            assert!(error.to_string().contains("count overflow"), "{error}");
            assert_eq!(totals, expected);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn touched_groups_validate_every_physical_width_and_skip_invalid_null_payloads() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let dtype = DecimalDType::new(2, 0);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let n = ROWS + 1;
            let mut mapping = ReservedVec::new(ctx.memory())?;
            let mut expected = vec![Total::default(); 31_000];
            for row in 0..n {
                let group = 30_999 - (row / 3) % 175;
                mapping.push(group)?;
                if row % 23 != 5 {
                    expected[group].add(-3, dtype)?;
                }
            }
            let ordinals = GroupOrdinals::Grouped(mapping);
            macro_rules! check {
                ($coefficient:expr,$invalid:expr) => {{
                    let values = Buffer::from(
                        (0..n)
                            .map(|row| {
                                if row % 23 == 5 {
                                    $invalid
                                } else {
                                    $coefficient
                                }
                            })
                            .collect::<Vec<_>>(),
                    );
                    let input = decimal::fixture(
                        values,
                        dtype,
                        Validity::from_iter((0..n).map(|row| row % 23 != 5)),
                    );
                    let mut actual = vec![Total::default(); expected.len()];
                    accumulate(
                        &mut actual,
                        &ordinals,
                        &keys(&input, ctx)?,
                        1,
                        0,
                        dtype,
                        ctx,
                    )?;
                    assert_eq!(actual, expected);
                }};
            }
            check!(-3_i8, i8::MIN);
            check!(-3_i16, i16::MIN);
            check!(-3_i32, i32::MIN);
            check!(-3_i64, i64::MIN);
            check!(-3_i128, i128::MIN);
            check!(i256::from_i128(-3), i256::from_i128(i128::MIN));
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
            let array = decimal::fixture(
                Buffer::from(vec![7_i128; 1024]),
                dtype,
                Validity::NonNullable,
            );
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

use super::*;
use vortex::array::{
    IntoArray as _, VortexSessionExecute as _,
    arrays::{DecimalArray, DictArray, ExtensionArray, VarBinArray},
    dtype::Nullability,
    extension::datetime::{Date, TimeUnit, Timestamp},
    validity::Validity,
};

fn key(array: &ArrayRef, memory: &LiveMemoryPool) -> KeyColumn {
    KeyColumn::new(
        array,
        &mut vortex::session::VortexSession::empty().create_execution_ctx(),
        memory,
        &CancellationToken::default(),
    )
    .unwrap()
}

fn hash(column: &KeyColumn, row: usize) -> (bool, u64) {
    let mut hash = rustc_hash::FxHasher::default();
    (column.hash_into(row, &mut hash).unwrap(), hash.finish())
}

#[test]
fn native_typed_keys_compare_nullable_integers_and_dictionary_bytes_once() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let number = key(
        &PrimitiveArray::from_option_iter([Some(-7_i16), None, Some(7)]).into_array(),
        &memory,
    );
    let wider = key(
        &PrimitiveArray::from_option_iter([Some(7_u64), Some(u64::MAX), None]).into_array(),
        &memory,
    );
    let dictionary = DictArray::try_new(
        PrimitiveArray::from_option_iter([Some(2_u8), None, Some(0), Some(1)]).into_array(),
        VarBinViewArray::from_iter_nullable_str([None, Some(""), Some("東京\0long label")])
            .into_array(),
    )
    .unwrap()
    .into_array();
    let words = key(&dictionary, &memory);
    assert!(matches!(&words, KeyColumn::Variable(owner) if owner.codes.is_some()));
    let raw = VarBinViewArray::from_iter_nullable_str([
        Some("東京\0long label"),
        None,
        Some(""),
        Some("東京\0long labeL"),
    ])
    .into_array();
    let direct = KeyColumn::for_membership(
        &raw,
        &mut vortex::session::VortexSession::empty().create_execution_ctx(),
        &memory,
        &CancellationToken::default(),
    )
    .unwrap();
    let reserved = memory.snapshot().reserved_bytes;
    #[cfg(debug_assertions)]
    let observation = super::super::native_relational_observation::Session::start();
    assert!(number.equals_at(2, &wider, 0, false).unwrap());
    assert!(!number.equals_at(0, &wider, 1, true).unwrap());
    assert!(number.equals_at(1, &wider, 2, true).unwrap());
    assert!(!number.equals_at(1, &wider, 2, false).unwrap());
    assert_eq!(hash(&number, 2), hash(&wider, 0));
    assert!(words.equals_at(0, &direct, 0, false).unwrap());
    assert!(!words.equals_at(0, &direct, 3, true).unwrap());
    assert!(words.equals_at(3, &direct, 2, false).unwrap());
    assert!(words.equals_at(1, &direct, 1, true).unwrap());
    assert!(!words.equals_at(2, &direct, 1, false).unwrap());
    assert_eq!(hash(&words, 0), hash(&direct, 0));
    #[cfg(debug_assertions)]
    {
        let counts = observation.finish();
        assert_eq!(
            (
                counts.variable_key_indices,
                counts.variable_key_buffers,
                counts.integer_key_cells,
                counts.variable_hash_on_demand_values,
            ),
            (5 * 2 + 2, 0, 0, 1)
        );
    }
    assert_eq!(memory.snapshot().reserved_bytes, reserved);
    for nulls_equal in [false, true] {
        for (left, right) in [(&number, &wider), (&words, &direct)] {
            for i in 0..left.len() {
                for j in 0..right.len() {
                    let expected = left.cell(i).unwrap() == right.cell(j).unwrap()
                        && (nulls_equal || !left.is_null(i).unwrap());
                    assert_eq!(left.equals_at(i, right, j, nulls_equal).unwrap(), expected);
                    assert_eq!(right.equals_at(j, left, i, nulls_equal).unwrap(), expected);
                }
            }
            assert!(left.equals_at(1, right, right.len(), nulls_equal).is_err());
            assert!(left.equals_at(usize::MAX, right, 1, nulls_equal).is_err());
        }
    }
    drop((number, wider, words, direct));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_typed_keys_integer_hash_keeps_exact_signed_tags_at_every_width() {
    let memory = LiveMemoryPool::new(4096).unwrap();
    macro_rules! check {
        ($($ty:ty),+) => { $(
            let values = PrimitiveArray::from_option_iter([
                Some(<$ty>::MIN), Some(0), None, Some(<$ty>::MAX),
            ]).into_array();
            let owner = key(&values, &memory);
            for row in 0..values.len() {
                let mut expected = rustc_hash::FxHasher::default();
                let cell = owner.cell(row).unwrap();
                match cell {
                    Cell::NegativeInteger(n) => {
                        expected.write_u8(1);
                        expected.write_i64(n);
                    }
                    Cell::NonnegativeInteger(n) => {
                        expected.write_u8(2);
                        expected.write_u64(n);
                    }
                    Cell::Null => expected.write_u8(0),
                    _ => panic!("unexpected integer cell"),
                }
                assert_eq!(hash(&owner, row), (cell != Cell::Null, expected.finish()));
            }
            assert!(owner.hash_into(values.len(), &mut rustc_hash::FxHasher::default()).is_err());
        )+ };
    }
    check!(i8, i16, i32, i64, u8, u16, u32, u64);
}

#[test]
fn native_typed_keys_equality_still_observes_invalid_codes_across_nulls() {
    let memory = LiveMemoryPool::new(4096).unwrap();
    let dictionary = DictArray::try_new(
        PrimitiveArray::from_option_iter([Some(0_u8), None, Some(2)]).into_array(),
        VarBinViewArray::from_iter_str(["one"]).into_array(),
    )
    .unwrap()
    .into_array();
    let words = key(&dictionary, &memory);
    for nulls_equal in [false, true] {
        assert!(words.equals_at(0, &words, 0, nulls_equal).unwrap());
        for (a, b) in [(2, 1), (1, 2), (2, usize::MAX)] {
            let error = words.equals_at(a, &words, b, nulls_equal).unwrap_err();
            assert!(error.to_string().contains("dictionary code exceeds"));
        }
        let error = words
            .equals_at(usize::MAX, &words, 2, nulls_equal)
            .unwrap_err();
        assert!(error.to_string().contains("null-check row index"));
    }
}

#[test]
fn native_typed_keys_binary_dictionary_domains_preserve_bytes_nulls_and_credits() {
    let memory = LiveMemoryPool::new(4096).unwrap();
    let a = DictArray::try_new(
        PrimitiveArray::from_iter([2u8, 1, 0, 3, 2]).into_array(),
        VarBinArray::from(vec![
            None,
            Some(&b""[..]),
            Some(&b"\xff\0"[..]),
            Some(&b"\0"[..]),
        ])
        .into_array(),
    )
    .unwrap()
    .into_array();
    let b = DictArray::try_new(
        PrimitiveArray::from_iter([0u16, 3, 1, 2, 0]).into_array(),
        VarBinArray::from(vec![
            Some(&b"\xff\0"[..]),
            None,
            Some(&b"\0"[..]),
            Some(&b""[..]),
        ])
        .into_array(),
    )
    .unwrap()
    .into_array();
    let left = key(&a, &memory);
    let right = key(&b, &memory);
    drop((a, b));
    for row in 0..5 {
        assert_eq!(left.cell(row).unwrap(), right.cell(row).unwrap());
        assert_eq!(hash(&left, row), hash(&right, row));
        assert!(left.equals_at(row, &right, row, true).unwrap());
    }
    assert!(!left.equals_at(2, &right, 2, false).unwrap());
    assert_eq!(left.compare_at(1, &right, 3).unwrap(), Ordering::Less);
    assert_eq!(left.compare_at(3, &right, 0).unwrap(), Ordering::Less);
    assert_eq!(memory.snapshot().reserved_bytes, 8 * 8);
    let text = key(&VarBinViewArray::from_iter_str([""]).into_array(), &memory);
    assert!(left.compare_at(1, &text, 0).is_err());
    assert_ne!(hash(&left, 1), hash(&text, 0));
    drop((left, right, text));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_typed_keys_decimal_equality_is_exact_across_physical_widths() {
    let memory = LiveMemoryPool::new(4096).unwrap();
    let dtype = DecimalDType::new(3, 1);
    let narrow = key(
        &DecimalArray::from_option_iter([Some(-99i16), Some(0), None, Some(99)], dtype)
            .into_array(),
        &memory,
    );
    let wide = key(
        &DecimalArray::from_option_iter([Some(-99i128), Some(0), None, Some(99)], dtype)
            .into_array(),
        &memory,
    );
    for row in 0..4 {
        assert_eq!(narrow.cell(row).unwrap(), wide.cell(row).unwrap());
        assert_eq!(hash(&narrow, row), hash(&wide, row));
    }
    assert_eq!(narrow.compare_at(0, &wide, 3).unwrap(), Ordering::Less);
    let scale = key(
        &DecimalArray::from_option_iter([Some(0i128)], DecimalDType::new(3, 2)).into_array(),
        &memory,
    );
    let precision = key(
        &DecimalArray::from_option_iter([Some(0i128)], DecimalDType::new(4, 1)).into_array(),
        &memory,
    );
    for different in [scale, precision] {
        assert!(narrow.compare_at(1, &different, 0).is_err());
        assert_ne!(hash(&narrow, 1), hash(&different, 0));
    }
    let edge = 10i128.pow(38) - 1;
    let extremes = key(
        &DecimalArray::from_option_iter([Some(-edge), Some(edge)], DecimalDType::new(38, 6))
            .into_array(),
        &memory,
    );
    assert_eq!(
        extremes.compare_at(0, &extremes, 1).unwrap(),
        Ordering::Less
    );
    assert_eq!(
        extremes.cell(1).unwrap(),
        Cell::Decimal(edge, DecimalDType::new(38, 6))
    );
}

#[test]
fn native_typed_keys_bind_decimal_storage_once_and_keep_the_source_owner() {
    use std::sync::Arc;
    use vortex::array::dtype::i256;

    let memory = LiveMemoryPool::new(1 << 16).unwrap();
    let producer = LiveMemoryPool::new(8192).unwrap();
    let dtype = DecimalDType::new(2, 1);
    let wide = [
        Some(i256::from_i128(-99)),
        Some(i256::ZERO),
        None,
        Some(i256::from_i128(99)),
    ];
    let reference = key(
        &DecimalArray::from_option_iter([Some(-99i128), Some(0), None, Some(99)], dtype)
            .into_array(),
        &memory,
    );
    for input in [
        DecimalArray::from_option_iter([Some(-99i8), Some(0), None, Some(99)], dtype),
        DecimalArray::from_option_iter([Some(-99i16), Some(0), None, Some(99)], dtype),
        DecimalArray::from_option_iter([Some(-99i32), Some(0), None, Some(99)], dtype),
        DecimalArray::from_option_iter([Some(-99i64), Some(0), None, Some(99)], dtype),
        DecimalArray::from_option_iter([Some(-99i128), Some(0), None, Some(99)], dtype),
        DecimalArray::from_option_iter(wide, dtype),
    ] {
        let input = input
            .into_array()
            .with_retained_owner(Arc::new(producer.reserve(8192).unwrap()))
            .unwrap();
        #[cfg(debug_assertions)]
        let work = crate::local_primitives::native_relational_observation::Session::start();
        let column = key(&input, &memory);
        drop(input);
        assert_eq!(producer.snapshot().reserved_bytes, 8192);
        for row in [3, 1, 0, 2, 3, 0] {
            assert_eq!(column.cell(row).unwrap(), reference.cell(row).unwrap());
            assert_eq!(hash(&column, row), hash(&reference, row));
        }
        #[cfg(debug_assertions)]
        assert_eq!(work.finish().decimal_buffer_bindings, 1);
        drop(column);
        assert_eq!(producer.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn native_typed_keys_only_narrow_live_wide_decimal_values() {
    use vortex::array::dtype::i256;

    let memory = LiveMemoryPool::new(4096).unwrap();
    let dtype = DecimalDType::new(38, 4);
    let edge = 10i128.pow(38) - 1;
    let values = DecimalArray::new(
        vec![
            i256::MAX,
            i256::from_i128(-edge),
            i256::from_i128(edge + 1),
            i256::MIN,
            i256::from_i128(edge),
        ]
        .into(),
        dtype,
        Validity::from_iter([false, true, true, true, true]),
    )
    .into_array();
    let column = key(&values, &memory);
    assert_eq!(column.cell(0).unwrap(), Cell::Null);
    assert!(!hash(&column, 0).0);
    assert_eq!(column.cell(4).unwrap(), Cell::Decimal(edge, dtype));
    assert_eq!(column.cell(1).unwrap(), Cell::Decimal(-edge, dtype));
    for (row, expected) in [(2, "declared precision"), (3, "signed 128-bit storage")] {
        assert!(column.cell(row).unwrap_err().to_string().contains(expected));
    }
    assert!(column.cell(5).is_err());
    drop(column);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_typed_keys_invalid_decimal_is_fallible_and_hidden_null_storage_is_ignored() {
    let memory = LiveMemoryPool::new(4096).unwrap();
    let values = DecimalArray::new(
        vec![9i128, 10, i128::MIN].into(),
        DecimalDType::new(1, 0),
        Validity::from_iter([true, true, false]),
    )
    .into_array();
    let column = key(&values, &memory);
    assert_eq!(
        column.cell(0).unwrap(),
        Cell::Decimal(9, DecimalDType::new(1, 0))
    );
    assert!(
        column
            .cell(1)
            .unwrap_err()
            .to_string()
            .contains("declared precision")
    );
    assert_eq!(column.cell(2).unwrap(), Cell::Null);
    assert!(!hash(&column, 2).0);
    assert!(column.cell(3).is_err());
}

#[test]
fn native_typed_keys_temporal_domains_keep_full_ranges_and_logical_identity() {
    let memory = LiveMemoryPool::new(4096).unwrap();
    let days = key(
        &ExtensionArray::new(
            Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
            PrimitiveArray::from_option_iter([
                Some(i32::MIN),
                Some(-1),
                Some(0),
                Some(i32::MAX),
                None,
            ])
            .into_array(),
        )
        .into_array(),
        &memory,
    );
    let micros = key(
        &ExtensionArray::new(
            Timestamp::new(TimeUnit::Microseconds, Nullability::Nullable).erased(),
            PrimitiveArray::from_option_iter([
                Some(i64::MIN),
                Some(-1),
                Some(0),
                Some(i64::MAX),
                None,
            ])
            .into_array(),
        )
        .into_array(),
        &memory,
    );
    assert_eq!(days.cell(0).unwrap(), Cell::Date(i32::MIN));
    assert_eq!(days.cell(3).unwrap(), Cell::Date(i32::MAX));
    assert_eq!(micros.cell(0).unwrap(), Cell::Timestamp(i64::MIN));
    assert_eq!(micros.cell(3).unwrap(), Cell::Timestamp(i64::MAX));
    for column in [&days, &micros] {
        for row in 0..3 {
            assert_eq!(
                column.compare_at(row, column, row + 1).unwrap(),
                Ordering::Less
            );
            assert!(column.equals_at(row, column, row, false).unwrap());
        }
        assert_eq!(column.cell(4).unwrap(), Cell::Null);
    }
    let integers = key(&PrimitiveArray::from_iter([0i64]).into_array(), &memory);
    assert!(days.compare_at(2, &micros, 2).is_err());
    assert!(days.compare_at(2, &integers, 0).is_err());
    assert!(micros.compare_at(2, &integers, 0).is_err());
    assert_ne!(hash(&days, 2), hash(&micros, 2));
    assert_ne!(hash(&micros, 2), hash(&integers, 0));
}

#[test]
fn native_typed_keys_admission_precedes_work_and_releases_failed_reservations() {
    let mut context = vortex::session::VortexSession::empty().create_execution_ctx();
    let cancellation = CancellationToken::default();
    let memory = LiveMemoryPool::new(15).unwrap();
    let binary = VarBinArray::from(vec![Some(&b"\xff"[..]), Some(&b""[..])]).into_array();
    assert!(KeyColumn::new(&binary, &mut context, &memory, &cancellation).is_err());
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    let memory = LiveMemoryPool::new(4096).unwrap();
    for array in [
        DecimalArray::from_option_iter([] as [Option<i128>; 0], DecimalDType::new(39, 0))
            .into_array(),
        ExtensionArray::new(
            crate::native_temporal::invalid_timestamp_for_test(
                TimeUnit::Microseconds,
                Some("ShardLoom/Invalid"),
                Nullability::NonNullable,
            )
            .as_extension()
            .clone(),
            PrimitiveArray::from_iter([] as [i64; 0]).into_array(),
        )
        .into_array(),
    ] {
        assert!(KeyColumn::new(&array, &mut context, &memory, &cancellation).is_err());
    }
    for array in [
        ExtensionArray::new(
            Timestamp::new(TimeUnit::Nanoseconds, Nullability::NonNullable).erased(),
            PrimitiveArray::from_iter([] as [i64; 0]).into_array(),
        )
        .into_array(),
        ExtensionArray::new(
            Timestamp::new_with_tz(
                TimeUnit::Microseconds,
                Some("UTC".into()),
                Nullability::NonNullable,
            )
            .erased(),
            PrimitiveArray::from_iter([] as [i64; 0]).into_array(),
        )
        .into_array(),
    ] {
        let key = KeyColumn::new(&array, &mut context, &memory, &cancellation).unwrap();
        drop(key);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
    cancellation.cancel();
    assert!(KeyColumn::new(&binary, &mut context, &memory, &cancellation).is_err());
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

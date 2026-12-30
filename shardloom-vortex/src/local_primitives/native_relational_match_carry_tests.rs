//! Immutable build domains are read in original row coordinates.

use super::*;
use crate::local_primitives::native_relational_keys::Cell;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    array::{
        IntoArray as _,
        arrays::{ConstantArray, ExtensionArray, FilterArray, PrimitiveArray, StructArray},
        dtype::Nullability,
    },
    encodings::fastlanes::{BitPackedData, FoR},
    extension::datetime::{Date, TimeUnit},
    mask::Mask,
};

fn field(values: ArrayRef) -> ArrayRef {
    StructArray::from_fields(&[("field", values)])
        .unwrap()
        .into_array()
}

fn source(arrays: &[ArrayRef], context: &NativeExecutionContext<'_>) -> Result<Source> {
    let dtype = arrays[0]
        .dtype()
        .as_struct_fields_opt()
        .unwrap()
        .field("field")
        .unwrap();
    Ok(Source::try_new(
        &[("field".to_owned(), dtype)],
        &arrays.iter(),
        context,
        |_| false,
    )?
    .unwrap())
}

#[test]
fn carried_domains_follow_filters_nulls_and_multiple_constant_runs() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let storage = PrimitiveArray::from_option_iter([
                Some(5_i32),
                None,
                Some(2),
                Some(6),
                None,
                Some(3),
            ])
            .into_array();
            let packed = BitPackedData::encode(&storage, 3, &mut execution)
                .unwrap()
                .into_array();
            let filtered = FilterArray::new(
                packed,
                Mask::from_iter([false, true, true, false, false, true]),
            )
            .into_array();
            let shifted = FoR::try_new(filtered, (-3_i32).into())
                .unwrap()
                .into_array();
            let day = ExtensionArray::new(
                Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
                shifted,
            )
            .into_array();
            let mut days = source(&[field(day.clone()), field(day)], context)?;
            assert!(days.validated(0, 6).is_none());
            assert!(!days.carry_key(0, 5, context)?);
            assert!(days.carry_key(0, 6, context)?);
            let before = context.memory().snapshot().reserved_bytes;
            assert!(days.carry_key(0, 6, context)?);
            assert_eq!(context.memory().snapshot().reserved_bytes, before);
            let segments = days.validated(0, 6).unwrap();
            for (row, expected) in [
                (5, Cell::Date(0)),
                (1, Cell::Date(-1)),
                (3, Cell::Null),
                (2, Cell::Date(0)),
                (0, Cell::Null),
                (1, Cell::Date(-1)),
            ] {
                let (key, position) = segments.locate(row)?;
                assert_eq!(key.cell(position)?, expected);
            }
            assert!(segments.locate(6).is_err());
            let constant = |value: i32, n| field(ConstantArray::new(value, n).into_array());
            let mut labels = source(
                &[constant(3, 10_000), constant(-7, 2), constant(4, 11)],
                context,
            )?;
            assert!(labels.carry_key(0, 10_013, context)?);
            let segments = labels.validated(0, 10_013).unwrap();
            assert_eq!(segments.columns().map(KeyColumn::len).sum::<usize>(), 3);
            for (i, expected) in [
                (10_001, Cell::NegativeInteger(-7)),
                (10_012, Cell::NonnegativeInteger(4)),
                (9_999, Cell::NonnegativeInteger(3)),
                (10_000, Cell::NegativeInteger(-7)),
            ] {
                let (key, position) = segments.locate(i)?;
                assert_eq!(position, 0);
                assert_eq!(key.cell(position)?, expected);
            }
            assert!(segments.locate(10_013).is_err());
            let mut one = source(&[constant(8, 1_000_000)], context)?;
            assert!(one.carry_key(0, 1_000_000, context)?);
            let run = one.validated(0, 1_000_000).unwrap();
            assert!(run.single().is_none());
            assert_eq!(run.locate(999_999)?.1, 0);
            assert!(run.locate(1_000_000).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn carried_domains_decline_unsafe_late_values_and_tight_memory_without_publication() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let cancelled = session.with_native_execution_context(&token, |context| {
        let date = ExtensionArray::new(
            Date::new(TimeUnit::Milliseconds, Nullability::NonNullable).erased(),
            PrimitiveArray::from_iter([0_i64, 86_400_000, 17]).into_array(),
        )
        .into_array();
        let mut invalid = source(&[field(date)], context)?;
        assert!(!invalid.carry_key(0, 3, context)?);
        assert!(invalid.validated(0, 3).is_none());
        let mut execution = context.native_session().create_execution_ctx();
        let mut pack = |late: bool| {
            let raw = PrimitiveArray::from_iter(
                (0..4096).map(|i| if late && i == 4095 { 1024_i64 } else { i % 29 }),
            )
            .into_array();
            field(
                BitPackedData::encode(&raw, 5, &mut execution)
                    .unwrap()
                    .into_array(),
            )
        };
        let mut patched = source(&[pack(false), pack(true)], context)?;
        assert!(!patched.carry_key(0, 8192, context)?);
        assert!(patched.column(0)?.selected().is_some());
        let mut valid = source(&[pack(false)], context)?;
        let memory = context.memory();
        let before = memory.snapshot();
        let used = memory.reserve(before.limit_bytes - before.reserved_bytes - 4096)?;
        assert!(!valid.carry_key(0, 4096, context)?);
        drop(used);
        assert_eq!(
            before.denied_reservations,
            memory.snapshot().denied_reservations
        );
        assert!(valid.column(0)?.selected().is_some());
        assert_eq!(before.reserved_bytes, memory.snapshot().reserved_bytes);
        token.cancel();
        let result = valid.carry_key(0, 4096, context);
        assert!(valid.validated(0, 4096).is_none());
        result
    });
    assert!(matches!(
        cancelled,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

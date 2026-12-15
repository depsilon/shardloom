// SPDX-License-Identifier: Apache-2.0
//! Real encoded keys exercise sliced blocks, late patches and invalid codes.

use super::*;
use vortex::{
    array::arrays::{DictArray, VarBinViewArray},
    encodings::fastlanes::{BitPacked, BitPackedArrayExt as _, BitPackedData},
};

fn pack(values: &ArrayRef, width: u8) -> ArrayRef {
    BitPackedData::encode(
        values,
        width,
        &mut vortex::session::VortexSession::default().create_execution_ctx(),
    )
    .unwrap()
    .into_array()
}

fn pairs(numbers: ArrayRef, codes: ArrayRef) -> ArrayRef {
    let rows = numbers.len();
    let dictionary = DictArray::try_new(
        codes,
        VarBinViewArray::from_iter_nullable_str([Some("first"), Some("next"), Some("first"), None])
            .into_array(),
    )
    .unwrap()
    .into_array();
    StructArray::new(
        FieldNames::from(["n", "s"]),
        vec![numbers, dictionary],
        rows,
        Validity::NonNullable,
    )
    .into_array()
}

#[test]
fn unary_key_reuse_bitpacked_values_and_codes_keep_slices_nulls_and_aliases() {
    let numbers = (0..4227_i64)
        .map(|row| (row % 29 != 0).then_some(row % 10))
        .collect::<Vec<_>>();
    let codes = (0..4227_u32)
        .map(|row| (row % 19 != 0).then_some((row / 10) % 4))
        .collect::<Vec<_>>();
    let n = pack(
        &PrimitiveArray::from_option_iter(numbers.iter().copied()).into_array(),
        4,
    );
    let s = pack(
        &PrimitiveArray::from_option_iter(codes.iter().copied()).into_array(),
        2,
    );
    for range in [
        0..1024,
        37..579,
        511..1024,
        1024..2048,
        0..2048,
        11..4159,
        1024..4227,
    ] {
        let mut expected = Vec::new();
        for i in range.clone() {
            let text = match codes[i] {
                Some(0 | 2) => Some("first"),
                Some(1) => Some("next"),
                _ => None,
            };
            let row = json!({"n":numbers[i], "s":text});
            if !expected.contains(&row) {
                expected.push(row);
            }
        }
        let input = pairs(
            n.slice(range.clone()).unwrap(),
            s.slice(range.clone()).unwrap(),
        );
        let session = Session::start();
        let result = observe_distinct(&[input], &request(Kind::DistinctRows, &["n", "s"])).unwrap();
        let counts = session.finish();
        assert_eq!(result, expected, "{range:?}");
        assert_eq!(counts.key_inline_cache_batches, 1, "{range:?}");
        assert!(
            counts.key_cache_hits > range.len() as u64 * 3 / 4,
            "{range:?} {}",
            counts.key_cache_hits
        );
    }
}

#[test]
fn unary_key_reuse_patched_values_cannot_alias_the_low_bits() {
    let n = pack(
        &PrimitiveArray::from_iter((0..1025).map(|row| if row == 1024 { 513_i64 } else { 1 }))
            .into_array(),
        2,
    );
    assert!(n.as_opt::<BitPacked>().unwrap().patches().is_some());
    let s = pack(
        &PrimitiveArray::from_iter(std::iter::repeat_n(0_u16, 1025)).into_array(),
        2,
    );
    let session = Session::start();
    let result =
        observe_distinct(&[pairs(n, s)], &request(Kind::DistinctRows, &["n", "s"])).unwrap();
    assert_eq!(
        result,
        [json!({"n":1,"s":"first"}), json!({"n":513,"s":"first"})]
    );
    assert_eq!(session.finish().key_cache_batches, 0);
}

#[test]
fn unary_key_reuse_a_late_invalid_code_is_checked_only_when_observed() {
    let n = PrimitiveArray::from_iter(std::iter::repeat_n(7_i64, 1025)).into_array();
    let s = pack(
        &PrimitiveArray::from_iter((0..1025).map(|row| if row == 1024 { 7_u16 } else { 0 }))
            .into_array(),
        3,
    );
    let input = pairs(n, s);
    let mut req = request(Kind::DistinctRows, &["n", "s"]);
    let session = Session::start();
    let error = observe_distinct(std::slice::from_ref(&input), &req)
        .unwrap_err()
        .to_string();
    assert!(error.contains("out of bounds"), "{error}");
    assert_eq!(session.finish().key_cache_hits, 1023);
    req.source_order_limit = Some(1);
    let session = Session::start();
    assert_eq!(
        observe_distinct(&[input], &req).unwrap(),
        [json!({"n":7,"s":"first"})]
    );
    assert_eq!(session.finish().key_cache_batches, 0);
}

#[test]
fn unary_key_reuse_stored_packed_pairs_keep_the_first_late_row() {
    let n = pack(
        &PrimitiveArray::from_iter((0..8192_i64).map(|i| if i == 8191 { 15 } else { i % 10 }))
            .into_array(),
        4,
    );
    let s = pack(
        &PrimitiveArray::from_iter((0..8192_u32).map(|i| i % 4)).into_array(),
        2,
    );
    let mut expected = Vec::new();
    for i in 0..20 {
        let label = [Some("first"), Some("next"), Some("first"), None][i % 4];
        let value = json!({"n":i%10, "s":label});
        if !expected.contains(&value) {
            expected.push(value);
        }
    }
    expected.push(json!({"n":15, "s":null}));
    let file = Fixture::new(pairs(n, s), 8192);
    let plan = unary(file.scan(), request(Kind::DistinctRows, &["n", "s"]));
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let observation = Session::start();
    let output = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let counts = observation.finish();
    assert_eq!(json_rows(&output), expected);
    assert!(output.execution.native_io_certificate.is_certified());
    assert!(!output.execution.native_io_certificate.fallback_attempted);
    assert!(counts.key_cache_hits > 7200, "{}", counts.key_cache_hits);
    drop(output);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
}

#[test]
fn unary_key_reuse_rejects_blocked_and_too_wide_codes() {
    let values = PrimitiveArray::from_iter((0..1025_u32).map(|i| if i == 1024 { 257 } else { 1 }))
        .into_array();
    let blocked = BitPackedData::encode_blocked(
        &values,
        &[1, 9],
        &mut vortex::session::VortexSession::default().create_execution_ctx(),
    )
    .unwrap()
    .into_array();
    for n in [blocked, pack(&values, 9)] {
        let s = pack(
            &PrimitiveArray::from_iter(std::iter::repeat_n(0_u16, 1025)).into_array(),
            2,
        );
        let session = Session::start();
        let result =
            observe_distinct(&[pairs(n, s)], &request(Kind::DistinctRows, &["n", "s"])).unwrap();
        assert_eq!(
            result,
            [json!({"n":1,"s":"first"}), json!({"n":257,"s":"first"})]
        );
        assert_eq!(session.finish().key_cache_batches, 0);
    }
}

#[test]
fn unary_key_reuse_returns_optional_credits_before_exact_misses() {
    use crate::local_primitives::prepared_unary::values::{NativeBatch, UnaryInput};
    for (budget, distinct) in [(8 << 20, true), (128 << 10, false), (8 << 20, false)] {
        let n = pack(
            &PrimitiveArray::from_iter(
                (0..1024_u32).map(|i| if distinct { i % 256 } else { i % 3 }),
            )
            .into_array(),
            8,
        );
        let s = pack(
            &PrimitiveArray::from_iter(std::iter::repeat_n(1_u16, 1024)).into_array(),
            1,
        );
        let input = pairs(n, s);
        let session = ResidentVortexSession::new(budget, 1).unwrap();
        let pool = session.shared_memory_pool();
        let cancellation = CancellationToken::default();
        let stopped = session.with_native_execution_context(&cancellation, |context| {
            let baseline = pool.snapshot().reserved_bytes;
            let columns = ["n".into(), "s".into()];
            let batch = NativeBatch::new(&input, &columns, context)?;
            let before = pool.snapshot().reserved_bytes;
            let mut bound = UnaryInput::bind(batch, Some(&[0, 1]), context)?;
            bound.with_key_cache(context, |_, cache| {
                if !distinct && budget == 8 << 20 {
                    assert!(cache.is_some());
                    assert!(pool.snapshot().reserved_bytes >= before + 2048);
                } else {
                    assert!(cache.is_none());
                    assert_eq!(pool.snapshot().reserved_bytes, before);
                }
                Ok(())
            })?;
            assert_eq!(pool.snapshot().reserved_bytes, before);
            drop(bound);
            assert_eq!(pool.snapshot().reserved_bytes, baseline);
            let batch = NativeBatch::new(&input, &columns, context)?;
            cancellation.cancel();
            let result = UnaryInput::bind(batch, Some(&[0, 1]), context).map(drop);
            assert!(matches!(
                result,
                Err(shardloom_core::ShardLoomError::Cancelled(_))
            ));
            assert_eq!(pool.snapshot().reserved_bytes, baseline);
            result
        });
        assert!(matches!(
            stopped,
            Err(shardloom_core::ShardLoomError::Cancelled(_))
        ));
        drop(session);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

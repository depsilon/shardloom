//! Complete batches, late ties and payload barriers for bounded ordering.

use super::*;
use crate::local_primitives::native_payload;
use vortex::array::arrays::DictArray;

#[path = "native_relational_sort_cutoff_tests.rs"]
mod cutoff_tests;

fn readings(score: Vec<i64>, secondary: Vec<Option<u64>>, start: u64) -> ArrayRef {
    let len = score.len();
    StructArray::new(
        FieldNames::from(["score", "secondary", "id", "amount"]),
        vec![
            PrimitiveArray::from_iter(score).into_array(),
            PrimitiveArray::from_option_iter(secondary).into_array(),
            PrimitiveArray::from_iter(start..start + len as u64).into_array(),
            PrimitiveArray::from_option_iter((0..len).map(|i| (i % 11 != 0).then_some(i as u64)))
                .into_array(),
        ],
        len,
        Validity::NonNullable,
    )
    .into_array()
}

#[test]
fn streaming_sort_borrows_complete_integer_pages_and_proves_losing_ties() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for descending in [false, true] {
                for secondary_desc in [false, true] {
                    for nulls in [NullOrder::First, NullOrder::Last] {
                        let key = if descending { i64::MAX } else { i64::MIN };
                        let win = if secondary_desc { u64::MAX } else { 0 };
                        let lose = if secondary_desc { 0 } else { u64::MAX };
                        let mut score = vec![0; 4097];
                        score[..3].fill(key);
                        let first = readings(score, vec![Some(19); 4097], 0);
                        let mut binding = spec(&first, &["score", "secondary"]);
                        binding.keys[0].descending = descending;
                        binding.keys[1].descending = secondary_desc;
                        binding.keys[1].nulls = Some(nulls);
                        let mut prefix = StreamingPrefix::try_new(&binding, Some(3), ctx)?.unwrap();
                        assert_eq!(prefix.admit_scan_batch(256, 4097, ctx), 4097);
                        let observed = native_relational_observation::Session::start();
                        let retained = prefix.build(first, ctx)?.retained_buffer_bytes;
                        let mut score = vec![0; 4097];
                        score[1023] = key;
                        score[4096] = key;
                        let mut tie = vec![Some(19); 4097];
                        tie[1023] = Some(lose);
                        let later = readings(score.clone(), tie, 4097);
                        let report = prefix.build(later, ctx)?;
                        assert_eq!((report.rows, report.retained_buffer_bytes), (0, retained));
                        let mut tie = vec![Some(19); 4097];
                        tie[1023] = None;
                        tie[4096] = Some(win);
                        prefix.build(readings(score, tie, 8194), ctx)?;
                        let counts = observed.finish();
                        assert_eq!(counts.sort_covered_batches, 3);
                        assert_eq!(counts.sort_covered_pages, 51);
                        assert_eq!(counts.sort_numeric_prefixes, 2);
                        assert!(counts.sort_boundary_ties_checked >= 3);
                        let mut ids = Vec::new();
                        prefix.finish(ctx, 2, &mut |batch| {
                            let column = logical_field_from_native_array(&batch, "id")?;
                            ids.extend_from_slice(column.as_::<Primitive>().as_slice::<u64>());
                            Ok(())
                        })?;
                        let expected = if nulls == NullOrder::First {
                            [8194 + 1023, 8194 + 4096, 0]
                        } else {
                            [8194 + 4096, 0, 1]
                        };
                        assert_eq!(ids, expected);
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn integer_batch_proof_requires_the_exact_physical_fields_and_preserves_key_errors() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let memory = session.shared_memory_pool();
    let error = session
        .with_native_execution_context(&token, |ctx| {
            let keys = || PrimitiveArray::from_iter(0_u64..4097).into_array();
            let valid = record(keys(), keys());
            let binding = spec(&valid, &["order"]);
            assert!(native_payload::prove_integer_record(
                &valid,
                &binding.fields,
                ctx
            )?);
            let mut wrong = binding.fields.clone();
            wrong.swap(0, 2);
            assert!(!native_payload::prove_integer_record(&valid, &wrong, ctx)?);
            assert!(!native_payload::prove_integer_record(
                &valid,
                &wrong[..2],
                ctx
            )?);
            let deferred = DictArray::try_new(keys(), keys())
                .map_err(vortex_error)?
                .into_array();
            let float = PrimitiveArray::from_iter(std::iter::repeat_n(1.0, 4097)).into_array();
            for payload in [deferred, float] {
                let input = record(keys(), payload);
                let fields = spec(&input, &["order"]).fields;
                assert!(!native_payload::prove_integer_record(&input, &fields, ctx)?);
            }
            let mut nullable = vec![Some(5); 4097];
            nullable[4096] = None;
            let input = readings(vec![9; 4097], nullable, 5);
            let mut spec = spec(&input, &["score", "secondary"]);
            spec.keys[1].nulls = None;
            let mut prefix = StreamingPrefix::try_new(&spec, Some(3), ctx)?.unwrap();
            assert_eq!(prefix.admit_scan_batch(256, 4097, ctx), 4097);
            let failure = prefix.build(input, ctx).err().unwrap();
            assert!(
                failure
                    .to_string()
                    .contains("ORDER BY requires explicit NULLS")
            );
            token.cancel();
            native_payload::prove_integer_record(&valid, &binding.fields, ctx)
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

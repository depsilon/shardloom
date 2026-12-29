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
fn filtered_ordering_carries_validated_fields_through_both_prefix_consumers() {
    use vortex::{
        array::{
            VortexSessionExecute as _,
            arrays::{ChunkedArray, FilterArray, VarBinArray},
        },
        mask::Mask,
    };

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let count = 4103;
            let selected = Mask::from_iter((0..count).map(|i| i % 3 != 0));
            let field = |input: ArrayRef| {
                let dtype = input.dtype().clone();
                let filtered = FilterArray::try_new(input, selected.clone())
                    .unwrap()
                    .into_array();
                ChunkedArray::try_new(vec![filtered], dtype)
                    .unwrap()
                    .into_array()
            };
            let order = field(
                PrimitiveArray::from_iter((0..count).map(|i| (i * 37) % 4291_i64)).into_array(),
            );
            let payload = VarBinArray::from(
                (0..count)
                    .map(|i| match i % 4 {
                        0 => None,
                        1 => Some("x"),
                        2 => Some("東京"),
                        _ => Some("outlined text value"),
                    })
                    .collect::<Vec<_>>(),
            )
            .into_array()
            .execute::<VarBinViewArray>(&mut ctx.native_session().create_execution_ctx())
            .map_err(vortex_error)?
            .into_array();
            let input = record(order, field(payload.clone()));
            let binding = spec(&input, &["order"]);
            let mut reference = (0..count).filter(|i| i % 3 != 0).collect::<Vec<_>>();
            reference.sort_by_key(|i| (*i * 37) % 4291);
            for streaming in [true, false] {
                let mut winners = Vec::new();
                let mut collect = |page: ArrayRef| {
                    let mut exec = ctx.native_session().create_execution_ctx();
                    let key = logical_field_from_native_array(&page, "order")?;
                    let text = logical_field_from_native_array(&page, "payload")?;
                    for row in 0..page.len() {
                        let src = reference[winners.len()];
                        assert_eq!(
                            text.execute_scalar(row, &mut exec).unwrap(),
                            payload
                                .execute_scalar(usize::try_from(src).unwrap(), &mut exec)
                                .unwrap()
                        );
                        winners.push(key.as_::<Primitive>().as_slice::<i64>()[row]);
                    }
                    Ok(())
                };
                let observed = native_relational_observation::Session::start();
                if streaming {
                    let mut sort = StreamingPrefix::try_new(&binding, Some(9), ctx)?.unwrap();
                    assert_eq!(sort.admit_scan_batch(128, input.len(), ctx), input.len());
                    sort.build(input.clone(), ctx)?;
                    sort.finish(ctx, 4, &mut collect)?;
                } else {
                    let mut sort = Sort::new(&binding, ctx.memory())?;
                    sort.build(input.clone(), ctx)?;
                    sort.finish_prefix(ctx, 4, Some(9), false, &mut collect)?;
                }
                let counts = observed.finish();
                if streaming {
                    assert_eq!(counts.sort_covered_batches, 1);
                    assert_eq!(counts.sort_covered_pages, input.len().div_ceil(128) as u64);
                    assert_eq!(counts.sort_streaming_prefix_rows_copied, 9);
                } else {
                    assert_eq!(counts.sort_retained_ordinals, 9);
                    assert_eq!(counts.sort_payload_rows_validated, 9);
                }
                assert_eq!(
                    winners,
                    reference[..9]
                        .iter()
                        .map(|i| (*i * 37) % 4291)
                        .collect::<Vec<_>>()
                );
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn resident_batch_proof_requires_the_exact_physical_fields_and_preserves_key_errors() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let memory = session.shared_memory_pool();
    let error = session
        .with_native_execution_context(&token, |ctx| {
            let keys = || PrimitiveArray::from_iter(0_u64..4097).into_array();
            let valid = record(keys(), keys());
            let binding = spec(&valid, &["order"]);
            assert!(native_payload::prove_resident_record(
                &valid,
                &binding.fields,
                ctx
            )?);
            let mut wrong = binding.fields.clone();
            wrong.swap(0, 2);
            assert!(!native_payload::prove_resident_record(&valid, &wrong, ctx)?);
            assert!(!native_payload::prove_resident_record(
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
                assert!(!native_payload::prove_resident_record(
                    &input, &fields, ctx
                )?);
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
            native_payload::prove_resident_record(&valid, &binding.fields, ctx)
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

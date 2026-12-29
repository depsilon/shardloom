// SPDX-License-Identifier: Apache-2.0
//! Exact ranks must preserve the full logical tuple, including source order
//! across batches that do not agree on physical codes or NULL representation.
use super::*;
use crate::local_primitives::native_relational_observation::Session;
use vortex::array::arrays::{DictArray, VarBinViewArray};

const WORDS: [Option<&str>; 8] = [
    Some("z"),
    Some(""),
    Some("a"),
    None,
    Some("a\0"),
    Some("東京"),
    Some("a"),
    Some("a very long string past an inline value"),
];

fn label(i: usize) -> Option<&'static str> {
    if i.is_multiple_of(23) {
        None
    } else {
        WORDS[(i * 5) % 8]
    }
}

fn batch(start: usize, end: usize, shift: Option<usize>) -> ArrayRef {
    let text = if let Some(shift) = shift {
        let values =
            VarBinViewArray::from_iter_nullable_str((0..8).map(|j| WORDS[(j + shift) % 8]));
        let codes = PrimitiveArray::from_option_iter((start..end).map(|i| {
            (!i.is_multiple_of(23)).then_some(u16::try_from((i * 5 + 8 - shift) % 8).unwrap())
        }));
        DictArray::try_new(codes.into_array(), values.into_array())
            .unwrap()
            .into_array()
    } else {
        VarBinViewArray::from_iter_nullable_str((start..end).map(label)).into_array()
    };
    StructArray::new(
        FieldNames::from(["word", "hi", "lo", "tag"]),
        vec![
            text,
            PrimitiveArray::from_iter((start..end).map(|i| u64::MAX - (i % 17) as u64))
                .into_array(),
            PrimitiveArray::from_iter(
                (start..end).map(|i| i64::MIN + i64::try_from(i % 3).unwrap()),
            )
            .into_array(),
            VarBinViewArray::from_iter_str((start..end).map(|i| ["Z", "A", "é"][i % 3]))
                .into_array(),
        ],
        end - start,
        Validity::NonNullable,
    )
    .into_array()
}

#[test]
fn ranked_order_is_lexical_across_changed_codes_duplicates_nulls_and_signed_edges() {
    let n = 6_157;
    let input = [
        batch(0, 1500, Some(2)),
        batch(1500, 4217, None),
        batch(4217, n, Some(7)),
    ];
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    for nulls in [NullOrder::First, NullOrder::Last] {
        for descending in [true, false] {
            let mut binding = spec(&input[0], &["hi", "word", "tag", "lo"]);
            binding.keys[0].descending = true;
            binding.keys[1].descending = descending;
            binding.keys[1].nulls = Some(nulls);
            binding.keys[2].descending = true;
            let mut expected = (0..n).collect::<Vec<_>>();
            expected.sort_by(|&i, &j| {
                let (a, b) = (label(i), label(j));
                let text = match (a, b) {
                    (Some(a), Some(b)) if descending => b.cmp(a),
                    (None, _) | (_, None) if nulls == NullOrder::Last => b.cmp(&a),
                    _ => a.cmp(&b),
                };
                (i % 17)
                    .cmp(&(j % 17))
                    .then(text)
                    .then(["Z", "A", "é"][j % 3].cmp(["Z", "A", "é"][i % 3]))
                    .then((i % 3).cmp(&(j % 3)))
                    .then(i.cmp(&j))
            });
            session
                .with_native_execution_context(&CancellationToken::default(), |ctx| {
                    let mut sort = Sort::new(&binding, ctx.memory())?;
                    for array in &input {
                        sort.build(array.clone(), ctx)?;
                    }
                    let before = ctx.memory().snapshot().reserved_bytes;
                    let observation = Session::start();
                    let order = sort.ordered_rows(ctx)?;
                    let work = observation.finish();
                    assert!(order.rows().iter().eq(expected.iter().copied()));
                    assert_eq!(
                        (work.ranked_order_rows, work.ranked_order_labels),
                        (n as u64, 9)
                    );
                    assert_eq!(Arc::strong_count(&sort.table), 1);
                    drop(order);
                    assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
                    Ok(())
                })
                .unwrap();
        }
    }
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn ranked_order_binary_uses_byte_identity_and_preserves_ties_and_null_codes() {
    let raw: [Option<&[u8]>; 7] = [
        Some(&[255]),
        Some(b"a\0"),
        None,
        Some(b""),
        Some(b"a"),
        Some(b"very long\x00non-UTF8\xfe"),
        Some(&[255]),
    ];
    let values = raw.into_iter().cycle().take(3001).collect::<Vec<_>>();
    let input = StructArray::new(
        FieldNames::from(["label", "empty"]),
        vec![
            VarBinViewArray::from_iter_nullable_bin(values.iter().copied()).into_array(),
            VarBinViewArray::from_iter_nullable_str((0..values.len()).map(|_| None::<&str>))
                .into_array(),
        ],
        values.len(),
        Validity::NonNullable,
    )
    .into_array();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let mut expected = (0..values.len()).collect::<Vec<_>>();
    expected.sort_by_key(|&i| std::cmp::Reverse(values[i]));
    for keys in [&["label"][..], &["empty", "label"][..]] {
        let mut binding = spec(&input, keys);
        let last = binding.keys.last_mut().unwrap();
        last.descending = true;
        last.nulls = Some(NullOrder::Last);
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let mut sort = Sort::new(&binding, ctx.memory())?;
                for r in [0..1010, 1010..values.len()] {
                    sort.build(input.slice(r).map_err(vortex_error)?, ctx)?;
                }
                let observation = Session::start();
                let order = sort.ordered_rows(ctx)?;
                let work = observation.finish();
                assert!(order.rows().iter().eq(expected.iter().copied()));
                assert_eq!(work.ranked_order_rows, values.len() as u64);
                assert_eq!(work.ranked_order_labels, 5);
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn ranked_order_declines_partial_products_and_late_vocabulary_growth_without_changing_positions() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let n = 2048;
    let labels = (0..n)
        .map(|i| {
            if i < n / 2 {
                format!("hot{}", i % 5)
            } else {
                format!("value{i}")
            }
        })
        .collect::<Vec<_>>();
    let input = StructArray::new(
        FieldNames::from(["key", "label"]),
        vec![
            PrimitiveArray::from_iter((0..n).map(|i| (i * 2137 % n) as u64)).into_array(),
            VarBinViewArray::from_iter_str(labels.iter().map(String::as_str)).into_array(),
        ],
        n,
        Validity::NonNullable,
    )
    .into_array();
    for keys in [&["key"; 6][..], &["label", "key"][..]] {
        let binding = spec(&input, keys);
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let mut sort = Sort::new(&binding, ctx.memory())?;
                for r in [0..n / 2, n / 2..n] {
                    sort.build(input.slice(r).map_err(vortex_error)?, ctx)?;
                }
                let before = ctx.memory().snapshot();
                let mut expected = (0..n).collect::<Vec<_>>();
                expected.sort_by_key(|&i| {
                    ((keys[0] == "label").then_some(&labels[i]), i * 2137 % n, i)
                });
                let observation = Session::start();
                let actual = sort.ordered_rows(ctx)?;
                let work = observation.finish();
                assert!(actual.rows().iter().eq(expected.iter().copied()));
                assert_eq!(work.ranked_order_rows, 0);
                assert_eq!(work.order_heap_sorts, 1);
                drop(actual);
                assert_eq!(
                    ctx.memory().snapshot().reserved_bytes,
                    before.reserved_bytes
                );
                assert_eq!(
                    ctx.memory().snapshot().denied_reservations,
                    before.denied_reservations
                );
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

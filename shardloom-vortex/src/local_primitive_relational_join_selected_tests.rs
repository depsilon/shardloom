//! Exercise the actual prepared reader, match producer and aggregation state.

use super::*;
use vortex::{array::arrays::FixedSizeListArray, encodings::alp::alp_encode};

fn encoded(values: impl IntoIterator<Item = Option<f64>>) -> ArrayRef {
    let values = PrimitiveArray::from_option_iter(values);
    alp_encode(
        values.as_view(),
        None,
        &mut VortexSession::default().create_execution_ctx(),
    )
    .unwrap()
    .into_array()
}

fn prepared(
    bad_group: bool,
    bad_hidden: bool,
    duplicate: bool,
) -> (PreparedVortexRelational, [Fixture; 2]) {
    let group = if bad_group { f64::NAN } else { 1.5 };
    let hidden = if bad_hidden { f64::NAN } else { 3.0 };
    let list = FixedSizeListArray::try_new(
        PrimitiveArray::from_iter([f64::NAN, hidden, 1., 3., 2., f64::NAN]).into_array(),
        1,
        Validity::NonNullable,
        6,
    )
    .unwrap()
    .into_array();
    let fact = Fixture::new(
        StructArray::new(
            ["k", "g", "amount", "hidden"].into(),
            vec![
                PrimitiveArray::from_iter([9_i64, 2, 1, 2, 1, 8]).into_array(),
                encoded([
                    Some(f64::NAN),
                    Some(group),
                    None,
                    Some(1.5),
                    None,
                    Some(f64::INFINITY),
                ]),
                encoded([
                    Some(f64::NAN),
                    Some(1.25),
                    None,
                    Some(3.0),
                    Some(-7.5),
                    None,
                ]),
                list,
            ],
            6,
            Validity::NonNullable,
        )
        .into_array(),
        6,
    );
    let ids = if duplicate {
        [1_i64, 2, 2]
    } else {
        [1_i64, 2, 3]
    };
    let dim = Fixture::new(
        StructArray::new(
            ["id", "label"].into(),
            vec![
                PrimitiveArray::from_iter(ids).into_array(),
                encoded([Some(10.5), Some(20.5), Some(20.5)]),
            ],
            3,
            Validity::NonNullable,
        )
        .into_array(),
        3,
    );
    (grouped_matches(&fact, &dim), [fact, dim])
}

fn grouped_matches(fact: &Fixture, dim: &Fixture) -> PreparedVortexRelational {
    let joined = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: fact.scan(),
        right: dim.scan(),
        kind: JoinKind::Inner,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("k").unwrap(),
            right: ColumnRef::new("id").unwrap(),
        }],
        columns: vec![
            column(Side::Left, "g", "bucket"),
            column(Side::Left, "amount", "amount"),
            column(Side::Left, "hidden", "hidden"),
            column(Side::Right, "label", "label"),
        ],
    }));
    let plan = aggregate(
        joined,
        &["bucket", "label"],
        vec![
            measure("count", None, "rows"),
            measure("count", Some("amount"), "valid"),
            measure("sum", Some("amount"), "total"),
            measure("avg", Some("amount"), "mean"),
            measure("min", Some("amount"), "lo"),
            measure("max", Some("amount"), "hi"),
        ],
    );
    prepare_relational(&plan, policy()).unwrap()
}

fn repeated_sources(chunks: usize) -> (Fixture, Fixture) {
    use vortex::array::arrays::VarBinViewArray;
    let rows = 8193;
    let keys = (0..rows).map(|row| i64::try_from(row % 6).unwrap());
    let groups = (0..rows).map(|row| match row / 6 % 3 {
        0 => Some(-11_i32),
        1 => None,
        _ => Some(42),
    });
    let hidden = (0..rows).map(|row| if row % 6 == 5 { f64::NAN } else { 0.5 });
    let fact = Fixture::new(
        StructArray::from_fields(&[
            ("k", PrimitiveArray::from_iter(keys).into_array()),
            ("g", PrimitiveArray::from_option_iter(groups).into_array()),
            (
                "amount",
                PrimitiveArray::from_iter(std::iter::repeat_n(1.5_f64, rows)).into_array(),
            ),
            ("hidden", PrimitiveArray::from_iter(hidden).into_array()),
        ])
        .unwrap()
        .into_array(),
        2048,
    );
    // The two equal labels occupy different dimension rows, possibly
    // different chunks. Probe row 5 must never reach the hidden NaN.
    let dim = Fixture::new(
        StructArray::from_fields(&[
            (
                "id",
                PrimitiveArray::from_iter([2_i64, 0, 4, 1, 3]).into_array(),
            ),
            (
                "label",
                VarBinViewArray::from_iter_nullable_str([
                    Some("東"),
                    None,
                    Some("a long dimension label"),
                    Some("東"),
                    Some(""),
                ])
                .into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        chunks,
    );
    (fact, dim)
}

#[test]
fn direct_join_aggregate_reuses_only_proved_pairs_in_match_order() {
    let mut expected = Vec::new();
    let mut matches = 0_u64;
    for row in 0..8193 {
        let bucket = [Some(-11_i32), None, Some(42)][row / 6 % 3];
        let label = match row % 6 {
            0 => None,
            1 | 2 => Some("東"),
            3 => Some(""),
            4 => Some("a long dimension label"),
            _ => continue,
        };
        matches += 1;
        if let Some((_, _, rows)) = expected
            .iter_mut()
            .find(|(a, b, _)| (*a, *b) == (bucket, label))
        {
            *rows += 1;
        } else {
            expected.push((bucket, label, 1_u32));
        }
    }
    let expected: Vec<_> = expected
        .into_iter()
        .map(|(bucket, label, rows)| {
            json!({"bucket":bucket, "label":label, "rows":rows, "valid":rows,
               "total":1.5*f64::from(rows), "mean":1.5, "lo":1.5, "hi":1.5})
        })
        .collect();
    for chunks in [5, 2] {
        let (fact, dim) = repeated_sources(chunks);
        let operation = grouped_matches(&fact, &dim);
        let initial = operation.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let result = operation
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        let direct = &result
            .execution
            .native_io_certificate
            .join_work
            .direct_aggregate;
        assert_eq!(direct.aggregate_rows, matches);
        assert_eq!(direct.match_rows, matches);
        assert!(direct.match_batches >= 2);
        assert_eq!(direct.source_batches_declined, 0);
        assert_eq!(direct.validated_cells, 4 * matches);
        #[cfg(debug_assertions)]
        {
            let work = observation.finish();
            assert_eq!(work.join_output_rows, 0);
            assert_eq!(work.key_inline_cache_hits + work.key_exact_lookups, matches);
            assert!(work.join_validated_storage_cells >= matches);
            if chunks == 2 {
                assert!(work.matched_key_segment_lookups >= matches);
            }
            assert_eq!(
                work.matched_key_binary_searches, 0,
                "dimension chunk size {chunks}"
            );
            // Large text requires exact lookup. A hit must be scoped to its
            // batch, even after every group has been seen in prior batches.
            assert!(work.key_exact_lookups >= matches / 5);
            assert!(
                work.key_inline_cache_batches >= 2,
                "hits {} in {} chunks, exact {}",
                work.key_inline_cache_hits,
                chunks,
                work.key_exact_lookups
            );
            assert!(
                work.key_inline_cache_hits > matches * 2 / 3,
                "{}",
                work.key_inline_cache_hits
            );
        }
        drop(result);
        assert_eq!(
            operation.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn encoded_join_consumes_only_matched_values_before_grouping_and_numeric_updates() {
    for duplicate in [false, true] {
        let (operation, _files) = prepared(false, false, duplicate);
        let initial = operation.snapshot().reserved_without_source_segment_cache();
        for batch_rows in [1, 3, 8] {
            #[cfg(debug_assertions)]
            let observation =
                crate::local_primitives::native_relational_observation::Session::start();
            let mut rows = vec![];
            let result = operation
                .for_each_json_batch(
                    &CancellationToken::default(),
                    batch_rows,
                    1 << 20,
                    |batch| {
                        rows.extend(
                            serde_json::from_str::<Vec<serde_json::Value>>(
                                batch.values_json.value(),
                            )
                            .unwrap(),
                        );
                        Ok(())
                    },
                )
                .unwrap();
            let copies = if duplicate { 2 } else { 1 };
            assert_eq!(
                rows,
                vec![
                    json!({"bucket":1.5,"label":20.5,"rows":2*copies,"valid":2*copies,
                      "total":4.25*f64::from(copies),"mean":2.125,"lo":1.25,"hi":3.0}),
                    json!({"bucket":null,"label":10.5,"rows":2,"valid":1,
                      "total":-7.5,"mean":-7.5,"lo":-7.5,"hi":-7.5}),
                ]
            );
            let work = &result.native_io_certificate.join_work.direct_aggregate;
            assert_eq!(work.chains_declined_duplicates, u64::from(duplicate));
            assert_eq!(work.chains_declined_representation, 0);
            assert_eq!(work.aggregate_rows, if duplicate { 0 } else { 4 });
            if !duplicate {
                assert_eq!(work.source_batches_declined, 0);
                assert_eq!(work.validated_cells, 16);
            }
            #[cfg(debug_assertions)]
            assert_eq!(
                observation.finish().join_output_rows,
                if duplicate { 6 } else { 0 }
            );
            drop(result);
            assert_eq!(
                operation.snapshot().reserved_without_source_segment_cache(),
                initial
            );
        }
    }
}

#[test]
fn encoded_join_does_not_skip_selected_nonfinite_group_or_hidden_children() {
    for (group, hidden) in [(true, false), (false, true)] {
        let (operation, _files) = prepared(group, hidden, false);
        let initial = operation.snapshot().reserved_without_source_segment_cache();
        let error = operation
            .collect_jsonl(&CancellationToken::default())
            .err()
            .unwrap();
        assert!(error.to_string().contains("finite"), "{error}");
        assert_eq!(operation.snapshot().completed_executions, 0);
        assert_eq!(
            operation.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn encoded_join_later_probe_sees_only_validated_coordinates() {
    for bad_matched in [false, true] {
        let later = if bad_matched { f64::NAN } else { 1.25 };
        let fact = Fixture::new(
            StructArray::from_fields(&[
                (
                    "a",
                    PrimitiveArray::from_iter([9_i64, 1, 1, 1, 9, 1]).into_array(),
                ),
                (
                    "b",
                    encoded([
                        Some(f64::NAN),
                        Some(later),
                        None,
                        Some(9.0),
                        Some(f64::INFINITY),
                        Some(1.25),
                    ]),
                ),
                (
                    "value",
                    encoded([None, Some(1.5), Some(9.0), Some(22.0), None, Some(-4.0)]),
                ),
            ])
            .unwrap()
            .into_array(),
            6,
        );
        let dimension = |id: ArrayRef, label: i64| {
            Fixture::new(
                StructArray::from_fields(&[
                    ("id", id),
                    ("label", PrimitiveArray::from_iter([label]).into_array()),
                ])
                .unwrap()
                .into_array(),
                1,
            )
        };
        let a = dimension(PrimitiveArray::from_iter([1_i64]).into_array(), 10);
        let b = dimension(PrimitiveArray::from_iter([1.25_f64]).into_array(), 20);
        let plan = star_sources(false, true, "sum", &|name| match name {
            "fact" => fact.scan(),
            "a" => a.scan(),
            "b" => b.scan(),
            _ => unreachable!(),
        });
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let result = prepared.collect_jsonl(&CancellationToken::default());
        if bad_matched {
            let error = result.err().unwrap();
            assert!(error.to_string().contains("finite"), "{error}");
            assert_eq!(prepared.snapshot().completed_executions, 0);
            continue;
        }
        let result = result.unwrap();
        assert_eq!(
            json_rows(&result),
            vec![json!({"left_group":10, "right_group":20, "total":-2.5})]
        );
        let work = result
            .execution
            .native_io_certificate
            .join_work
            .direct_aggregate;
        assert_eq!(work.chains_considered, 1);
        assert_eq!(work.source_batches_declined, 0);
        assert_eq!(work.aggregate_rows, 2);
        assert_eq!(work.match_rows, 6);
    }
}

fn onpair_labels(rows: usize) -> ArrayRef {
    use vortex::{
        array::arrays::VarBinViewArray,
        compressor::{BtrBlocksCompressorBuilder, CompressionSessionExt as _},
    };

    // Select the registered provider explicitly so a compressor cost-model
    // change cannot silently turn this into a plain string test.
    let session = VortexSession::default();
    let scheme = session
        .compression()
        .schemes()
        .iter()
        .copied()
        .find(|scheme| scheme.scheme_name() == "vortex.string.onpair")
        .unwrap();
    let input = VarBinViewArray::from_iter_str(
        (0..rows).map(|row| format!("district/sector/{:06}", row / 2)),
    )
    .into_array();
    let encoded = BtrBlocksCompressorBuilder::empty()
        .with_new_scheme(scheme)
        .build()
        .compress(&input, &mut session.create_execution_ctx())
        .unwrap();
    assert_eq!(encoded.encoding_id().as_ref(), "vortex.onpair");
    encoded
}

/// The same deferred build label participates in every match. It is never
/// a group key, but still owes selected-value validation before counting.
#[test]
fn direct_join_aggregate_reuses_hidden_encoded_text_only_within_each_execution() {
    check_hidden_label_reuse(JoinKind::Inner, [2047, 64, 0, 129]);
    check_hidden_label_reuse(JoinKind::Left, [2047, 64, -1, 129]);
}

fn check_hidden_label_reuse(kind: JoinKind, ids: [i64; 4]) {
    const N: usize = 2048;
    let fact = Fixture::new(
        StructArray::from_fields(&[(
            "k",
            PrimitiveArray::from_iter(ids.into_iter().cycle().take(4 * N)).into_array(),
        )])
        .unwrap()
        .into_array(),
        N,
    );
    let dim = Fixture::new(
        StructArray::from_fields(&[
            ("id", PrimitiveArray::from_iter(0_i64..2048).into_array()),
            ("label", onpair_labels(N)),
        ])
        .unwrap()
        .into_array(),
        N,
    );
    let joined = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: fact.scan(),
        right: dim.scan(),
        kind,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("k").unwrap(),
            right: ColumnRef::new("id").unwrap(),
        }],
        columns: vec![
            column(Side::Left, "k", "bucket"),
            column(Side::Right, "label", "hidden"),
        ],
    }));
    let plan = aggregate(joined, &["bucket"], vec![measure("count", None, "rows")]);
    let operation = prepare_relational(&plan, policy()).unwrap();
    let before = operation.snapshot().reserved_without_source_segment_cache();
    let expected = ids.map(|bucket| json!({"bucket":bucket, "rows":N}));
    for _ in 0..2 {
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let result = operation
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        let work = &result
            .execution
            .native_io_certificate
            .join_work
            .direct_aggregate;
        assert_eq!(work.chains_declined_representation, 0);
        assert_eq!(work.source_batches_declined, 0);
        assert_eq!(work.match_rows, 8192);
        assert_eq!(work.aggregate_rows, 8192);
        assert_eq!(work.validated_cells, 16384);
        assert!(work.match_batches >= 4);
        #[cfg(debug_assertions)]
        {
            let counts = observation.finish();
            assert_eq!(counts.join_output_rows, 0);
            assert_eq!(counts.join_retained_right_rows, 2048);
            assert_eq!(counts.join_build_hash_rows, 0);
            // Only present positions in the last three frames can reuse proof.
            let hits = ids.into_iter().filter(|&key| key >= 0).count() as u64;
            assert_eq!(counts.payload_validation_view_gather_rows, N as u64);
            assert_eq!(counts.join_reused_text_rows, 3 * hits * (N as u64 / 4));
        }
        drop(result);
        assert_eq!(
            operation.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn encoded_join_consumes_onpair_groups_and_hidden_decimal_parts() {
    use vortex::{array::dtype::DecimalDType, encodings::decimal_byte_parts::DecimalByteParts};

    const N: usize = 2048;
    let fact = Fixture::new(
        StructArray::new(
            ["k", "income"].into(),
            vec![
                PrimitiveArray::from_iter([2049_i64, 6, 7, 1500, 6, -1]).into_array(),
                PrimitiveArray::from_iter([99_i64, 3, -1, 8, 4, 99]).into_array(),
            ],
            6,
            Validity::NonNullable,
        )
        .into_array(),
        6,
    );
    let labels = onpair_labels(N);
    let prices = DecimalByteParts::try_new(
        PrimitiveArray::from_option_iter(
            (0..i32::try_from(N).unwrap()).map(|n| (n != 7).then_some(n - 50)),
        )
        .into_array(),
        DecimalDType::new(9, 2),
    )
    .unwrap()
    .into_array();
    for field in [&labels, &prices] {
        assert!(
            crate::native_array_storage::VortexEncodedChunkDescriptor::inspect(field).is_none()
        );
    }
    for chunk in [N, N / 2] {
        let dim = Fixture::new(
            StructArray::new(
                ["id", "label", "price"].into(),
                vec![
                    PrimitiveArray::from_iter(0..i64::try_from(N).unwrap()).into_array(),
                    labels.clone(),
                    prices.clone(),
                ],
                N,
                Validity::NonNullable,
            )
            .into_array(),
            chunk,
        );
        let joined = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            left: fact.scan(),
            right: dim.scan(),
            kind: JoinKind::Inner,
            condition: None,
            keys: vec![VortexRelationalJoinKey {
                left: ColumnRef::new("k").unwrap(),
                right: ColumnRef::new("id").unwrap(),
            }],
            columns: vec![
                column(Side::Right, "label", "label"),
                column(Side::Left, "income", "income"),
                column(Side::Right, "price", "hidden"),
            ],
        }));
        let plan = aggregate(
            joined,
            &["label"],
            vec![measure("sum", Some("income"), "total")],
        );
        let operation = prepare_relational(&plan, policy()).unwrap();
        let before = operation.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let mut rows = vec![];
        let result = operation
            .for_each_json_batch(&CancellationToken::default(), 8, 1 << 20, |batch| {
                rows.extend(
                    serde_json::from_str::<Vec<serde_json::Value>>(batch.values_json.value())
                        .unwrap(),
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(
            rows,
            [
                json!({"label":"district/sector/000003", "total":6.0}),
                json!({"label":"district/sector/000750", "total":8.0}),
            ]
        );
        let work = &result.native_io_certificate.join_work.direct_aggregate;
        assert_eq!(work.chains_declined_representation, 0);
        assert_eq!(work.aggregate_rows, 4);
        assert_eq!(work.validated_cells, 12);
        #[cfg(debug_assertions)]
        assert_eq!(observation.finish().join_output_rows, 0);
        drop(result);
        assert_eq!(
            operation.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

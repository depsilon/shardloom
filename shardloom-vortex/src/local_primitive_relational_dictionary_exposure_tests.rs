//! The pre-candidate file witness, now requiring retained domain computation.

use super::*;
use crate::{
    query_primitive::{VortexQueryPrimitiveKind, VortexSimpleAggregateMeasure},
    relational_query::{VortexRelationalAggregate, VortexRelationalSetKind, VortexRelationalUnary},
};
use vortex::array::arrays::DictArray;

#[test]
fn dictionary_text_file_domain_avoids_row_expansion() {
    let long = "  ΣΟΣİß東京\0 mixed CASE  ".repeat(16);
    let domain = [Some(long.as_str()), Some("  ABC  "), Some("abc"), None];
    let rows = 2048;
    let codes =
        PrimitiveArray::from_iter((0..rows).map(|row| u8::try_from(row % 4).unwrap())).into_array();
    let dictionary = DictArray::try_new(
        codes,
        VarBinViewArray::from_iter_nullable_str(domain).into_array(),
    )
    .unwrap()
    .into_array();
    let input = StructArray::from_fields(&[("value", dictionary)])
        .unwrap()
        .into_array();
    let fixture = Fixture::new(input, rows);
    let plan = project(
        fixture.scan(),
        vec![("result", function("lower", vec![col("value")]))],
    );
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let actual = collected(&plan);
    let counts = observation.finish();
    let expected = (0..rows)
        .map(|row| serde_json::json!({"result":domain[row % 4].map(str::to_lowercase)}))
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
    assert_eq!(counts.expression_prepared_utf8_batches, 1);
    assert_eq!(counts.expression_prepared_utf8_rows, 3);
    assert_eq!(counts.expression_variable_values, 4);
}

fn dictionary_fixture(domain: [Option<&str>; 3]) -> Fixture {
    Fixture::new(dictionary_batch(domain), 12)
}

fn dictionary_batch(domain: [Option<&str>; 3]) -> ArrayRef {
    let dictionary = DictArray::try_new(
        PrimitiveArray::from_iter((0..12).map(|row| u8::try_from(row % 3).unwrap())).into_array(),
        VarBinViewArray::from_iter_nullable_str(domain).into_array(),
    )
    .unwrap()
    .into_array();
    StructArray::from_fields(&[("value", dictionary)])
        .unwrap()
        .into_array()
}

fn different_dictionary_chunks() -> Fixture {
    stored_batches([
        dictionary_batch([Some(" A "), Some("a"), None]),
        dictionary_batch([Some(" B "), Some("a"), None]),
    ])
}

fn stored_batches<const N: usize>(batches: [ArrayRef; N]) -> Fixture {
    let directory = std::env::temp_dir().join(format!(
        "shardloom-dictionary-chunks-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&directory).unwrap();
    let fixture = Fixture(directory);
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let mut file = fs::File::create(fixture.path()).unwrap();
    let mut writer = session
        .write_options()
        .with_strategy(
            crate::local_primitives::native_flat_layout::SequentialNativeFlatLayout::strategy(N),
        )
        .blocking(&runtime)
        .writer(&mut file, batches[0].dtype().clone());
    for batch in batches {
        writer.push(batch).unwrap();
    }
    writer.finish().unwrap();
    fixture
}

fn transformed(input: VortexRelationalPlan) -> VortexRelationalPlan {
    project(
        input,
        vec![(
            "key",
            function("trim", vec![function("lower", vec![col("value")])]),
        )],
    )
}

fn ordered(input: VortexRelationalPlan) -> VortexRelationalPlan {
    VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
        input,
        keys: vec![VortexRelationalOrderKey {
            column: ColumnRef::new("key").unwrap(),
            descending: false,
            nulls: Some(VortexRelationalNullOrder::Last),
        }],
    }))
}

fn checked(plan: &VortexRelationalPlan, dictionary_slots: usize) -> Vec<serde_json::Value> {
    let prepared = prepare_relational(plan, policy()).unwrap();
    let memory = prepared.session.memory().clone();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let certificate = &result.execution.native_io_certificate;
    assert!(certificate.is_certified());
    assert!(!certificate.side_effects.fallback_attempted);
    let proof = &certificate.source_pushdown_report.proof_basis;
    assert_eq!(
        certificate
            .source_pushdown_report
            .accepted_operations
            .contains(&"native_dictionary_text_expression".into()),
        dictionary_slots > 0,
        "{proof}"
    );
    let expected = if dictionary_slots > 0 {
        [
            "dictionary_text_dictionary_batches=4",
            "dictionary_text_dictionary_kernel_calls=8",
            "dictionary_text_code_rows_copied=48",
            "dictionary_text_retained_dictionary_rows=48",
            "dictionary_text_row_output_rows=0",
            "dictionary_text_no_dictionary_batches=0",
        ]
    } else {
        [
            "dictionary_text_dictionary_batches=0",
            "dictionary_text_row_kernel_calls=32",
            "dictionary_text_domain_slots=0",
            "dictionary_text_code_rows_copied=0",
            "dictionary_text_retained_dictionary_rows=0",
            "dictionary_text_row_output_rows=48",
        ]
    };
    assert!(
        proof
            .split_whitespace()
            .any(|token| token == format!("dictionary_text_domain_slots={dictionary_slots}")),
        "{proof}"
    );
    for expected in expected {
        assert!(
            proof.split_whitespace().any(|token| token == expected),
            "{expected}: {proof}"
        );
    }
    let rows = json_rows(&result);
    drop((result, prepared));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    rows
}

#[test]
fn stored_pair_grouping_reuses_codes_for_plain_and_transformed_columns() {
    for lowercase in [false, true] {
        verify_stored_grouping(lowercase, false);
        verify_stored_grouping(lowercase, true);
    }
}

fn paired_group_plan(fixture: &Fixture, lowercase: bool) -> VortexRelationalPlan {
    let source = if lowercase {
        project(
            fixture.scan(),
            vec![
                ("n", col("n")),
                ("key", function("lower", vec![col("key")])),
                ("v", col("v")),
            ],
        )
    } else {
        fixture.scan()
    };
    VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
        input: source,
        group_by: vec![ColumnRef::new("n").unwrap(), ColumnRef::new("key").unwrap()],
        grouping_sets: None,
        measures: vec![VortexSimpleAggregateMeasure::new(
            "sum",
            Some(ColumnRef::new("v").unwrap()),
            "total".into(),
        )],
    }))
}

fn paired_text(labels: [Option<&str>; 6], base: i64, split: bool) -> ArrayRef {
    let dictionary = |start: i64, stop: i64, reverse: bool| {
        let mut labels = labels;
        if reverse {
            labels.reverse();
        }
        let codes = (start..stop).map(|row| {
            let index = usize::try_from(row / 10 % 6).unwrap();
            u8::try_from(if reverse {
                labels.len() - 1 - index
            } else {
                index
            })
            .unwrap()
        });
        DictArray::try_new(
            PrimitiveArray::from_iter(codes).into_array(),
            VarBinViewArray::from_iter_nullable_str(labels).into_array(),
        )
        .unwrap()
        .into_array()
    };
    if split {
        // Keep the physical scan batch size fixed. Reverse the second
        // codebook in each batch so that equal local codes mean different things.
        let left = dictionary(base, base + 1024, false);
        let right = dictionary(base + 1024, base + 2048, true);
        let dtype = left.dtype().clone();
        vortex::array::arrays::ChunkedArray::try_new([left, right], dtype)
            .unwrap()
            .into_array()
    } else {
        dictionary(base, base + 2048, false)
    }
}

fn verify_stored_grouping(lowercase: bool, split: bool) {
    const LABELS: [Option<&str>; 6] = [
        Some("ABC"),
        Some("abc"),
        None,
        Some(""),
        Some("東京"),
        Some("Mixed Case Beyond Inline Width"),
    ];
    const ROWS: i64 = 8192;
    let code = |row: i64| usize::try_from((row / 10) % 6).unwrap();
    let value = |row: i64| (row % 37) - 18;
    let fixture = stored_batches([0, 2048, 4096, 6144].map(|base| {
        let rows = base..base + 2048;
        StructArray::from_fields(&[
            (
                "n",
                PrimitiveArray::from_iter(rows.clone().map(|i| i % 10)).into_array(),
            ),
            ("key", paired_text(LABELS, base, split)),
            ("v", PrimitiveArray::from_iter(rows.map(value)).into_array()),
        ])
        .unwrap()
        .into_array()
    }));
    let plan = paired_group_plan(&fixture, lowercase);
    let mut expected = std::collections::BTreeMap::new();
    for row in 0..ROWS {
        let key = (
            row % 10,
            LABELS[code(row)].map(|label| {
                if lowercase {
                    label.to_lowercase()
                } else {
                    label.to_owned()
                }
            }),
        );
        *expected.entry(key).or_insert(0_i64) += value(row);
    }
    for form in [plan.clone(), plan.compact_streaming()] {
        let prepared = prepare_relational(&form, policy()).unwrap();
        let memory = prepared.session.memory().clone();
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let actual = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let work = observation.finish();
        let rows = json_rows(&actual);
        assert_eq!(rows.len(), expected.len());
        let mut remaining = expected.clone();
        for row in rows {
            let n = row["n"].as_i64().unwrap();
            let key = row["key"].as_str().map(str::to_owned);
            let signed_sum = remaining.remove(&(n, key.clone())).unwrap();
            let total = f64::from(i32::try_from(signed_sum).unwrap());
            assert_eq!(row, serde_json::json!({"n": n,"key": key,"total": total}));
        }
        assert!(remaining.is_empty());
        let cert = &actual.execution.native_io_certificate;
        assert!(cert.is_certified());
        assert!(!cert.fallback_attempted);
        assert!(
            !prepared.root_has_file_kernel(),
            "plain keys and transformed keys should use the same group owner"
        );
        if lowercase {
            assert!(
                cert.source_pushdown_report
                    .proof_basis
                    .split_whitespace()
                    .any(|p| p == "dictionary_text_retained_dictionary_rows=8192")
            );
        }
        // The single measure binds its existing page for each source batch.
        assert_eq!(work.aggregate_typed_contiguous_state_binds, 4);
        assert_eq!(work.aggregate_typed_paged_state_binds, 0);
        assert_eq!(work.key_cache_batches, 4);
        // Independent domains share only the NULL lookup. Equal labels
        // still reach the exact value index on their first local occurrence.
        let domains = u64::from(split) + 1;
        assert_eq!(work.key_cache_slots, 4 * 11 * (domains * 6 + 1));
        assert_eq!(work.key_cache_hits, 8192 - 4 * 10 * (domains * 5 + 1));
        drop((actual, prepared));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn dictionary_text_group_and_distinct_use_transformed_values_across_dictionaries() {
    let fixture = different_dictionary_chunks();
    let left = dictionary_fixture([Some(" A "), Some("a"), None]);
    let right = dictionary_fixture([Some(" B "), Some("a"), None]);
    let union = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: left.scan(),
        right: right.scan(),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    // Shared set alignment copies selected values once and remaps the codes.
    // Different source dictionaries keep their own exact values and nulls.
    for (input, dictionary) in [(fixture.scan(), 12), (union, 12)] {
        let grouped = VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
            input: transformed(input.clone()),
            group_by: vec![ColumnRef::new("key").unwrap()],
            grouping_sets: None,
            measures: vec![VortexSimpleAggregateMeasure::new(
                "count",
                None,
                "rows".into(),
            )],
        }));
        assert_eq!(
            checked(&ordered(grouped), dictionary),
            vec![
                serde_json::json!({"key":"a","rows":12}),
                serde_json::json!({"key":"b","rows":4}),
                serde_json::json!({"key":null,"rows":8}),
            ]
        );
        let distinct = VortexRelationalPlan::Unary(Box::new(VortexRelationalUnary {
            input: transformed(input),
            request: VortexQueryPrimitiveRequest::for_relational_input(
                VortexQueryPrimitiveKind::DistinctRows,
                shardloom_plan::ProjectionRequest::All,
            ),
        }));
        assert_eq!(
            checked(&ordered(distinct), dictionary),
            vec![
                serde_json::json!({"key":"a"}),
                serde_json::json!({"key":"b"}),
                serde_json::json!({"key":null})
            ]
        );
    }
}

#[test]
fn dictionary_text_filter_and_full_output_preserve_codes_values_nulls_and_order() {
    let fixture = different_dictionary_chunks();
    let left = dictionary_fixture([Some(" A "), Some("a"), None]);
    let right = dictionary_fixture([Some(" B "), Some("a"), None]);
    let union = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: left.scan(),
        right: right.scan(),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    for (input, dictionary) in [(fixture.scan(), 12), (union, 12)] {
        let filter = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: transformed(input.clone()),
            predicate: compare(
                col("key"),
                ComparisonOp::Eq,
                lit(ScalarValue::Utf8("a".into())),
            ),
        }));
        assert_eq!(
            checked(&filter, dictionary),
            vec![serde_json::json!({"key":"a"}); 12]
        );
        let expected = [Some("a"), Some("b"), None]
            .into_iter()
            .zip([12, 4, 8])
            .flat_map(|(key, count)| vec![serde_json::json!({"key":key}); count])
            .collect::<Vec<_>>();
        assert_eq!(checked(&ordered(transformed(input)), dictionary), expected);
    }
}

#[test]
fn dictionary_text_selection_before_transform_keeps_small_domain() {
    let rows = 96_i64;
    let fixture = |domain: [Option<&str>; 3]| {
        let dictionary = DictArray::try_new(
            PrimitiveArray::from_iter((0..rows).map(|row| u8::try_from(row % 3).unwrap()))
                .into_array(),
            VarBinViewArray::from_iter_nullable_str(domain).into_array(),
        )
        .unwrap()
        .into_array();
        Fixture::new(
            StructArray::from_fields(&[
                ("row_id", PrimitiveArray::from_iter(0..rows).into_array()),
                ("value", dictionary),
            ])
            .unwrap()
            .into_array(),
            usize::try_from(rows).unwrap(),
        )
    };
    let left = fixture([Some(" A "), Some("a"), None]);
    let right = fixture([Some(" B "), Some("a"), None]);
    let union = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: left.scan(),
        right: right.scan(),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    let selected = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: union,
        predicate: compare(
            binary(
                col("row_id"),
                BinaryOp::Remainder,
                lit(ScalarValue::Int64(5)),
            ),
            ComparisonOp::NotEq,
            lit(ScalarValue::Int64(0)),
        ),
    }));
    let plan = transformed(selected);
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let memory = prepared.session.memory().clone();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = [[Some("a"), Some("a"), None], [Some("b"), Some("a"), None]]
        .into_iter()
        .flat_map(|domain| {
            (0..rows).filter(|row| row % 5 != 0).map(
                move |row| serde_json::json!({"key": domain[usize::try_from(row % 3).unwrap()]}),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(json_rows(&result), expected);
    let certificate = &result.execution.native_io_certificate;
    assert!(certificate.is_certified());
    assert!(!certificate.side_effects.fallback_attempted);
    let proof = &certificate.source_pushdown_report.proof_basis;
    for expected in [
        "dictionary_text_dictionary_batches=4",
        "dictionary_text_dictionary_kernel_calls=8",
        "dictionary_text_row_kernel_calls=0",
        "dictionary_text_no_reduction_batches=0",
    ] {
        assert!(
            proof.split_whitespace().any(|token| token == expected),
            "{expected}: {proof}"
        );
    }
    drop((result, prepared));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn dictionary_text_compatible_outputs_reuse_the_same_completed_transform() {
    let fixture = dictionary_fixture([Some("İßΣΟΣ"), Some("é"), None]);
    let lower = || function("lower", vec![col("value")]);
    let plan = project(
        fixture.scan(),
        vec![
            ("lower", lower()),
            ("again", lower()),
            ("characters", function("length", vec![lower()])),
            ("bytes", function("byte_length", vec![lower()])),
        ],
    );
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let counts = observation.finish();
    assert!(counts.expression_output_reuses >= 3);
    assert_eq!(counts.expression_prepared_utf8_rows, 6);
    let expected = [
        serde_json::json!({"lower":"i\u{307}ßσος", "again":"i\u{307}ßσος", "characters":6, "bytes":11}),
        serde_json::json!({"lower":"é", "again":"é", "characters":1, "bytes":2}),
        serde_json::json!({"lower":null, "again":null, "characters":null, "bytes":null}),
    ];
    assert_eq!(
        json_rows(&result),
        (0..12)
            .map(|row| expected[row % 3].clone())
            .collect::<Vec<_>>()
    );
}

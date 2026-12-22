//! Equivalent flat programs retain source demand and evaluation barriers.

use super::*;
use crate::relational_query::{
    VortexRelationalLimit, VortexRelationalPipeline, VortexRelationalStage as Stage,
};
use serde_json::json;

fn text_prefix(input: VortexRelationalPlan, needle: &str) -> VortexRelationalPlan {
    let aliases = project(input, &[("word", "label"), ("n", "value")]);
    let filter = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: aliases,
        predicate: Expression::new(
            ExprId::new("prefix").unwrap(),
            ExpressionKind::FunctionCall {
                name: "utf8_starts_with".into(),
                args: vec![
                    column("label"),
                    Expression::literal(
                        ExprId::new("prefix_literal").unwrap(),
                        ScalarValue::Utf8(needle.to_owned()),
                    ),
                ],
            },
        ),
    }));
    project(filter, &[("value", "row")])
}

#[test]
fn parquet_demand_literal_prefix_prunes_and_decodes_only_selected_payloads() {
    const GROUP: usize = 12_289;
    for dictionary in [false, true] {
        let labels = (0..3 * GROUP).map(|row| match row / GROUP {
            0 => Some("before"),
            2 => Some("later"),
            _ if row % 19 == 0 => None,
            _ if row % 101 == 0 => Some("hit🌐\n"),
            _ if row % 37 == 0 => Some("hit"),
            _ if row % 2 == 0 => Some("hi"),
            _ => Some("hiu"),
        });
        let expected: Vec<_> = labels
            .clone()
            .enumerate()
            .filter(|(_, text)| text.is_some_and(|s| s.starts_with("hit")))
            .map(|(row, _)| json!({"row": row}))
            .collect();
        let fixture = ParquetFixture::with_properties(
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("n", DataType::Int64, false),
                    Field::new("word", DataType::Utf8, true),
                ])),
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        0..i64::try_from(GROUP * 3).unwrap(),
                    )),
                    Arc::new(StringArray::from_iter(labels)),
                ],
            )
            .unwrap(),
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(GROUP))
                .set_statistics_enabled(EnabledStatistics::Chunk)
                .set_dictionary_enabled(dictionary)
                .build(),
        );
        let plan = text_prefix(fixture.scan(&[], None), "hit");
        for equivalent in [plan.clone(), plan.compact_streaming()] {
            let prepared = fixture.prepare(&equivalent);
            let collected = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&collected), expected);
            let work = collected.execution.input.as_ref().unwrap();
            assert_eq!(work.columnar_row_groups_read, 1);
            assert_eq!(work.columnar_key_filter_rows_decoded, GROUP as u64);
            assert_eq!(
                work.columnar_key_filter_rows_selected,
                expected.len() as u64
            );
            assert_eq!(work.columnar_payload_rows_decoded, expected.len() as u64);
        }
    }
}

#[test]
fn parquet_demand_literal_prefix_preserves_utf8_boundaries_and_nulls() {
    let values = [
        None,
        Some(""),
        Some("\0"),
        Some("a"),
        Some("a\u{10ffff}"),
        Some("a\u{10ffff}bb"),
        Some("b"),
        Some("\u{d7ff}"),
        Some("\u{d7ff}t"),
        Some("\u{e000}"),
        Some("\u{10ffff}"),
        Some("\u{10ffff}a"),
        Some("%_"),
        Some("éλ"),
        Some("ê"),
    ];
    let fixture = ParquetFixture::with_batch_rows(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n", DataType::Int64, false),
                Field::new("word", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    0..i64::try_from(values.len()).unwrap(),
                )),
                Arc::new(StringArray::from_iter(values)),
            ],
        )
        .unwrap(),
        EnabledStatistics::Chunk,
        4,
    );
    for prefix in [
        "",
        "\0",
        "a",
        "a\u{10ffff}",
        "\u{d7ff}",
        "\u{10ffff}",
        "%_",
        "é",
        "absent",
    ] {
        let result = fixture
            .prepare(&text_prefix(fixture.scan(&[], None), prefix))
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let expected: Vec<_> = values
            .iter()
            .enumerate()
            .filter(|(_, text)| text.is_some_and(|s| s.starts_with(prefix)))
            .map(|(row, _)| json!({"row": row}))
            .collect();
        assert_eq!(json_rows(&result), expected, "{prefix:?}");
    }
}

fn predicate(name: &str, op: ComparisonOp, value: i64) -> Expression {
    Expression::new(
        ExprId::new("predicate").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(column(name)),
            op,
            right: Box::new(Expression::literal(
                ExprId::new("literal").unwrap(),
                ScalarValue::Int64(value),
            )),
        },
    )
}

#[test]
fn parquet_demand_pipeline_projects_through_ranges_without_reading_unused_columns() {
    let fixture = ParquetFixture::new();
    for group in 0..4 {
        for column in [1, 2] {
            fixture.corrupt_chunk(group, column);
        }
    }
    let input = project(
        fixture.scan(&[], None),
        &[("text", "payload"), ("n", "key"), ("other", "unused")],
    );
    let ranged = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input,
        offset: 2,
        count: 4,
    }));
    let plan = project(ranged, &[("key", "result")]);
    for equivalent in [plan.clone(), plan.compact_streaming()] {
        let prepared = fixture.prepare(&equivalent);
        let initial = prepared.snapshot().memory.reserved_bytes;
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            (2..6).map(|n| json!({"result":n})).collect::<Vec<_>>()
        );
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.columnar_projected_columns, 1);
        assert_eq!(report.columnar_physical_leaf_columns, 1);
        assert_eq!(report.columnar_requested_prefix_rows, 6);
        assert_eq!(report.columnar_rows_decoded, 6);
        drop(result);
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

#[test]
fn parquet_demand_pipeline_retains_unused_computation_before_a_rejecting_filter() {
    let fixture = ParquetFixture::with_batch(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n", DataType::Int64, false),
                Field::new("text", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["1", "2", "invalid"])),
            ],
        )
        .unwrap(),
        EnabledStatistics::Chunk,
    );
    let computed = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: fixture.scan(&[], None),
        expressions: vec![
            ("key".into(), column("n")),
            (
                "unused".into(),
                Expression::cast(
                    ExprId::new("fallible").unwrap(),
                    column("text"),
                    shardloom_core::LogicalDType::Int64,
                ),
            ),
        ],
    }));
    let filtered = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: computed,
        predicate: predicate("key", ComparisonOp::Eq, 1),
    }));
    let plan = project(filtered, &[("key", "result")]);
    for equivalent in [plan.clone(), plan.compact_streaming()] {
        let prepared = fixture.prepare(&equivalent);
        let initial = prepared.snapshot().memory.reserved_bytes;
        assert!(
            prepared
                .collect_jsonl(&CancellationToken::default())
                .is_err()
        );
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

#[test]
fn parquet_demand_pipeline_many_filters_keep_balanced_source_predicates() {
    let fixture = ParquetFixture::new();
    fixture.corrupt_chunk(0, 0);
    let mut stages = vec![Stage::Project(vec![("key".into(), column("n"))])];
    stages.extend((0..128).map(|_| Stage::Filter(predicate("key", ComparisonOp::Gt, -1))));
    stages.push(Stage::Filter(predicate("key", ComparisonOp::Eq, 5)));
    let plan = VortexRelationalPlan::Pipeline(Box::new(VortexRelationalPipeline {
        input: fixture.scan(&[], None),
        stages,
    }));
    let prepared = fixture.prepare(&plan);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), [json!({"key":5})]);
    let report = result.execution.input.as_ref().unwrap();
    assert_eq!(report.columnar_projected_columns, 1);
    assert_eq!(report.columnar_row_groups_read, 1);
    assert_eq!(report.columnar_rows_decoded, 4);
}

#[test]
fn parquet_demand_pipeline_long_alias_chain_does_not_recharge_unchanged_demand() {
    let fixture = ParquetFixture::new();
    for group in 0..4 {
        fixture.corrupt_chunk(group, 2);
    }
    let mut name = "n";
    let stages = (0..512)
        .map(|_| {
            let alias = if name == "n" { "key" } else { "n" };
            let stage = Stage::Project(vec![(alias.into(), column(name))]);
            name = alias;
            stage
        })
        .collect();
    let plan = VortexRelationalPlan::Pipeline(Box::new(VortexRelationalPipeline {
        input: fixture.scan(&[], None),
        stages,
    }));
    let prepared = fixture.prepare(&plan);
    let initial = prepared.snapshot().memory.reserved_bytes;
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        (0..16).map(|n| json!({"n":n})).collect::<Vec<_>>()
    );
    assert_eq!(
        result
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_projected_columns,
        1
    );
    drop(result);
    prepared
        .session
        .shared_memory_pool()
        .reclaim_optional_memory();
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

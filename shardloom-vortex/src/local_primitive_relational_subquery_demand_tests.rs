//! Validation of outer values belongs to the subquery, before any later filter.
use super::*;
use crate::relational_query::{
    VortexRelationalFilter, VortexRelationalProject, VortexRelationalSpillPolicy,
};
use serde_json::json;
use shardloom_core::{ExprId, Expression, ScalarValue};
use vortex::array::{arrays::VarBinViewArray, validity::Validity};

fn column(name: &str) -> Expression {
    Expression::column(ExprId::new(name).unwrap(), ColumnRef::new(name).unwrap())
}

fn project(input: VortexRelationalPlan, fields: &[(&str, &str)]) -> VortexRelationalPlan {
    VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input,
        expressions: fields
            .iter()
            .map(|(from, to)| (to.to_string(), column(from)))
            .collect(),
    }))
}

fn outer(bad_tail: bool) -> Fixture {
    let tail = if bad_tail { f64::NAN } else { 4.0 };
    let input = StructArray::new(
        ["z_payload", "id", "lookup", "a_payload", "unused"].into(),
        vec![
            VarBinViewArray::from_iter_str(["one", "two", "three", "four"]).into_array(),
            PrimitiveArray::from_iter([0_i64, 1, 2, 3]).into_array(),
            PrimitiveArray::from_option_iter([Some(1_i64), Some(2), None, Some(4)].into_iter())
                .into_array(),
            PrimitiveArray::from_iter([1_f64, 2.0, 3.0, tail]).into_array(),
            PrimitiveArray::from_iter([80_u32, 81, 82, 83]).into_array(),
        ],
        4,
        Validity::NonNullable,
    )
    .into_array();
    Fixture::new(input, 2)
}

fn inner() -> Fixture {
    Fixture::new(
        single(
            "k",
            PrimitiveArray::from_option_iter([Some(2_i64), None, Some(2)]).into_array(),
        ),
        2,
    )
}

fn query(outer: &Fixture, inner: &Fixture, negated: bool) -> VortexRelationalPlan {
    plan(
        outer,
        inner,
        Kind::In {
            columns: vec![key("lookup", "k")],
        },
        negated,
        vec![],
    )
}

fn bound(prepared: &PreparedVortexRelational) -> (&Node, &native_relational_subquery::Spec) {
    let PreparedRoot::Bound(node) = &prepared.root else {
        panic!("expected static membership")
    };
    let mut node = node.as_ref();
    loop {
        match node.semantic_kind() {
            NodeKind::Project { input, .. }
            | NodeKind::Pipeline { input, .. }
            | NodeKind::Aggregate { input, .. }
            | NodeKind::Filter { input, .. } => node = input,
            NodeKind::Subquery { input, spec, .. } => return (input, spec),
            _ => panic!("membership disappeared from the prepared declaration"),
        }
    }
}

#[test]
fn held_membership_demand_prunes_wide_file_before_filter_and_grouping() {
    use super::super::aggregate_tests::{aggregate, measure};
    let mut names = vec![
        String::from("lookup"),
        String::from("grp"),
        String::from("val"),
        String::from("txt"),
    ];
    let rows = 4099;
    let ids = 0..i64::try_from(rows).unwrap();
    let mut arrays = vec![
        PrimitiveArray::from_option_iter(ids.clone().map(|i| (i % 7 != 0).then_some(i % 5)))
            .into_array(),
        PrimitiveArray::from_iter(ids.clone().map(|i| i % 3)).into_array(),
        PrimitiveArray::from_iter(ids).into_array(),
        VarBinViewArray::from_iter_str(
            (0..rows).map(|i| if i % 2 == 0 { "other" } else { "misión" }),
        )
        .into_array(),
    ];
    for i in 0_u32..34 {
        names.push(format!("unread_{i}"));
        arrays.push(PrimitiveArray::from_iter(std::iter::repeat_n(i, rows)).into_array());
    }
    let left = Fixture::new(
        StructArray::new(
            FieldNames::from(names.iter().map(String::as_str).collect::<Vec<_>>()),
            arrays,
            rows,
            Validity::NonNullable,
        )
        .into_array(),
        257,
    );
    let right = Fixture::new(
        // A complete dense build with two holes inside the probe domain.
        single(
            "k",
            PrimitiveArray::from_iter([1_i64, 1, 3].into_iter().chain(5..133)).into_array(),
        ),
        17,
    );
    let filtered = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: query(&left, &right, true),
        predicate: column("predicate"),
    }));
    let fields = names
        .iter()
        .map(|name| (name.as_str(), name.as_str()))
        .collect::<Vec<_>>();
    let grouped = aggregate(
        project(filtered, &fields),
        &["grp"],
        vec![measure("min", Some("val"), "least")],
    );
    let prepared = prepare_relational(&grouped, policy()).unwrap();
    let (input, spec) = bound(&prepared);
    assert_eq!(input.fields.len(), 4);
    assert!(
        input
            .fields
            .iter()
            .all(|(name, _)| !name.starts_with("unread_"))
    );
    assert_eq!(
        spec.visible_fields()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["grp", "val", "predicate"]
    );
    #[cfg(debug_assertions)]
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    #[cfg(debug_assertions)]
    {
        let counts = observation.finish();
        assert_eq!(counts.membership_directories, 1);
        assert_eq!(counts.membership_direct_probes, rows as u64);
        assert_eq!(counts.subquery_hidden_values_checked, 2 * rows as u64);
        assert_eq!(counts.subquery_marker_rows, rows as u64);
        assert!(counts.subquery_marker_bytes >= 2 * rows.div_ceil(8) as u64);
        assert!(counts.subquery_marker_bytes < rows as u64 / 3);
    }
    let mut actual = json_rows(&result);
    actual.sort_by_key(|row| row["grp"].as_i64().unwrap());
    let expected = (0..3)
        .map(|group| {
            let first = (0..rows)
                .find(|&i| i % 7 != 0 && !matches!(i % 5, 1 | 3) && i % 3 == group)
                .unwrap();
            json!({"grp":group,"least":first})
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
}

#[test]
fn held_membership_demand_retains_validation_order_but_only_returns_live_fields() {
    let left = outer(false);
    let right = inner();
    for negated in [false, true] {
        let query = project(
            query(&left, &right, negated),
            &[("predicate", "hit"), ("id", "row")],
        );
        let prepared = prepare_relational(&query, policy()).unwrap();
        let (input, spec) = bound(&prepared);
        assert!(!input.fields.iter().any(|(name, _)| name == "unused"));
        assert!(input.fields.iter().any(|(name, _)| name == "lookup"));
        assert!(input.fields.iter().any(|(name, _)| name == "z_payload"));
        let output = spec
            .visible_fields()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(output, ["id", "predicate"]);
        let original = ["z_payload", "id", "lookup", "a_payload", "predicate"];
        assert_eq!(
            spec.fields
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            original
                .into_iter()
                .filter(|name| *name != "a_payload"
                    || input.fields.iter().any(|(field, _)| field == *name))
                .collect::<Vec<_>>()
        );
        let baseline = prepared.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let counters = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        #[cfg(debug_assertions)]
        assert_eq!(
            counters.finish().subquery_hidden_values_checked,
            ((spec.fields.len() - 2) * 4) as u64
        );
        assert_eq!(
            json_rows(&result),
            [
                json!({"hit": null,"row":0}),
                json!({"hit": !negated,"row":1}),
                json!({"hit":null,"row":2}),
                json!({"hit":null,"row":3}),
            ]
        );
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
}

#[test]
fn held_membership_demand_observes_invalid_late_losers_including_inactive_guards() {
    let left = outer(true);
    let right = inner();
    for guarded in [false, true] {
        let mut full = query(&left, &right, false);
        if let VortexRelationalPlan::Subquery(query) = &mut full
            && guarded
        {
            query.evaluation_guard = Some(Expression::literal(
                ExprId::new("off").unwrap(),
                ScalarValue::Boolean(false),
            ));
        }
        let filtered = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: full.clone(),
            predicate: column("predicate"),
        }));
        let narrowed = project(filtered, &[("id", "row")]);
        let mut reference = None;
        for plan in [&full, &narrowed] {
            for spill in [false, true] {
                let mut prepared = prepare_relational(plan, policy()).unwrap();
                let directory = left.0.join("runs");
                if spill {
                    fs::create_dir(&directory).unwrap();
                    prepared = prepared
                        .with_spill(
                            VortexRelationalSpillPolicy::new(&directory, 64 << 20, 1 << 20)
                                .unwrap(),
                        )
                        .unwrap();
                }
                let baseline = prepared.snapshot().reserved_without_source_segment_cache();
                let err = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .err()
                    .unwrap()
                    .to_string();
                assert!(err.contains("finite"), "{err}");
                assert_eq!(reference.get_or_insert_with(|| err.clone()), &err);
                assert_eq!(prepared.snapshot().completed_executions, 0);
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    baseline
                );
                drop(prepared);
                if spill {
                    fs::remove_dir(directory).unwrap();
                }
            }
        }
    }
}

#[test]
fn held_membership_demand_tracks_swapped_aliases_and_active_guard_columns() {
    let left = outer(false);
    let right = inner();
    let mut query = query(&left, &right, false);
    let VortexRelationalPlan::Subquery(inner) = &mut query else {
        unreachable!()
    };
    inner.input = project(
        left.scan(),
        &[
            ("id", "unused"),
            ("unused", "id"),
            ("z_payload", "alias"),
            ("lookup", "lookup"),
        ],
    );
    inner.evaluation_guard = Some(Expression::new(
        ExprId::new("only-second").unwrap(),
        shardloom_core::ExpressionKind::Compare {
            left: Box::new(column("unused")),
            op: ComparisonOp::Eq,
            right: Box::new(Expression::literal(
                ExprId::new("one").unwrap(),
                ScalarValue::Int64(1),
            )),
        },
    ));
    let projected = project(query, &[("id", "actual_id"), ("predicate", "answer")]);
    let prepared = prepare_relational(&projected, policy()).unwrap();
    let (_, spec) = bound(&prepared);
    assert!(spec.fields.iter().any(|(name, _)| name == "alias"));
    assert!(spec.fields.iter().any(|(name, _)| name == "unused"));
    assert_eq!(
        json_rows(
            &prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap()
        ),
        [
            json!({"actual_id":80,"answer":null}),
            json!({"actual_id":81,"answer":true}),
            json!({"actual_id":82,"answer":null}),
            json!({"actual_id":83,"answer":null}),
        ]
    );
}

#[test]
fn held_membership_demand_keeps_computed_aliases_above_a_narrowed_join() {
    let left = Fixture::new(
        keyed(&[Some(1), Some(2), Some(3), Some(2)], &[9, 4, 5, 7]),
        2,
    );
    let build = Fixture::new(keyed(&[Some(1), Some(2), Some(3)], &[17, 2, 8]), 2);
    let right = inner();
    let mut full = query(&left, &right, false);
    let VortexRelationalPlan::Subquery(membership) = &mut full else {
        unreachable!()
    };
    let join = join(&left, &build, JoinKind::Inner);
    membership.input = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: join,
        expressions: vec![
            ("id".into(), column("debit")),
            ("lookup".into(), column("credit")),
            ("unused".into(), column("debit")),
            (
                "credit".into(),
                Expression::new(
                    ExprId::new("computed").unwrap(),
                    shardloom_core::ExpressionKind::Compare {
                        left: Box::new(column("debit")),
                        op: ComparisonOp::Gt,
                        right: Box::new(column("credit")),
                    },
                ),
            ),
        ],
    }));
    let narrow = project(full.clone(), &[("id", "id"), ("predicate", "answer")]);
    let prepared = prepare_relational(&narrow, policy()).unwrap();
    let (input, spec) = bound(&prepared);
    assert!(!input.fields.iter().any(|(name, _)| name == "unused"));
    assert!(spec.fields.iter().any(|(name, _)| name == "credit"));
    assert_eq!(
        spec.visible_fields()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["id", "predicate"]
    );
    let rows = json_rows(
        &prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap(),
    );
    let full = prepare_relational(&full, policy()).unwrap();
    let original = json_rows(&full.collect_jsonl(&CancellationToken::default()).unwrap());
    assert_eq!(
        rows,
        original
            .iter()
            .map(|row| json!({"id":row["id"],"answer":row["predicate"]}))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        rows,
        [
            json!({"id":9,"answer":null}),
            json!({"id":4,"answer":true}),
            json!({"id":5,"answer":null}),
            json!({"id":7,"answer":true}),
        ]
    );
}

#[test]
fn held_membership_demand_allows_an_empty_result_after_cancellation_and_pressure() {
    let left = outer(false);
    let right = inner();
    let query = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: query(&left, &right, true),
        predicate: column("predicate"),
    }));
    let prepared = prepare_relational(&project(query, &[("id", "id")]), policy()).unwrap();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let token = CancellationToken::default();
    token.cancel();
    assert!(prepared.collect_jsonl(&token).is_err());
    let memory = prepared.snapshot().memory;
    let held = prepared
        .session
        .memory()
        .reserve(memory.limit_bytes - memory.reserved_bytes - 1024)
        .unwrap();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    drop(held);
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), Vec::<serde_json::Value>::new());
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
}

#[test]
fn held_scalar_demand_keeps_ordered_validation_and_returns_only_visible_fields() {
    let right = Fixture::new(
        single("k", PrimitiveArray::from_iter([13_i64]).into_array()),
        1,
    );
    for bad_tail in [false, true] {
        let left = outer(bad_tail);
        for active in [false, true] {
            let mut full = plan(&left, &right, Kind::Scalar, false, vec![]);
            if !active && let VortexRelationalPlan::Subquery(query) = &mut full {
                query.evaluation_guard = Some(Expression::literal(
                    ExprId::new("off").unwrap(),
                    ScalarValue::Boolean(false),
                ));
            }
            let narrow = project(full.clone(), &[("predicate", "value"), ("id", "row")]);
            let prepared = prepare_relational(&narrow, policy()).unwrap();
            let (input, spec) = bound(&prepared);
            assert!(!input.fields.iter().any(|(name, _)| name == "unused"));
            assert!(input.fields.iter().any(|(name, _)| name == "z_payload"));
            assert_eq!(
                spec.visible_fields()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>(),
                ["id", "predicate"]
            );
            let initial = prepared.snapshot().reserved_without_source_segment_cache();
            let result = prepared.collect_jsonl(&CancellationToken::default());
            if bad_tail {
                let error = result.err().expect("hidden non-finite value").to_string();
                let reference = prepare_relational(&full, policy())
                    .unwrap()
                    .collect_jsonl(&CancellationToken::default())
                    .err()
                    .unwrap()
                    .to_string();
                assert!(error.contains("finite"), "{error}");
                assert_eq!(error, reference);
            } else {
                let expected = (0..4)
                    .map(|row| json!({"row":row,"value":active.then_some(13)}))
                    .collect::<Vec<_>>();
                assert_eq!(json_rows(&result.unwrap()), expected);
            }
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                initial
            );
        }
    }
}

//! Compare the outer range to a complete stable sort after every frame.

use super::*;
use crate::relational_query::{
    VortexRelationalLimit, VortexRelationalProject, VortexRelationalSort,
};
use shardloom_core::{ExprId, Expression};

const ROWS: usize = 523;

fn input() -> Fixture {
    let rows = 0_i32..i32::try_from(ROWS).unwrap();
    Fixture::new(
        StructArray::from_fields(&[
            (
                "id",
                PrimitiveArray::from_iter(
                    rows.clone().map(|i| u64::MAX - u64::try_from(i).unwrap()),
                )
                .into_array(),
            ),
            (
                "bucket",
                PrimitiveArray::from_option_iter(
                    rows.clone().map(|i| (i % 13 != 0).then_some(i % 7 - 3)),
                )
                .into_array(),
            ),
            (
                "amount",
                PrimitiveArray::from_option_iter(
                    rows.map(|i| (i % 13 != 0 && i % 11 != 0).then_some(i % 9 - 4)),
                )
                .into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        47,
    )
}

fn key(name: &str, descending: bool, nulls: NullOrder) -> OrderKey {
    OrderKey {
        column: column(name),
        descending,
        nulls: Some(nulls),
    }
}

fn calculated(input: VortexRelationalPlan, lag: bool) -> VortexRelationalPlan {
    use VortexRelationalWindowFunction as Win;
    let mut measures = vec![
        ("rolling", Win::Framed(Function::Sum(column("amount")))),
        ("present", Win::Framed(Function::Count(column("amount")))),
        ("place", Win::DenseRank),
        ("fraction", Win::PercentRank),
    ];
    if lag {
        measures.push((
            "prior",
            Win::Lag {
                column: column("amount"),
                offset: 1,
            },
        ));
    }
    VortexRelationalPlan::Window(Box::new(Window {
        input,
        columns: vec![column("id"), column("bucket")],
        expressions: measures
            .into_iter()
            .map(|(name, function)| WindowExpression {
                output_column: name.into(),
                partition_by: vec![column("bucket")],
                order_by: vec![key("id", true, NullOrder::Last)],
                frame: matches!(&function, Win::Framed(_)).then(|| Frame {
                    unit: Unit::Rows,
                    start: Bound::Preceding(distance(2)),
                    end: Bound::CurrentRow,
                    exclusion: Exclusion::NoOthers,
                }),
                function,
            })
            .collect(),
    }))
}

fn verify(input: VortexRelationalPlan, keys: Vec<OrderKey>, admitted: bool) {
    let sort = VortexRelationalPlan::Sort(Box::new(VortexRelationalSort { input, keys }));
    let complete = prepare_relational(&sort, policy())
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = json_rows(&complete);
    assert_eq!(expected.len(), ROWS);
    let query = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: sort,
        offset: 7,
        count: 12,
    }));
    for plan in [query.clone(), query.compact_streaming()] {
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected[7..19]);
        assert!(result.execution.native_io_certificate.is_certified());
        assert!(!result.execution.native_io_certificate.fallback_attempted);
        #[cfg(debug_assertions)]
        assert_eq!(
            observation.finish().sort_streaming_prefix_rows_validated,
            if admitted { 19 } else { ROWS as u64 }
        );
        #[cfg(not(debug_assertions))]
        let _ = admitted;
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn window_prefix_orders_complete_counts_ranks_and_fractions_with_nullable_keys() {
    let fixture = input();
    let plan = calculated(fixture.scan(), false);
    for nulls in [NullOrder::First, NullOrder::Last] {
        for descending in [true, false] {
            verify(
                plan.clone(),
                vec![
                    key("rolling", descending, nulls),
                    key("bucket", !descending, nulls),
                    key("place", descending, nulls),
                    key("id", !descending, nulls),
                ],
                true,
            );
            verify(
                plan.clone(),
                vec![
                    key("present", descending, nulls),
                    key("fraction", !descending, nulls),
                ],
                true,
            );
        }
    }
}

#[test]
fn window_prefix_resolves_renamed_keys_and_keeps_source_order_for_ties() {
    let fixture = input();
    let names = [("rolling", "id"), ("id", "rolling"), ("extra", "rolling")];
    let query = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: calculated(fixture.scan(), false),
        expressions: names
            .into_iter()
            .map(|(name, source)| {
                (
                    name.into(),
                    Expression::column(ExprId::new(name).unwrap(), column(source)),
                )
            })
            .collect(),
    }));
    verify(query, vec![key("id", true, NullOrder::First)], true);
}

#[test]
fn window_prefix_leaves_source_valued_results_with_full_publication() {
    let fixture = input();
    verify(
        calculated(fixture.scan(), true),
        vec![key("place", false, NullOrder::Last)],
        false,
    );
}

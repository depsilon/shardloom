//! Compare span input with ordinary zipped expansion through one bound plan.

use super::*;
use crate::{
    local_primitives::native_relational_observation::Session,
    query_primitive::{VortexExplodeProjectionRequest, VortexQueryPrimitiveKind as Kind},
    relational_query::VortexRelationalUnary,
};
use serde_json::{Value, json};
use vortex::array::arrays::ListViewArray;

fn fixture(keys: Vec<Option<i64>>, lists: ArrayRef, chunk_rows: usize) -> Fixture {
    let rows = keys.len();
    Fixture::new(
        StructArray::new(
            FieldNames::from(["items", "id", "key"]),
            vec![
                lists,
                PrimitiveArray::from_iter(0..u64::try_from(rows).unwrap()).into_array(),
                PrimitiveArray::from_option_iter(keys).into_array(),
            ],
            rows,
            Validity::NonNullable,
        )
        .into_array(),
        chunk_rows,
    )
}

fn plan(
    fixture: &Fixture,
    function: &str,
    control: bool,
    limit: Option<usize>,
) -> VortexRelationalPlan {
    let mut request = VortexQueryPrimitiveRequest::for_relational_input(
        Kind::ExplodeRows,
        shardloom_plan::ProjectionRequest::All,
    );
    request.explode_projection = Some(VortexExplodeProjectionRequest::new(
        ColumnRef::new("items").unwrap(),
    ));
    request.source_order_limit = limit;
    let input = VortexRelationalPlan::Unary(Box::new(VortexRelationalUnary {
        input: fixture.scan(),
        request,
    }));
    let mut measures = vec![measure(function, Some("items"), "v")];
    if control {
        measures.push(measure("count", None, "emitted"));
    }
    aggregate(input, &["key"], measures)
}

fn gather(
    plan: &VortexRelationalPlan,
) -> (
    Vec<Value>,
    crate::local_primitives::native_relational_observation::Counts,
) {
    let query = prepare_relational(plan, policy()).unwrap();
    let observation = Session::start();
    let collected = query.collect_jsonl(&CancellationToken::default()).unwrap();
    let work = observation.finish();
    assert!(collected.execution.native_io_certificate.is_certified());
    (json_rows(&collected), work)
}

#[test]
fn list_span_groups_share_validated_children_and_keep_first_seen_null_groups() {
    // The first list and the last are sliced out. Two retained parents
    // overlap in the child domain. The empty list must never intern key 8.
    let lists = ListViewArray::try_new(
        PrimitiveArray::from_option_iter([Some(99i64), Some(9), None, Some(-4), Some(3), Some(7)])
            .into_array(),
        PrimitiveArray::from_iter([0u64, 1, 1, 2, 2, 3, 0]).into_array(),
        PrimitiveArray::from_iter([1u64, 3, 0, 0, 3, 3, 1]).into_array(),
        Validity::from_iter([true, true, true, false, true, true, true]),
        &mut vortex::array::VortexSessionExecute::create_execution_ctx(&VortexSession::empty()),
    )
    .unwrap()
    .into_array()
    .slice(1..6)
    .unwrap();
    for chunk in [1, 3, 5] {
        let input = fixture(
            vec![Some(4), Some(8), Some(3), None, Some(4)],
            lists.clone(),
            chunk,
        );
        for function in ["sum", "count", "avg"] {
            let (rows, work) = gather(&plan(&input, function, false, None));
            let (mut expanded, ordinary) = gather(&plan(&input, function, true, None));
            for row in &mut expanded {
                row.as_object_mut().unwrap().remove("emitted");
            }
            assert_eq!(rows, expanded);
            assert_eq!((work.list_span_parents, work.list_span_children), (4, 10));
            assert_eq!(work.group_ordinal_rows, 4);
            assert_eq!(ordinary.list_span_children, 0);
            assert_eq!(ordinary.group_ordinal_rows, 10);
            if function == "sum" {
                assert_eq!(
                    rows,
                    vec![
                        json!({"key":4, "v":11.0}),
                        json!({"key":3, "v":null}),
                        json!({"key":null, "v":-1.0}),
                    ]
                );
            }
        }
        let (prefix, work) = gather(&plan(&input, "sum", false, Some(2)));
        assert_eq!(prefix, vec![json!({"key":4,"v":9.0})]);
        assert_eq!(work.list_span_parents, 0);
    }
}

#[test]
fn list_span_groups_split_a_long_parent_without_reordering_boundary_values() {
    let children = (0..6145).map(|i| match i {
        0 => Some(i64::MAX),
        2047 => Some(3),
        2048 => Some(i64::MIN),
        4096 => None,
        _ => Some(0),
    });
    let lists = ListViewArray::try_new(
        PrimitiveArray::from_option_iter(children).into_array(),
        PrimitiveArray::from_iter([0u64, 2047]).into_array(),
        PrimitiveArray::from_iter([6145u64, 2]).into_array(),
        Validity::NonNullable,
        &mut vortex::array::VortexSessionExecute::create_execution_ctx(&VortexSession::empty()),
    )
    .unwrap()
    .into_array();
    let input = fixture(vec![Some(7), Some(2)], lists, 2);
    let (rows, work) = gather(&plan(&input, "sum", false, None));
    let (mut control, ordinary) = gather(&plan(&input, "sum", true, None));
    for row in &mut control {
        row.as_object_mut().unwrap().remove("emitted");
    }
    assert_eq!(rows, control);
    assert_eq!(rows[0], json!({"key":7, "v":2.0}));
    assert_eq!(work.list_span_children, 6147);
    assert_eq!(work.list_span_parents, 5);
    assert_eq!(work.group_ordinal_rows, 5);
    assert_eq!(ordinary.group_ordinal_rows, 6147);
    assert!(work.list_span_bytes > 0 && work.list_span_bytes <= 2048);
}

#[test]
fn list_span_groups_release_bounded_state_after_pressure_and_cancelled_delivery() {
    let lists = ListViewArray::try_new(
        PrimitiveArray::from_iter(0..8192_i32).into_array(),
        PrimitiveArray::from_iter((0..2048_u64).map(|k| k * 4)).into_array(),
        PrimitiveArray::from_iter([4_u64; 2048]).into_array(),
        Validity::NonNullable,
        &mut vortex::array::VortexSessionExecute::create_execution_ctx(&VortexSession::empty()),
    )
    .unwrap()
    .into_array();
    let keys = PrimitiveArray::from_iter((0..2048_i32).map(|k| k % 19)).into_array();
    let input = Fixture::new(
        StructArray::from_fields(&[("key", keys), ("items", lists)])
            .unwrap()
            .into_array(),
        819,
    );
    let query = prepare_relational(&plan(&input, "count", false, None), policy()).unwrap();
    let reserved = || {
        query
            .session
            .snapshot()
            .reserved_without_source_segment_cache()
    };
    let baseline = reserved();
    let pressure = query
        .session
        .memory()
        .reserve((32 << 20) - baseline - 2048)
        .unwrap();
    assert!(query.collect_jsonl(&CancellationToken::default()).is_err());
    drop(pressure);
    assert_eq!(reserved(), baseline);
    let cancelled = CancellationToken::default();
    let mut delivered = 0;
    assert!(
        query
            .for_each_batch(&cancelled, |_, _| {
                delivered += 1;
                cancelled.cancel();
                Ok(())
            })
            .is_err()
    );
    assert_eq!(delivered, 1);
    assert_eq!(query.snapshot().completed_executions, 0);
    assert_eq!(reserved(), baseline);
    let observation = Session::start();
    let result = query.collect_jsonl(&CancellationToken::default()).unwrap();
    let counts = observation.finish();
    let expected = (0..19)
        .map(|key| json!({"key": key, "v": 4 * (2048 / 19 + i32::from(key < 2048 % 19))}))
        .collect::<Vec<_>>();
    assert_eq!(json_rows(&result), expected);
    assert_eq!(counts.list_span_children, 8192);
    assert_eq!(counts.list_span_parents, 2048);
    assert_eq!(
        counts.list_span_bytes,
        512 * std::mem::size_of::<crate::local_primitives::native_relational_aggregate::ListSpan>()
            as u64
    );
    assert_eq!(query.snapshot().completed_executions, 1);
}

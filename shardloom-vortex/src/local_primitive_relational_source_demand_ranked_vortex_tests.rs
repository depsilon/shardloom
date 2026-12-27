//! A Vortex import must keep a rich bounded sort independent of input fragmentation.

use super::super::indexed::Indexed;
use super::*;
use crate::local_primitives::VortexLocalPrimitiveRowExportFormat as Format;
use arrow_array::BooleanArray;

#[path = "local_primitive_relational_source_demand_nested_layout_tests.rs"]
mod nested_layout;

fn native_scan(path: &std::path::Path) -> VortexRelationalPlan {
    VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: DatasetUri::new(path.display().to_string()).unwrap(),
        projection: ProjectionRequest::All,
        predicate: None,
    })
}

fn native_rows(prepared: PreparedVortexRelational, batches: usize, rows: usize) -> Vec<Value> {
    // Native collection can hand out smaller validation pages within an
    // 8,192-row source batch. A JSON-only scan can hide that boundary.
    let pool = prepared.session.shared_memory_pool();
    let mut sink = crate::local_primitives::collect::JsonRows::new(&pool, 1 << 20, true).unwrap();
    let execution = prepared
        .for_each_batch(&CancellationToken::default(), |array, context| {
            sink.append_native(&array, context)
        })
        .unwrap();
    let cert = &execution.native_io_certificate;
    assert!(cert.is_certified());
    assert!(!cert.fallback_attempted);
    let proof = &cert.source_pushdown_report.proof_basis;
    for expected in [
        format!("streaming_ordering_prefix_batches={batches}"),
        format!("streaming_ordering_prefix_rows_validated={rows}"),
    ] {
        assert!(
            proof.split([' ', ';']).any(|part| part == expected),
            "missing expected counter {expected}"
        );
    }
    let result = sink.finish().unwrap();
    let actual = result
        .value()
        .lines()
        .map(|row| serde_json::from_str::<Value>(row).unwrap())
        .collect::<Vec<_>>();
    drop((execution, result, prepared));
    assert_eq!(pool.snapshot().reserved_bytes, 0);
    actual
}

#[test]
fn parallel_prefix_operates_on_ipc_and_native_vortex_with_one_ordering_contract() {
    use super::super::track_a_tests::with_parallelism;
    let input = Indexed::new();
    let output = Indexed::new();
    let path = output.0.join("ranges.vortex");
    let rows = 32_771_i64;
    let score = |i: i64| (i % 113 != 0).then_some(i % 23);
    let batches = (0..rows)
        .step_by(4096)
        .map(|start| {
            let range = start..(start + 4096).min(rows);
            RecordBatch::try_from_iter(vec![
                (
                    "id",
                    Arc::new(Int64Array::from_iter_values(range.clone())) as arrow_array::ArrayRef,
                ),
                ("score", Arc::new(Int64Array::from_iter(range.map(score)))),
            ])
            .unwrap()
        })
        .collect::<Vec<_>>();
    input.write("source.arrow", &batches, None);
    input
        .with_policy(with_parallelism(1, 256 << 20), |scan| scan)
        .write(&path, Format::Vortex, false)
        .unwrap();
    let plan = |scan| {
        limit(
            sorted(
                scan,
                vec![
                    key("score", true, NullOrder::Last),
                    key("id", true, NullOrder::Last),
                ],
            ),
            7,
            103,
        )
    };
    let mut order = (0..rows).collect::<Vec<_>>();
    order.sort_by_key(|&i| (std::cmp::Reverse(score(i)), -i));
    let expected = order[7..110]
        .iter()
        .map(|&i| json!({"id": i, "score":score(i)}))
        .collect::<Vec<_>>();
    for lanes in [1, 4] {
        let policy = with_parallelism(lanes, 256 << 20);
        let session =
            crate::resident_session::ResidentVortexSession::for_external_cpu_pool(256 << 20, lanes)
                .unwrap();
        let resident =
            crate::resident_session::ResidentVortexSession::for_provider(256 << 20, lanes).unwrap();
        let workers = shardloom_exec::compute_pool::bounded_cpu_parallelism(lanes) as u64;
        for (prepared, operators) in [
            (input.with_policy(policy, plan), workers),
            (
                prepare_relational(&plan(native_scan(&path)), policy).unwrap(),
                workers,
            ),
            (
                crate::local_primitives::prepared_relational::prepare_relational_in_session(
                    &plan(native_scan(&path)),
                    policy,
                    &resident,
                )
                .unwrap(),
                1,
            ),
            (
                crate::local_primitives::prepared_relational::prepare_relational_in_session(
                    &plan(native_scan(&path)),
                    policy,
                    &session,
                )
                .unwrap(),
                workers,
            ),
        ] {
            let memory = prepared.session.shared_memory_pool();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), expected);
            let cert = &result.execution.native_io_certificate;
            assert!(cert.is_certified() && !cert.fallback_attempted);
            assert_eq!(result.execution.operator_workers, operators);
            assert_eq!(result.execution.source_workers, workers);
            drop((prepared, result));
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn direct_vortex_top_k_preserves_rich_values_across_import_boundaries() {
    let input = Indexed::new();
    let output = Indexed::new();
    let path = output.0.join("rank.vortex");
    let batches = (0..4).map(|i| batch(i * 2048, 2048)).collect::<Vec<_>>();
    input.write("source.arrow", &batches, None);
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
    input
        .with_policy(policy, |scan| scan)
        .write(&path, Format::Vortex, false)
        .unwrap();
    let plan = limit(
        sorted(
            native_scan(&path),
            vec![
                key("key", true, NullOrder::Last),
                key("tie", true, NullOrder::Last),
            ],
        ),
        3,
        31,
    );
    let prepared = prepare_relational(&plan, policy).unwrap();
    #[cfg(debug_assertions)]
    let work = crate::local_primitives::native_relational_observation::Session::start();
    let actual = native_rows(prepared, 1, 8192);
    #[cfg(debug_assertions)]
    let counts = work.finish();
    assert_eq!(
        actual,
        reference((0..8192).collect(), true, NullOrder::Last, 3, 31)
    );
    #[cfg(debug_assertions)]
    {
        assert_eq!(counts.sort_streaming_prefix_rows_validated, 8192);
        assert_eq!(counts.sort_numeric_prefixes, 1);
        assert_eq!(counts.sort_streaming_prefix_rows_copied, 34);
        assert_eq!(counts.decimal_width_proved_rows, 8192);
        assert_eq!(counts.payload_validation_scalar_calls, 0);
        assert!(counts.payload_validation_nested_proved_rows >= 8192);
        assert!(
            counts.decimal_provider_calls <= 4 + counts.sort_streaming_prefix_rows_copied,
            "reassembled {} decimal rows in {} calls, {} winners",
            counts.decimal_provider_rows,
            counts.decimal_provider_calls,
            counts.sort_streaming_prefix_rows_copied
        );
    }
}

#[test]
fn direct_vortex_top_k_uses_exact_null_facts_and_rejects_a_late_missing_key() {
    use crate::local_primitives::file_pruning::proves_no_nulls;
    let input = Indexed::new();
    let output = Indexed::new();
    let path = output.0.join("nullable-order.vortex");
    let rows = 8192 + 19_i64;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("rank", DataType::Int64, true),
            Field::new("tie", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values((0..rows).map(|id| id % 3))),
            Arc::new(Int64Array::from_iter(
                (0..rows).map(|id| (id != rows - 1).then_some(id)),
            )),
        ],
    )
    .unwrap();
    input.write("nullable.arrow", &[batch], None);
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
    input
        .with_policy(policy, |scan| scan)
        .write(&path, Format::Vortex, false)
        .unwrap();
    let plan = |nulls| {
        let mut rank = key("rank", false, NullOrder::Last);
        rank.nulls = None;
        let mut tie = key("tie", false, NullOrder::Last);
        tie.nulls = nulls;
        limit(sorted(native_scan(&path), vec![rank, tie]), 1, 2)
    };
    let prepared = prepare_relational(&plan(Some(NullOrder::First)), policy).unwrap();
    let dtype = vortex::array::dtype::DType::Primitive(
        vortex::array::dtype::PType::I64,
        vortex::array::dtype::Nullability::Nullable,
    );
    let file = prepared.sources[0].file();
    assert!(proves_no_nulls(file, "rank", &dtype));
    assert!(!proves_no_nulls(file, "tie", &dtype));
    assert!(!proves_no_nulls(file, "rank", &dtype.as_nonnullable()));
    assert!(!proves_no_nulls(file, "absent", &dtype));
    assert_eq!(
        native_rows(prepared, 2, usize::try_from(rows).unwrap()),
        vec![json!({"rank": 0, "tie": 3}), json!({"rank": 0, "tie": 6})]
    );
    let prepared = prepare_relational(&plan(None), policy).unwrap();
    let pool = prepared.session.shared_memory_pool();
    let error = prepared
        .for_each_batch(&CancellationToken::default(), |_, _| {
            panic!("missing key policy must fail before delivery")
        })
        .err()
        .expect("late NULL in the losing secondary key")
        .to_string();
    assert!(error.contains("NULLS FIRST"), "{error}");
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn direct_vortex_top_k_rejects_a_non_finite_loser_before_delivering_any_winner() {
    use vortex::array::{
        IntoArray as _,
        arrays::{PrimitiveArray, StructArray},
        dtype::FieldNames,
        validity::Validity,
    };
    let output = Indexed::new();
    let path = output.0.join("late-invalid.vortex");
    let count = 8192 + 17;
    let ids = PrimitiveArray::from_iter(0..i64::try_from(count).unwrap()).into_array();
    let mut values = vec![1.0_f64; count];
    values[count - 1] = f64::NAN;
    let array = StructArray::try_new(
        FieldNames::from(["id", "value"]),
        [ids, PrimitiveArray::from_iter(values).into_array()],
        count,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    crate::local_primitives::tests::write_array(&path, &array).unwrap();
    let plan = limit(
        sorted(native_scan(&path), vec![key("id", false, NullOrder::Last)]),
        0,
        31,
    );
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
    let prepared = prepare_relational(&plan, policy).unwrap();
    let pool = prepared.session.shared_memory_pool();
    let error = prepared
        .for_each_batch(&CancellationToken::default(), |_, _| {
            panic!("discarded invalid payload reached output")
        })
        .err()
        .expect("late NaN in a losing row")
        .to_string();
    assert!(error.contains("finite"), "{error}");
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

fn ranked_batch(start: i64, count: usize) -> RecordBatch {
    let ids = start..start + i64::try_from(count).unwrap();
    let mut items = ListBuilder::new(Int64Builder::new());
    for id in ids.clone() {
        if id % 5 == 0 {
            items.append(false);
        } else {
            items.values().append_value(id);
            items.values().append_null();
            items.values().append_value(-id);
            items.append(true);
        }
    }
    let values: [(&str, arrow_array::ArrayRef); 8] = [
        ("id", Arc::new(Int64Array::from_iter_values(ids.clone()))),
        (
            "hidden",
            Arc::new(Int64Array::from_iter_values(
                ids.clone().map(|i| i % 37 - 18),
            )),
        ),
        (
            "amount",
            Arc::new(
                Decimal128Array::from_iter_values(ids.clone().map(|i| i128::from(i - 200) * 321))
                    .with_precision_and_scale(18, 2)
                    .unwrap(),
            ),
        ),
        (
            "category",
            Arc::new(StringArray::from_iter_values(
                ids.clone().map(|i| format!("group-{}-東京", i % 11)),
            )),
        ),
        (
            "flag",
            Arc::new(BooleanArray::from_iter(
                ids.clone().map(|i| (i % 3 != 0).then_some(i % 2 == 0)),
            )),
        ),
        ("items", Arc::new(items.finish())),
        (
            "instant",
            Arc::new(TimestampMicrosecondArray::from_iter_values(
                ids.clone().map(|i| (i - 200) * 1_000_000 - 1),
            )),
        ),
        ("unused", Arc::new(Int64Array::from_iter_values(ids))),
    ];
    RecordBatch::try_from_iter(values).unwrap()
}

#[test]
fn direct_vortex_top_k_validates_full_imports_with_hidden_keys_and_a_short_tail() {
    const ROWS: usize = 4 * 8192 + 37;
    let input = Indexed::new();
    let output = Indexed::new();
    let path = output.0.join("wide.vortex");
    let batches = (0..ROWS)
        .step_by(8192)
        .map(|start| ranked_batch(i64::try_from(start).unwrap(), (ROWS - start).min(8192)))
        .collect::<Vec<_>>();
    input.write("wide.arrow", &batches, None);
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 2).unwrap();
    input
        .with_policy(policy, |scan| scan)
        .write(&path, Format::Vortex, false)
        .unwrap();
    let plan = project(
        limit(
            sorted(
                native_scan(&path),
                vec![
                    key("hidden", true, NullOrder::Last),
                    key("id", true, NullOrder::Last),
                ],
            ),
            0,
            31,
        ),
        &["id", "amount", "category", "flag", "items", "instant"].map(|name| (name, name)),
    );
    let prepared = prepare_relational(&plan, policy).unwrap();
    #[cfg(debug_assertions)]
    let work = crate::local_primitives::native_relational_observation::Session::start();
    let actual = native_rows(prepared, batches.len(), ROWS);
    #[cfg(debug_assertions)]
    let counts = work.finish();
    let reference = (0..i64::try_from(ROWS).unwrap())
        .rev()
        .filter(|i| i % 37 == 36)
        .take(31)
        .map(|id| {
            json!({
                "id": id, "amount": format!("decimal128(18,2):{}", (id-200) * 321),
                "category": format!("group-{}-東京", id % 11),
                "flag": (id % 3 != 0).then_some(id % 2 == 0),
                "items": if id % 5 == 0 { json!(null) } else { json!([id,null,-id]) },
                "instant": (id - 200) * 1_000_000 - 1,
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, reference);
    #[cfg(debug_assertions)]
    {
        assert!(
            counts.decimal_provider_calls <= 16 + counts.sort_streaming_prefix_rows_copied,
            "calls={}, copied={}, rows={}",
            counts.decimal_provider_calls,
            counts.sort_streaming_prefix_rows_copied,
            counts.decimal_provider_rows
        );
        assert!(counts.sort_streaming_prefix_rows_copied <= 4 * 31 + 37);
        assert_eq!(counts.payload_validation_scalar_calls, 0);
    }
}

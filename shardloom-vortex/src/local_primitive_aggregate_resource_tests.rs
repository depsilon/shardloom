//! Ordinary aggregate execution must respect the CPU grant of its held source.

use super::*;
use crate::VortexAggregateOrderExpr;

fn fixture() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/local_primitive_struct_five.vortex")
}

fn request(aggregate: VortexSimpleAggregateRequest) -> VortexQueryPrimitiveRequest {
    VortexQueryPrimitiveRequest::simple_aggregate(
        DatasetUri::new(fixture().display().to_string()).unwrap(),
        aggregate,
    )
}

fn measure(function: &str, column: Option<&str>, alias: &str) -> VortexSimpleAggregateMeasure {
    VortexSimpleAggregateMeasure::new(
        function,
        column.map(|name| ColumnRef::new(name).unwrap()),
        alias.to_owned(),
    )
}

fn execute(
    request: &VortexQueryPrimitiveRequest,
    requested: usize,
) -> (LocalVortexAggregateScan, serde_json::Value) {
    let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(requested, 4).unwrap();
    policy.resource_envelope.memory_budget_bytes = 16 << 20;
    let scan = read_local_vortex_simple_aggregate_scan(
        request.source_uri.as_ref().unwrap(),
        &fixture(),
        request,
        policy,
    )
    .unwrap();
    let grant = requested.min(std::thread::available_parallelism().unwrap().get());
    assert_eq!(scan.scan.max_parallelism_requested, grant);
    assert_eq!(scan.scan.resource_envelope.max_parallelism, grant);
    assert_eq!(scan.scan.scan_concurrency_per_worker, grant);
    assert_eq!(
        scan.scan.resource_envelope.scan_concurrency_per_worker,
        grant
    );
    let report = simple_aggregate_report(request, &scan).unwrap();
    assert!(!report.has_errors());
    assert!(!report.fallback_execution_allowed);
    assert!(
        local_primitive_native_io_certificate(request, &report)
            .unwrap()
            .is_certified()
    );
    let payload = serde_json::from_str(&scan.result_summary).unwrap();
    (scan, payload)
}

#[test]
fn ordinary_aggregate_caps_source_scan_grant_without_changing_scalar_values() {
    let request = request(VortexSimpleAggregateRequest::new(vec![
        measure("count", None, "rows_alias"),
        measure("min", Some("metric"), "min_alias"),
        measure("max", Some("metric"), "max_alias"),
    ]));
    assert!(!aggregate_count_workers::request_may_be_admitted(
        &request,
        crate::VortexLocalPrimitiveResourceEnvelope::new(4, 1)
            .expect("explicit fixture allocation")
    ));
    let available = std::thread::available_parallelism().unwrap().get();
    for requested in [1, available + 2] {
        let (scan, payload) = execute(&request, requested);
        assert_eq!(scan.scan.pre_limit_result_row_count, 5);
        assert_eq!(
            payload["values"],
            serde_json::json!({"rows_alias":5,"min_alias":10,"max_alias":50})
        );
        assert!(payload.get("aggregate_workers_submitted_chunks").is_none());
    }
}

#[test]
fn ordinary_aggregate_source_cap_preserves_exact_distinct_worker_admission() {
    let request = request(
        VortexSimpleAggregateRequest::grouped(
            vec![ColumnRef::new("metric").unwrap()],
            vec![measure("count_distinct", Some("value"), "distinct_alias")],
        )
        .with_order_by(vec![VortexAggregateOrderExpr::new("distinct_alias", true)]),
    )
    .with_source_order_limit(2);
    assert!(aggregate_count_workers::request_may_be_admitted(
        &request,
        crate::VortexLocalPrimitiveResourceEnvelope::new(4, 1)
            .expect("explicit fixture allocation")
    ));
    let available = std::thread::available_parallelism().unwrap().get();
    for requested in [1, available + 2] {
        let (_, payload) = execute(&request, requested);
        assert_eq!(
            payload["values"],
            serde_json::json!([
                {"metric":10,"distinct_alias":1},
                {"metric":20,"distinct_alias":1},
            ])
        );
        assert_eq!(
            payload["aggregate_update_strategy"],
            "complete_integer_pair_partition_distinct"
        );
        assert_eq!(payload["aggregate_workers_provider_background_workers"], 0);
        assert!(
            payload["aggregate_workers_submitted_chunks"]
                .as_u64()
                .unwrap()
                > 0
        );
    }
}

#[cfg(debug_assertions)]
#[test]
fn scalar_transforms_borrow_the_first_accessors_through_finalization() {
    let request = request(VortexSimpleAggregateRequest::new(vec![
        measure("count", None, "rows"),
        measure("count_distinct", Some("metric"), "minutes").with_value_transform("extract_minute"),
    ]));
    let observed = native_relational_observation::Session::start();
    let (scan, payload) = execute(&request, 1);
    let counts = observed.finish();
    assert_eq!(
        payload["values"],
        serde_json::json!({"rows":5, "minutes":1})
    );
    assert!(scan.scan.arrays_read_count > 0);
    assert_eq!(counts.aggregate_input_rewrites, 1);
    assert_eq!(counts.projection_name_bindings, 1);
    assert_eq!(
        counts.aggregate_accessor_batches,
        scan.scan.arrays_read_count as u64
    );
}

#[cfg(debug_assertions)]
#[test]
fn repeated_files_bind_aggregate_fields_once_and_consume_each_chunk_once() {
    let mut request = request(VortexSimpleAggregateRequest::new(vec![
        measure("count", None, "rows"),
        measure("count_distinct", Some("metric"), "minutes").with_value_transform("extract_minute"),
    ]));
    request.predicate = Some(PredicateExpr::Compare {
        column: ColumnRef::new("value").unwrap(),
        op: ComparisonOp::Gt,
        value: StatValue::UInt64(2),
    });
    let sources = (0..3)
        .map(|_| LocalVortexPartitionSource {
            uri: request.source_uri.as_ref().unwrap().clone(),
            path: fixture(),
        })
        .collect::<Vec<_>>();
    let observed = native_relational_observation::Session::start();
    let scan = aggregate_partitions::read(
        sources.iter().map(partition_file::Input::from),
        &request,
        byte_policy(16 << 20),
        None,
        None,
    )
    .unwrap();
    let counts = observed.finish();
    let payload: serde_json::Value = serde_json::from_str(&scan.result_summary).unwrap();
    assert_eq!(
        payload["values"],
        serde_json::json!({"rows":9, "minutes":1})
    );
    assert_eq!(scan.scan.source_row_count, 15);
    assert_eq!(scan.scan.pre_limit_result_row_count, 9);
    assert!(scan.scan.filter_pushdown_applied);
    assert!(scan.scan.arrays_read_count >= 3);
    assert_eq!(
        (
            counts.aggregate_input_rewrites,
            counts.projection_name_bindings,
            counts.aggregate_accessor_batches
        ),
        (1, 1, scan.scan.arrays_read_count as u64)
    );
}

#[cfg(debug_assertions)]
#[test]
fn partitioned_aggregate_checks_out_the_held_generation_once_per_call() {
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;
    use vortex::array::VortexSessionExecute as _;

    let policy = byte_policy(16 << 20);
    let cancel = CancellationToken::default();
    let session = ResidentVortexSession::for_external_cpu_pool(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let source = session.prepare_file(fixture()).unwrap();
    let mut outcomes = Vec::new();
    for filtered in [false, true] {
        let mut declaration = request(VortexSimpleAggregateRequest::new(vec![measure(
            "count", None, "rows",
        )]));
        if filtered {
            declaration.predicate = Some(PredicateExpr::Compare {
                column: ColumnRef::new("value").unwrap(),
                op: ComparisonOp::Gt,
                value: StatValue::UInt64(2),
            });
        }
        let uris = vec![declaration.source_uri.clone().unwrap(); 3];
        let sources = vec![source.clone(); 3];
        // The ordinary declaration has no held inputs. Ensure this observation
        // sees the underlying open, independently of the preparation counter.
        let observation = native_relational_observation::Session::start();
        let raw = execution::execute_partitioned_in_session(
            &declaration,
            &uris,
            policy,
            &session,
            &cancel,
        )
        .unwrap();
        assert!(!raw.has_errors());
        assert_eq!(observation.finish().local_file_opens, 3);
        let op = partitioned_native::PartitionedNativeOperation::new(
            &declaration,
            policy,
            &uris,
            &sources,
            &cancel,
        )
        .unwrap();
        for _ in 0..2 {
            let observation = native_relational_observation::Session::start();
            let mut result = Vec::new();
            let execution = op
                .for_each_batch(&cancel, |batch, context| {
                    let mut ctx = context.native_session().create_execution_ctx();
                    let column = logical_field_from_native_array(&batch, "rows")?;
                    result.extend(row_export_values_from_vortex_array(
                        "rows", &column, &mut ctx,
                    )?);
                    Ok(())
                })
                .unwrap();
            let work = observation.finish();
            assert_eq!(result, [StatValue::UInt64(if filtered { 9 } else { 15 })]);
            assert_eq!(execution.report.arrays_read_count, raw.arrays_read_count);
            assert!(execution.native_io_certificate.is_certified());
            assert!(!execution.report.fallback_execution_allowed);
            outcomes.push((
                work.local_file_opens,
                work.file_view_checkouts,
                work.file_expression_bindings,
            ));
        }
    }
    assert_eq!(session.snapshot().prepared_source_opens, 1);
    drop(source);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    // An exact footer answer needs no scan view at all. Only the
    // filtered requests check one out, shared by all three occurrences.
    assert_eq!(outcomes, [(0, 0, 1), (0, 0, 1), (0, 1, 2), (0, 1, 2)]);
}

#[test]
fn partitioned_aggregate_rechecks_new_schemas_before_pruning_or_metadata_completion() {
    let primitive = fixture().with_file_name("metadata_footer_u64_20000.vortex");
    let sources = [fixture(), primitive, fixture()].map(|path| LocalVortexPartitionSource {
        uri: DatasetUri::new(path.display().to_string()).unwrap(),
        path,
    });
    let execute = |request: &VortexQueryPrimitiveRequest| {
        aggregate_partitions::read(
            sources.iter().map(partition_file::Input::from),
            request,
            byte_policy(32 << 20),
            None,
            None,
        )
    };
    // Only the struct has 'metric'. Even a footer result or a file-wide
    // exclusion must first validate each file against the request.
    let missing = request(VortexSimpleAggregateRequest::new(vec![measure(
        "min",
        Some("metric"),
        "minimum",
    )]));
    let error = execute(&missing).err().expect("second file lacks metric");
    assert_eq!(
        error.to_string(),
        ShardLoomError::missing_input_column("metric").to_string()
    );

    let mut filtered = request(VortexSimpleAggregateRequest::new(vec![
        measure("count", None, "rows"),
        measure("count", Some("value"), "seen"),
    ]));
    filtered.predicate = Some(PredicateExpr::Compare {
        column: ColumnRef::new("metric").unwrap(),
        op: ComparisonOp::Gt,
        value: StatValue::UInt64(1_000),
    });
    let error = execute(&filtered)
        .err()
        .expect("second file lacks filter column");
    assert!(error.to_string().contains("metric"), "{error}");

    // Both files have a non-null value. A primitive root and a struct field
    // require different provider expressions despite sharing the name.
    filtered.predicate = Some(PredicateExpr::IsNotNull {
        column: ColumnRef::new("value").unwrap(),
    });
    let scan = execute(&filtered).unwrap();
    let payload: serde_json::Value = serde_json::from_str(&scan.result_summary).unwrap();
    assert_eq!(
        payload["values"],
        serde_json::json!({"rows":20_010, "seen":20_010})
    );
    assert!(scan.scan.filter_pushdown_applied);
    assert_eq!(scan.scan.source_row_count, 20_010);
    assert_eq!(scan.scan.pre_limit_result_row_count, 20_010);
}

#[test]
fn ordinary_aggregate_restored_driver_count_matches_typed_and_json_evidence() {
    // Non-struct primitive roots decline parallel workers and restore provider lanes.
    let primitive_fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/metadata_footer_u64_20000.vortex");
    let request = VortexQueryPrimitiveRequest::simple_aggregate(
        DatasetUri::new(primitive_fixture.display().to_string()).unwrap(),
        VortexSimpleAggregateRequest::grouped(
            vec![ColumnRef::new("value").unwrap()],
            vec![measure("count", None, "count_alias")],
        )
        .with_order_by(vec![VortexAggregateOrderExpr::new("value", false)]),
    )
    .with_source_order_limit(5);
    assert!(aggregate_count_workers::request_may_be_admitted(
        &request,
        crate::VortexLocalPrimitiveResourceEnvelope::new(4, 1)
            .expect("explicit fixture allocation")
    ));
    let available = std::thread::available_parallelism().unwrap().get();
    for requested in [1, available + 2] {
        let mut policy =
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(requested, 4).unwrap();
        policy.resource_envelope.memory_budget_bytes = 16 << 20;
        let scan = read_local_vortex_simple_aggregate_scan(
            request.source_uri.as_ref().unwrap(),
            &primitive_fixture,
            &request,
            policy,
        )
        .unwrap();
        let grant = requested.min(available);
        assert_eq!(scan.scan.max_parallelism_requested, grant);
        let report = simple_aggregate_report(&request, &scan).unwrap();
        assert!(!report.has_errors());
        assert!(
            local_primitive_native_io_certificate(&request, &report)
                .unwrap()
                .is_certified()
        );
        let payload: serde_json::Value = serde_json::from_str(&scan.result_summary).unwrap();
        let drivers = grant - 1;
        assert_eq!(scan.restored_provider_background_workers, drivers);
        assert_eq!(payload["aggregate_provider_background_workers"], drivers);
        assert!(payload.get("aggregate_workers_submitted_chunks").is_none());
        let rows = payload["values"].as_array().unwrap();
        assert_eq!(rows.len(), 5);
    }
}

fn byte_policy(bytes: u64) -> VortexLocalPrimitiveExecutionPolicy {
    VortexLocalPrimitiveExecutionPolicy::from_resources(
        shardloom_core::ExecutionResources::from_bytes(
            bytes,
            1,
            shardloom_core::ExecutionResourceOrigin::ExecutionCall,
        )
        .unwrap(),
    )
    .unwrap()
}

#[test]
fn exact_byte_aggregate_policy_never_restores_a_large_candidate_floor() {
    let count = measure("count", None, "rows");
    let distinct = measure("count_distinct", Some("UserID"), "rows");
    let cases = [
        (vec!["URL"], count.clone(), "string_heavy_hitter_topk"),
        (
            vec!["SearchPhrase"],
            distinct,
            "string_count_distinct_heavy_hitter_topk",
        ),
        (
            vec!["SearchEngineID", "SearchPhrase"],
            count,
            "numeric_utf8_heavy_hitter_topk",
        ),
    ];
    for bytes in [
        1,
        127,
        128,
        1024,
        65_535,
        4 << 20,
        (8 << 20) - 1,
        8 << 20,
        4 << 30,
    ] {
        let policy = byte_policy(bytes);
        let items = usize::try_from(bytes / 128).unwrap();
        assert_eq!(policy.resource_envelope.group_state_soft_item_budget, items);
        for (keys, measure, family) in &cases {
            let aggregate = VortexSimpleAggregateRequest::grouped(
                keys.iter()
                    .map(|key| ColumnRef::new(*key).unwrap())
                    .collect(),
                vec![measure.clone()],
            )
            .with_order_by(vec![VortexAggregateOrderExpr::new("rows", true)]);
            let request = request(aggregate).with_source_order_limit(10);
            for writer in [false, true] {
                let (effective, report) = if writer {
                    policy.with_writer_sink_physical_policy_for_request(&request)
                } else {
                    policy.with_physical_policy_for_request(&request)
                };
                assert_eq!(report.route_family, *family);
                assert!(
                    effective
                        .resource_envelope
                        .string_topk_heavy_hitter_capacity
                        <= items
                );
                assert!(
                    effective
                        .resource_envelope
                        .numeric_utf8_topk_heavy_hitter_capacity
                        <= items
                );
                assert_eq!(report.selected_group_state_soft_item_budget, items);
                assert_eq!(effective.resource_envelope.memory_budget_bytes, bytes);
            }
        }
    }
}

#[test]
fn exact_byte_aggregate_caches_and_mirrors_keep_the_small_grant() {
    let aggregate = VortexSimpleAggregateRequest::grouped(
        vec![ColumnRef::new("value").unwrap()],
        vec![measure("count", None, "rows")],
    );
    let columns = vec!["value".to_owned()];
    for bytes in [128, 1024, 16_384, 1 << 20] {
        let envelope = byte_policy(bytes).resource_envelope;
        let states = GroupedAggregateStates::new_with_resource_envelope(
            &aggregate,
            Some(1),
            &columns,
            false,
            true,
            envelope,
            Some(&vortex::session::VortexSession::empty()),
        )
        .unwrap();
        let items = usize::try_from(bytes / 128).unwrap();
        assert!(states.transformed_dictionary_key_cache_cap() <= items);
        assert!(states.string_count_topk_exact_mirror_capacity() <= items);
        assert!(states.numeric_utf8_topk_exact_mirror_capacity() <= items);
        assert!(
            states
                .string_count_distinct_topk_first_pass_exact_set_entry_budget()
                .unwrap()
                <= bytes / 128 / 4
        );
    }
}

#[test]
fn exact_byte_grouped_aggregate_refuses_before_opening_or_allocating_state() {
    let missing = fixture().with_file_name("resource-admission-must-not-open.vortex");
    assert!(!missing.exists());
    let aggregate = VortexSimpleAggregateRequest::grouped(
        vec![ColumnRef::new("value").unwrap()],
        vec![measure("count", None, "rows")],
    );
    let request = VortexQueryPrimitiveRequest::simple_aggregate(
        DatasetUri::new(missing.display().to_string()).unwrap(),
        aggregate.clone(),
    );
    let columns = vec!["value".to_owned()];
    for bytes in [1, 127] {
        let policy = byte_policy(bytes);
        let ordinary = read_local_vortex_simple_aggregate_scan(
            request.source_uri.as_ref().unwrap(),
            &missing,
            &request,
            policy,
        )
        .err()
        .expect("insufficient state grant");
        let prepared = prepared_aggregate::prepare_aggregate(&request, policy)
            .err()
            .expect("insufficient prepared state grant");
        let state = GroupedAggregateStates::new_with_resource_envelope(
            &aggregate,
            Some(1),
            &columns,
            false,
            true,
            policy.resource_envelope,
            Some(&vortex::session::VortexSession::empty()),
        )
        .err()
        .expect("insufficient direct state grant");
        for error in [ordinary, prepared, state] {
            assert!(
                error
                    .to_string()
                    .contains("grouped aggregate state admission requires at least 128 bytes"),
                "{error}"
            );
            assert!(error.to_string().contains(&format!("memory_bytes={bytes}")));
            assert!(!error.to_diagnostic().fallback.attempted);
        }
    }
}

#[test]
fn exact_byte_grouped_aggregate_preserves_every_value_with_an_admitted_grant() {
    let request = request(
        VortexSimpleAggregateRequest::grouped(
            vec![ColumnRef::new("value").unwrap()],
            vec![measure("count", None, "rows")],
        )
        .with_order_by(vec![VortexAggregateOrderExpr::new("value", false)]),
    );
    let policy = byte_policy(2 << 20);
    let scan = read_local_vortex_simple_aggregate_scan(
        request.source_uri.as_ref().unwrap(),
        &fixture(),
        &request,
        policy,
    )
    .unwrap();
    assert_eq!(
        scan.scan.resource_envelope.group_state_soft_item_budget,
        16_384
    );
    let payload: serde_json::Value = serde_json::from_str(&scan.result_summary).unwrap();
    assert_eq!(
        payload["values"],
        serde_json::json!([
            {"value":1,"rows":1},{"value":2,"rows":1},{"value":3,"rows":1},
            {"value":4,"rows":1},{"value":5,"rows":1},
        ])
    );
}

#[test]
fn aggregate_runtime_owner_preserves_nonaggregate_preparation() {
    let missing = fixture().with_file_name("shared-runtime-must-not-inspect.vortex");
    assert!(!missing.exists());
    let uri = DatasetUri::new(missing.display().to_string()).unwrap();
    for request in [
        VortexQueryPrimitiveRequest::count_all(uri.clone()),
        VortexQueryPrimitiveRequest::project(uri, ProjectionRequest::all()),
    ] {
        let session = prepared_aggregate::aggregate_session(&request, byte_policy(1 << 20))
            .expect("shared runtime setup must not require an aggregate payload");
        assert_eq!(session.snapshot().prepared_source_opens, 0);
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
}

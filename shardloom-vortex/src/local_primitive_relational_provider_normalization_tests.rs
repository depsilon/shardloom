use super::*;

#[test]
fn shared_provider_scalar_files_compose_count_before_order_filter_and_range() {
    let fixture = Fixture::new(PrimitiveArray::from_iter([1_u64, 2, 3]).into_array(), 2);
    for (input, rows) in [
        (fixture.scan(), 3),
        (union(fixture.scan(), fixture.scan()), 6),
    ] {
        let count = aggregate(input, &[], vec![measure("count", None, "n")]);
        let expected = vec![serde_json::json!({"n":rows})];
        for (plan, expected) in [
            (sort(count.clone(), "n"), expected.clone()),
            (
                filter(count.clone(), "n", ComparisonOp::Gt, ScalarValue::UInt64(1)),
                expected,
            ),
            (range(count, 1, 1), Vec::new()),
        ] {
            let prepared = prepare_relational(&plan, policy()).unwrap();
            let collected = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&collected), expected);
            assert!(
                !collected
                    .execution
                    .native_io_certificate
                    .side_effects
                    .data_read
            );
        }
    }
}

#[test]
fn shared_provider_partitioned_footers_preserve_repeated_inputs_and_aliases() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/local_primitive_struct_five.vortex");
    let scan = VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: DatasetUri::new(path.display().to_string()).unwrap(),
        projection: shardloom_plan::ProjectionRequest::All,
        predicate: None,
    });
    let repeated = union(scan.clone(), union(scan.clone(), scan));
    for (measures, kind, expected) in [
        (
            vec![measure("count", None, "n")],
            VortexQueryPrimitiveKind::CountAll,
            serde_json::json!({"n":15}),
        ),
        (
            vec![
                measure("sum", Some("metric"), "total"),
                measure("count", None, "n"),
            ],
            VortexQueryPrimitiveKind::SimpleAggregate,
            serde_json::json!({"total":450.0,"n":15}),
        ),
    ] {
        let plan = aggregate(repeated.clone(), &[], measures);
        assert_provider_matches_general(&plan, kind);
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let collected = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&collected), [expected]);
        let executed = &collected.execution;
        let certificate = &executed.native_io_certificate;
        assert!(certificate.is_certified());
        assert!(!certificate.side_effects.data_read);
        // Only the requested JSON sink materializes the aggregate result. No
        // source column or intermediate row needs to be read or decoded.
        assert!(certificate.side_effects.data_decoded);
        let sink = certificate.materialization_boundaries.last().unwrap();
        assert_eq!(sink.boundary_id, "resident_collect_json_sink");
        assert_eq!(sink.rows_materialized, 1);
        assert_eq!(certificate.file_scans.sources.len(), 1);
        assert_eq!(
            certificate
                .file_scans
                .contracts
                .iter()
                .map(|s| s.invocations)
                .sum::<u64>(),
            3
        );
        assert!(
            certificate
                .file_scans
                .contracts
                .iter()
                .all(|s| s.provider_scan_invocations == Some(0) && s.delivered_rows == 0)
        );
        let report = executed.primitive_execution.as_ref().unwrap();
        assert!(!report.data_read);
        assert!(!report.data_decoded);
        assert!(!report.upstream_scan_called);
        assert_eq!(report.rows_scanned, 15);
        assert_eq!(report.arrays_read_count, 0);
        assert_eq!(executed.runtime.prepared_source_opens, 1);
        assert_eq!(executed.runtime.completed_executions, 1);
    }
}

#[test]
fn shared_provider_partitioned_sort_uses_one_bound_prefix_across_repeated_inputs() {
    use shardloom_core::native_file_scan::NativeFileScanRoute as Route;
    let left = fixture();
    let scans = union(left.scan(), union(left.scan(), left.scan()));
    let plan = range(sort(scans, "entity"), 7, 2);
    assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SortRows);
    let prepared = prepare_relational(&plan, policy()).unwrap();
    #[cfg(debug_assertions)]
    let seen = crate::local_primitives::native_relational_observation::Session::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    #[cfg(debug_assertions)]
    {
        let counts = seen.finish();
        assert_eq!(
            (
                counts.local_file_opens,
                counts.file_view_checkouts,
                counts.file_expression_bindings
            ),
            (0, 1, 2)
        );
    }
    let ids: Vec<_> = json_rows(&result)
        .iter()
        .map(|row| row["amount"].as_u64().unwrap())
        .collect();
    assert_eq!(ids, [8, 11, 8, 11, 9, 9, 9]);
    let proof = &result.execution.native_io_certificate;
    assert!(proof.is_certified());
    let totals = |route| {
        proof
            .file_scans
            .contracts
            .iter()
            .filter(|scan| scan.route == route)
            .fold((0_u64, 0_u64), |(calls, rows), scan| {
                (calls + scan.invocations, rows + scan.delivered_rows)
            })
    };
    assert_eq!(totals(Route::Sort), (3, 15));
    assert_eq!(totals(Route::SortPayload), (1, 3));
}

#[test]
fn shared_provider_partitioned_sort_preserves_both_files_and_hidden_filter_order() {
    let left = fixture();
    let right = Fixture::new(keyed(&[Some(1), None, Some(2)], &[21, 22, 23]), 1);
    let input = union(left.scan(), right.scan());
    let filtered = filter(input, "amount", ComparisonOp::Gt, ScalarValue::UInt64(8));
    let ordered = range(sort(filtered, "entity"), 4, 1);
    let plan = project(ordered, vec![("kept", column("amount"))]);
    let prepared = prepare_relational(&plan, policy()).unwrap();
    #[cfg(debug_assertions)]
    let seen = crate::local_primitives::native_relational_observation::Session::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    #[cfg(debug_assertions)]
    assert_eq!(seen.finish().file_expression_bindings, 3);
    let actual = json_rows(&result);
    let expected = [22, 9, 21, 10].map(|id| serde_json::json!({"kept":id}));
    assert_eq!(actual, expected);
    assert_eq!(result.execution.runtime.prepared_source_opens, 2);
    assert!(prepared.root_has_file_kernel());
    let report = result.execution.primitive_execution.as_ref().unwrap();
    assert_eq!(report.primitive_kind, VortexQueryPrimitiveKind::SortRows);
    assert!(report.filter_pushdown_applied);
    assert!(!report.fallback_execution_allowed);
    drop(result);
    right.replace();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
}

#[test]
fn shared_provider_partitioned_sort_keeps_branch_work_in_the_typed_plan() {
    let left = fixture();
    for branch in [
        range(left.scan(), 2, 1),
        filter(
            left.scan(),
            "entity",
            ComparisonOp::Eq,
            ScalarValue::UInt64(2),
        ),
    ] {
        let plan = range(sort(union(left.scan(), branch), "amount"), 7, 0);
        let mut prepared = prepare_relational(&plan, policy()).unwrap();
        assert!(!prepared.root_has_file_kernel());
        let actual = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&actual).len(), 7);
        prepared.remove_file_kernels_for_reference().unwrap();
        let expected = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&actual), json_rows(&expected));
    }
}

#[test]
fn shared_provider_partitioned_aggregate_without_complete_proof_reads_values() {
    let fixture = fixture();
    let plan = aggregate(
        union(fixture.scan(), fixture.scan()),
        &[],
        vec![
            measure("sum", Some("amount"), "total"),
            measure("count", None, "n"),
        ],
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SimpleAggregate);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        [serde_json::json!({"total":90.0,"n":10})]
    );
    assert!(
        result
            .execution
            .native_io_certificate
            .side_effects
            .data_read
    );
}

#[test]
fn shared_provider_partitioned_count_does_not_hide_branch_work_or_duplicates() {
    let fixture = fixture();
    let filtered = filter(
        fixture.scan(),
        "entity",
        ComparisonOp::Eq,
        ScalarValue::UInt64(2),
    );
    for (input, count) in [
        (union(fixture.scan(), filtered.clone()), 7),
        (union(filtered, fixture.scan()), 7),
        (
            VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
                left: fixture.scan(),
                right: fixture.scan(),
                kind: SetKind::UnionDistinct,
            })),
            5,
        ),
        (union(fixture.scan(), range(fixture.scan(), 2, 1)), 7),
    ] {
        let plan = aggregate(input, &[], vec![measure("count", None, "n")]);
        let prepared = prepare_relational(&plan, policy()).unwrap();
        assert!(!prepared.is_file_metadata_count());
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), [serde_json::json!({"n":count})]);
        assert!(
            result
                .execution
                .native_io_certificate
                .side_effects
                .data_read
        );
    }
}

#[test]
fn shared_provider_partitioned_count_validates_every_file_after_consumption() {
    let first = fixture();
    let last = Fixture::new(keyed(&[Some(1), None], &[13, 17]), 1);
    let plan = aggregate(
        union(first.scan(), last.scan()),
        &[],
        vec![measure("count", None, "rows")],
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    assert!(prepared.is_file_metadata_count());
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    let token = CancellationToken::default();
    assert!(
        prepared
            .for_each_batch(&token, |batch, _| {
                assert_eq!(batch.len(), 1);
                token.cancel();
                Ok(())
            })
            .is_err()
    );
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
    let mut seen = false;
    let result = prepared.for_each_batch(&CancellationToken::default(), |_, _| {
        seen = true;
        last.replace();
        Ok(())
    });
    assert!(seen);
    assert!(result.is_err());
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
}

#[test]
fn constant_group_uses_required_columns_and_preserves_declared_key_order() {
    let fixture = fixture();
    for renamed in [false, true] {
        let key = if renamed { "paid" } else { "amount" };
        let plan = range(
            sort(
                aggregate(
                    project(
                        fixture.scan(),
                        vec![
                            ("constant", literal(ScalarValue::Int64(1))),
                            (key, column("amount")),
                        ],
                    ),
                    &["constant", key],
                    vec![measure("count", None, "rows")],
                ),
                key,
            ),
            3,
            0,
        );
        assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SimpleAggregate);
        let result = prepare_relational(&plan, policy())
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let report = result.execution.primitive_execution.as_ref().unwrap();
        assert_eq!(
            report.scan_columns.as_ref().unwrap().projection_columns,
            ["amount"],
            "constant keys must not read an unrelated source column"
        );
        assert_eq!(report.projected_columns, ["constant", key, "rows"]);
    }
}

#[test]
fn count_provider_reports_exact_footer_proof_without_column_inventory() {
    let fixture = fixture();
    let plan = aggregate(fixture.scan(), &[], vec![measure("count", None, "rows")]);
    assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::CountAll);
    let result = prepare_relational(&plan, policy())
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let report = result.execution.primitive_execution.as_ref().unwrap();
    assert_eq!(report.embedded_layout.footer_row_count, 5);
    assert!(report.embedded_layout.metadata_persisted_in_artifact);
    assert_eq!(
        report.embedded_layout.per_column_metadata_contract,
        "not_required_for_exact_footer_count"
    );
    assert_eq!(report.embedded_layout.layout_inventory_nodes_inspected, 0);
    let scan = report.scan_columns.as_ref().unwrap();
    assert!(scan.metadata_completed);
    assert_eq!(scan.projection_columns, [] as [String; 0]);
    assert_eq!(scan.predicate_columns, [] as [String; 0]);
    assert_eq!(report.arrays_read_count, 0);
    assert!(!report.data_read);
    assert!(result.execution.native_io_certificate.is_certified());
}

#[test]
fn count_provider_cannot_drop_an_offset_that_suppresses_the_only_row() {
    let fixture = fixture();
    for (offset, expected) in [(0, vec![serde_json::json!({"rows": 5})]), (1, vec![])] {
        let plan = range(
            aggregate(fixture.scan(), &[], vec![measure("count", None, "rows")]),
            1,
            offset,
        );
        let prepared = prepare_relational(&plan, policy()).unwrap();
        assert_eq!(prepared.is_file_metadata_count(), offset == 0);
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
    }
}

#[test]
fn projection_provider_preserves_aliases_nulls_filter_order_and_limit() {
    let fixture = fixture();
    let plans = [
        project(
            fixture.scan(),
            vec![("alias", column("entity")), ("same", column("entity"))],
        ),
        range(
            project(
                filter(
                    fixture.scan(),
                    "entity",
                    ComparisonOp::Eq,
                    ScalarValue::UInt64(2),
                ),
                vec![("paid", column("amount")), ("key", column("entity"))],
            ),
            1,
            0,
        ),
        filter(
            fixture.scan(),
            "entity",
            ComparisonOp::Eq,
            ScalarValue::UInt64(55),
        ),
    ];
    for plan in plans {
        let prepared = prepare_relational(&plan, policy()).unwrap();
        assert!(prepared.root_has_file_kernel());
        let mut general = prepare_relational(&plan, policy()).unwrap();
        general.remove_file_kernels_for_reference().unwrap();
        #[cfg(debug_assertions)]
        let observed = crate::local_primitives::native_relational_observation::Session::start();
        let expected = general
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        #[cfg(debug_assertions)]
        assert_eq!(observed.finish().file_expression_bindings, 0);
        let baseline = prepared.snapshot().reserved_without_source_segment_cache();
        for completed in 1..=2 {
            let actual = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            #[cfg(feature = "native-plan-observation")]
            {
                let shapes = |proof: &str| {
                    let extract = |key: &str| {
                        proof
                            .split_whitespace()
                            .find_map(|field| field.strip_prefix(key))
                            .unwrap()
                            .to_owned()
                    };
                    (
                        extract("native_bound_shape_v1="),
                        extract("native_physical_shape_v1="),
                    )
                };
                let (bound, selected) = shapes(
                    &actual
                        .execution
                        .native_io_certificate
                        .source_pushdown_report
                        .proof_basis,
                );
                let (reference, ordinary) = shapes(
                    &expected
                        .execution
                        .native_io_certificate
                        .source_pushdown_report
                        .proof_basis,
                );
                assert_eq!(bound, reference);
                assert_eq!(selected, "file_projection");
                assert_ne!(selected, ordinary);
            }
            assert_eq!(json_rows(&actual), json_rows(&expected));
            assert_eq!(
                actual.result_schema_json.value(),
                expected.result_schema_json.value()
            );
            assert!(actual.execution.primitive_execution.is_none());
            assert!(actual.execution.native_io_certificate.is_certified());
            assert_eq!(actual.execution.runtime.prepared_source_opens, 1);
            assert_eq!(actual.execution.runtime.completed_executions, completed);
            drop(actual);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
        }
    }
}

#[cfg(all(debug_assertions, unix))]
#[test]
fn projection_provider_forwards_exact_records_and_maps_aliases_once_per_batch() {
    use crate::local_primitives::native_relational_observation::Session;

    let fixture = fixture();
    for (plan, identity) in [
        (fixture.scan(), true),
        (
            project(
                fixture.scan(),
                vec![("alias", column("entity")), ("same", column("entity"))],
            ),
            false,
        ),
    ] {
        let prepared = prepare_relational(&plan, policy()).unwrap();
        assert!(prepared.root_has_file_kernel());
        let baseline = prepared.snapshot().reserved_without_source_segment_cache();
        let observations = Session::start();
        let mut delivered = 0;
        let mut rows = 0;
        prepared
            .for_each_batch(&CancellationToken::default(), |batch, _| {
                let fields = batch.dtype().as_struct_fields_opt().unwrap();
                let names = fields
                    .names()
                    .iter()
                    .map(AsRef::as_ref)
                    .collect::<Vec<&str>>();
                assert_eq!(
                    names,
                    if identity {
                        ["entity", "amount"]
                    } else {
                        ["alias", "same"]
                    }
                );
                delivered += 1;
                rows += batch.len();
                Ok(())
            })
            .unwrap();
        let work = observations.finish();
        assert_eq!(rows, 5);
        assert_eq!(
            (
                work.provider_records_forwarded,
                work.provider_records_mapped
            ),
            if identity {
                (delivered, 0)
            } else {
                (0, delivered)
            }
        );
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
}

#[test]
fn projection_provider_preserves_match_access_after_computed_selection() {
    use crate::local_primitives::{
        logical_field_from_native_array, native_local_selection::LocalSelection,
        native_relational_matches::Source,
    };
    use vortex::array::arrays::VarBinViewArray;

    let rows = 255;
    let source = Fixture::new(
        StructArray::from_fields(&[
            ("k", PrimitiveArray::from_iter(0..255_i64).into_array()),
            (
                "s",
                VarBinViewArray::from_iter_str((0..rows).map(|_| "hidden")).into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        rows,
    );
    let prepared = prepare_relational(&source.scan(), policy()).unwrap();
    assert!(prepared.root_has_file_kernel());
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    let mut seen = 0;
    prepared
        .for_each_batch(&CancellationToken::default(), |batch, context| {
            let fields = ["k", "s"].map(|name| {
                (
                    name.to_owned(),
                    logical_field_from_native_array(&batch, name)
                        .unwrap()
                        .dtype()
                        .clone(),
                )
            });
            let selection =
                LocalSelection::from_predicate(batch.len(), context, |row| Ok(row % 3 == 1))?;
            selection.for_each_batch(&batch, &fields, 128, context, &mut |projected| {
                let fact =
                    Source::try_new(&fields, &std::iter::once(&projected), context, |_| false)?;
                assert!(
                    fact.is_some(),
                    "selected fields must remain usable by the join, got {:?}",
                    projected
                        .depth_first_traversal()
                        .map(|node| node.encoding_id().to_string())
                        .collect::<Vec<_>>()
                );
                seen += projected.len();
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(seen, 85);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
}

#[test]
fn projection_provider_respects_bounded_delivery_and_terminal_consumer_failure() {
    let fixture = fixture();
    let prepared = prepare_relational(&fixture.scan(), policy()).unwrap();
    assert!(prepared.root_has_file_kernel());
    let mut rows = 0;
    prepared
        .for_each_json_batch(&CancellationToken::default(), 1, 4096, |batch| {
            assert!(batch.rows <= 1);
            rows += batch.rows;
            Ok(())
        })
        .unwrap();
    assert_eq!(rows, 5);
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    let token = CancellationToken::default();
    let error = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Err(failed("projection consumer rejected the result"))
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("projection consumer rejected"));
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
    assert_eq!(prepared.snapshot().completed_executions, 1);
    let completed = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&completed).len(), 5);
}

#[test]
fn projection_provider_does_not_move_filter_across_range_or_skip_computation() {
    let fixture = fixture();
    let range_then_filter = filter(
        range(fixture.scan(), 1, 0),
        "entity",
        ComparisonOp::Eq,
        ScalarValue::UInt64(1),
    );
    let computed = project(
        project(
            fixture.scan(),
            vec![("unused", subtract("amount", 1)), ("key", column("entity"))],
        ),
        vec![("key", column("key"))],
    );
    for plan in [range_then_filter, computed, range(fixture.scan(), 1, 1)] {
        for equivalent in [plan.clone(), plan.compact_streaming()] {
            assert!(
                !prepare_relational(&equivalent, policy())
                    .unwrap()
                    .root_has_file_kernel()
            );
        }
    }
}

#[test]
fn provider_admission_uses_its_own_capacity_and_releases_it_on_drop() {
    let fixture = fixture();
    let plan = aggregate(fixture.scan(), &[], vec![measure("count", None, "rows")]);
    let mut prepared = prepare_relational(&plan, policy()).unwrap();
    prepared.remove_file_kernels_for_reference().unwrap();
    let memory = prepared.session.memory();
    let baseline = memory.snapshot().reserved_bytes;
    let available = 128 * 1024;
    let PreparedVortexRelational {
        binding_metadata: bound_metadata,
        ..
    } = &prepared;
    assert!(bound_metadata.bytes() * 4 > available / 2);
    let pressure = memory
        .reserve(memory.snapshot().limit_bytes - baseline - available)
        .unwrap();
    let pressured = memory.snapshot().reserved_bytes;
    let PreparedRoot::Bound(root) = &prepared.root else {
        panic!("expected bound root");
    };
    let provider = provider::prepare(
        root,
        &prepared.sources,
        policy(),
        memory,
        shardloom_core::FloatPolicy::Strict,
        None,
        native_pipeline::FileKernels::Equivalent(None),
    )
    .unwrap();
    assert!(
        provider.provider.is_some(),
        "the concrete provider fits the available credit"
    );
    assert!(memory.snapshot().reserved_bytes > pressured);
    drop(provider);
    assert_eq!(memory.snapshot().reserved_bytes, pressured);
    let remaining = memory.reserve(available - 1).unwrap();
    assert!(
        provider::prepare(
            root,
            &prepared.sources,
            policy(),
            memory,
            shardloom_core::FloatPolicy::Strict,
            None,
            native_pipeline::FileKernels::Equivalent(None),
        )
        .unwrap()
        .provider
        .is_none()
    );
    drop(remaining);
    drop(pressure);
    assert_eq!(memory.snapshot().reserved_bytes, baseline);
}

#[test]
fn grouped_count_provider_survives_alias_projection_before_filter_sort_and_range() {
    let fixture = fixture();
    let grouped = aggregate(
        fixture.scan(),
        &["entity"],
        vec![measure("count", None, "rows")],
    );
    let renamed = project(
        grouped,
        vec![("key", column("entity")), ("total", column("rows"))],
    );
    let plan = range(
        sort(
            filter(renamed, "total", ComparisonOp::Gt, ScalarValue::UInt64(1)),
            "key",
        ),
        2,
        0,
    );

    assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SimpleAggregate);
    let result = prepare_relational(&plan, policy())
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let report = result.execution.primitive_execution.as_ref().unwrap();
    let columns = report.scan_columns.as_ref().unwrap();
    assert_eq!(columns.projection_columns, ["entity"]);
    assert_eq!(columns.predicate_columns, [] as [String; 0]);
    assert_eq!(
        json_rows(&result),
        vec![
            serde_json::json!({"key": null, "total": 2}),
            serde_json::json!({"key": 2, "total": 2}),
        ]
    );
}

#[test]
fn grouped_count_provider_composes_two_alias_projections_and_renamed_filter() {
    let fixture = fixture();
    let grouped = aggregate(
        fixture.scan(),
        &["entity"],
        vec![measure("count", None, "rows")],
    );
    let first_aliases = project(
        grouped,
        vec![
            ("count_stage_one", column("rows")),
            ("key_stage_one", column("entity")),
        ],
    );
    let second_aliases = project(
        first_aliases,
        vec![
            ("key_stage_two", column("key_stage_one")),
            ("count_stage_two", column("count_stage_one")),
        ],
    );
    let filtered = filter(
        second_aliases,
        "count_stage_two",
        ComparisonOp::Gt,
        ScalarValue::UInt64(1),
    );
    let plan = sort(
        project(
            filtered,
            vec![
                ("key", column("key_stage_two")),
                ("total", column("count_stage_two")),
            ],
        ),
        "key",
    );

    assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SimpleAggregate);
    let result = prepare_relational(&plan, policy())
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        vec![
            serde_json::json!({"key": null, "total": 2}),
            serde_json::json!({"key": 2, "total": 2}),
        ]
    );
}

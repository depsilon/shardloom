//! The ordinary primitive dispatcher delivers one result to every adapter.

use super::*;
use crate::resident_session::read_observer::ReadObservationLimits;
use serde_json::{Value, json};

type Case = (
    &'static str,
    VortexQueryPrimitiveRequest,
    Vec<&'static str>,
    Vec<Value>,
);

#[allow(clippy::too_many_lines)] // Complete expected values for every existing provider branch.
fn cases(fixture: &Fixture) -> Vec<Case> {
    let predicate = shardloom_core::PredicateExpr::Compare {
        column: ColumnRef::new(KEY).unwrap(),
        op: shardloom_core::ComparisonOp::Gt,
        value: shardloom_core::StatValue::UInt64(1),
    };
    let mut sort =
        crate::VortexSortRowsRequest::new(vec![crate::VortexAggregateOrderExpr::new(VALUE, false)]);
    sort.offset = 1;
    vec![
        (
            "count",
            VortexQueryPrimitiveRequest::count_all(fixture.uri()),
            vec!["count_all"],
            vec![json!({"count_all":4})],
        ),
        (
            "count_where",
            VortexQueryPrimitiveRequest::count_where(fixture.uri(), predicate.clone()),
            vec!["count_all"],
            vec![json!({"count_all":2})],
        ),
        (
            "project",
            VortexQueryPrimitiveRequest::project(fixture.uri(), projection(&[VALUE])),
            vec![VALUE],
            vec![
                json!({VALUE:30}),
                json!({VALUE:99}),
                json!({VALUE:10}),
                json!({VALUE:20}),
            ],
        ),
        (
            "filter",
            VortexQueryPrimitiveRequest::filter(fixture.uri(), predicate.clone()),
            vec![KEY, VALUE],
            vec![json!({KEY:3,VALUE:30}), json!({KEY:2,VALUE:20})],
        ),
        (
            "filter_project",
            VortexQueryPrimitiveRequest::filter_and_project(
                fixture.uri(),
                predicate,
                projection(&[VALUE]),
            ),
            vec![VALUE],
            vec![json!({VALUE:30}), json!({VALUE:20})],
        ),
        (
            "structured",
            VortexQueryPrimitiveRequest::structured_project_rows(
                fixture.uri(),
                crate::VortexStructuredProjectionRequest::new(vec![
                    crate::VortexStructuredProjectionColumn::new(
                        "alias".into(),
                        crate::VortexStructuredProjectionExpr::SourceColumn(
                            ColumnRef::new(VALUE).unwrap(),
                        ),
                    ),
                ]),
            )
            .with_source_order_limit(2),
            vec!["alias"],
            vec![json!({"alias":30}), json!({"alias":99})],
        ),
        (
            "unary",
            VortexQueryPrimitiveRequest::expression_project_rows(
                fixture.uri(),
                projection(&[VALUE]),
                crate::VortexExpressionProjectionRequest::new(vec![
                    crate::VortexExpressionRewrite::NumericScalarArithmetic {
                        target_column: ColumnRef::new(VALUE).unwrap(),
                        operator: "+".into(),
                        operand: shardloom_core::ScalarValue::UInt64(1),
                    },
                ]),
            ),
            vec![VALUE],
            vec![
                json!({VALUE:31}),
                json!({VALUE:100}),
                json!({VALUE:11}),
                json!({VALUE:21}),
            ],
        ),
        (
            "aggregate",
            VortexQueryPrimitiveRequest::simple_aggregate(
                fixture.uri(),
                crate::VortexSimpleAggregateRequest::new(vec![
                    crate::VortexSimpleAggregateMeasure::new("count", None, "n".into()),
                    crate::VortexSimpleAggregateMeasure::new(
                        "sum",
                        Some(ColumnRef::new(VALUE).unwrap()),
                        "total".into(),
                    ),
                ]),
            ),
            vec!["n", "total"],
            vec![json!({"n":4,"total":159.0})],
        ),
        (
            "sort",
            VortexQueryPrimitiveRequest::sort_rows(
                fixture.uri(),
                projection(&[KEY, VALUE]),
                None,
                sort,
                2,
            ),
            vec![KEY, VALUE],
            vec![json!({KEY:2,VALUE:20}), json!({KEY:3,VALUE:30})],
        ),
    ]
}

#[test]
#[allow(clippy::too_many_lines)] // Compare complete values, source reads and ownership in one matrix.
fn primitive_fanout_all_providers_preserve_results_without_repeating_source_reads() {
    let fixture = Fixture::new(&[Some(3), None, Some(1), Some(2)], &[30, 99, 10, 20], 2);
    for grant in [16_u64 << 20, 64_u64 << 20] {
        for (name, request, columns, expected) in cases(&fixture) {
            let mut first_observation = None;
            for count in [2, 3] {
                let session = ResidentVortexSession::new(grant, 1).unwrap();
                let (source, observer) = session
                    .prepare_observed_file(&fixture.path(), ReadObservationLimits::default())
                    .unwrap();
                let prepared = observer.snapshot().unwrap();
                let mut policy =
                    VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
                policy.resource_envelope.memory_budget_bytes = grant;
                let targets = [Format::Jsonl, Format::Vortex, Format::Parquet]
                    .into_iter()
                    .take(count)
                    .map(|format| {
                        (
                            fixture
                                .0
                                .join(format!("{name}-{grant}-{count}-{}", format.as_str())),
                            format,
                        )
                    })
                    .collect::<Vec<_>>();
                let written = runtime::output_fanout::write_primitive_with_source(
                    &request,
                    &targets,
                    false,
                    policy,
                    source.clone(),
                    &CancellationToken::default(),
                )
                .unwrap_or_else(|error| panic!("{name}/{grant}/{count}: {error}"));
                let replay = written.replay.as_ref().expect("multi-target replay");
                assert_eq!(replay.replays, count);
                assert_eq!(replay.rows_detached, expected.len() as u64);
                assert!(replay.spill.is_none());
                let reports = &written.outputs;
                let observed = observer
                    .close_and_drain(std::time::Duration::from_secs(5))
                    .unwrap();
                let mut ranges = observed.completed_ranges[prepared.completed_ranges.len()..]
                    .iter()
                    .map(|range| (range.offset, range.length))
                    .collect::<Vec<_>>();
                ranges.sort_unstable();
                assert_eq!(observed.failed_read_calls, 0);
                assert_eq!(observed.pending_jobs, 0);
                assert_eq!(observed.rejected_requests, 0);
                if name == "count" {
                    assert!(
                        ranges.is_empty(),
                        "metadata count must not read source payload"
                    );
                } else {
                    assert!(!ranges.is_empty(), "{name} must execute its source work");
                }
                let observation = (ranges, session.snapshot().completed_executions);
                if let Some(first) = &first_observation {
                    assert_eq!(
                        &observation, first,
                        "{name}: an extra adapter must not rerun the producer"
                    );
                } else {
                    first_observation = Some(observation);
                }
                assert_eq!(session.snapshot().prepared_source_opens, 1);
                for (report, (path, format)) in reports.iter().zip(&targets) {
                    assert_eq!(report.primitive_kind, request.kind);
                    assert_eq!(report.rows_written, expected.len() as u64);
                    assert_eq!(report.projected_columns, columns);
                    assert!(!report.evidence.side_effects.fallback_attempted);
                    assert!(!report.has_errors());
                    if name == "count" {
                        assert!(!report.evidence.upstream_scan_called);
                        assert!(!report.evidence.side_effects.data_read);
                    }
                    let rows = if *format == Format::Jsonl {
                        fs::read_to_string(path)
                            .unwrap()
                            .lines()
                            .map(|line| serde_json::from_str::<Value>(line).unwrap())
                            .collect::<Vec<_>>()
                    } else {
                        read_binary(path, *format, &columns)
                    };
                    assert_eq!(rows, expected, "{name}/{grant}/{count}/{format:?}");
                }
                drop(source);
                drop(observer);
                // The completed execution owns its file evidence. Releasing
                // the input cannot refund memory still held by that report.
                if written.execution.primitive_execution.is_some() {
                    assert!(session.snapshot().memory.reserved_bytes > 0, "{name}");
                }
                drop(written);
                assert_eq!(session.snapshot().memory.reserved_bytes, 0, "{name}");
                assert!(session.snapshot().memory.peak_reserved_bytes <= grant);
            }
        }
    }
}

#[test]
fn primitive_fanout_empty_providers_deliver_the_schema_and_exact_scalar_counts() {
    let fixture = Fixture::new(&[], &[], 2);
    let grant = 16 << 20;
    for (name, request, columns, _) in cases(&fixture) {
        let session = ResidentVortexSession::new(grant, 1).unwrap();
        let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
        policy.resource_envelope.memory_budget_bytes = grant;
        let expected = match name {
            "count" | "count_where" => vec![json!({"count_all":0})],
            "aggregate" => vec![json!({"n":0,"total":null})],
            _ => Vec::new(),
        };
        let targets = [Format::Jsonl, Format::Vortex].map(|format| {
            (
                fixture.0.join(format!("empty-{name}-{}", format.as_str())),
                format,
            )
        });
        let runtime::output_fanout::WrittenVortexPrimitiveFanout {
            outputs: reports,
            replay,
        } = runtime::output_fanout::write_primitive_with_replay_in_session(
            &request,
            &targets,
            false,
            policy,
            &session,
            &CancellationToken::default(),
        )
        .unwrap_or_else(|error| panic!("empty {name}: {error}"));
        assert_eq!(replay.unwrap().replays, targets.len());
        for (report, (path, format)) in reports.iter().zip(&targets) {
            assert_eq!(report.rows_written, expected.len() as u64);
            assert_eq!(report.projected_columns, columns);
            let rows = if *format == Format::Jsonl {
                fs::read_to_string(path)
                    .unwrap()
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap())
                    .collect::<Vec<_>>()
            } else {
                read_binary(path, *format, &columns)
            };
            assert_eq!(rows, expected, "empty {name}/{format:?}");
        }
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
}

fn session_policy() -> (ResidentVortexSession, VortexLocalPrimitiveExecutionPolicy) {
    let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
    policy.resource_envelope.memory_budget_bytes = 64 << 20;
    (ResidentVortexSession::new(64 << 20, 1).unwrap(), policy)
}

fn consume_with_backpressure(
    operation: &runtime::prepared_relational::PreparedVortexRelational,
    session: &ResidentVortexSession,
) -> Vec<Value> {
    use std::sync::mpsc::{channel, sync_channel};
    // Hold each callback until another thread has observed the provisional
    // batch. No timing assumption and no buffering in front of the consumer.
    let mut rows = runtime::collect::JsonRows::new(session.memory(), 8192, false).unwrap();
    let before = session.snapshot().completed_executions;
    std::thread::scope(|scope| {
        let (notify, received) = channel::<usize>();
        let (resume, gate) = sync_channel(0);
        let held = scope.spawn(move || {
            let mut total = 0;
            while let Ok(count) = received.recv() {
                assert_eq!(before, session.snapshot().completed_executions);
                total += count;
                resume.send(()).unwrap();
            }
            total
        });
        let report = operation
            .for_each_batch(&CancellationToken::default(), |batch, context| {
                notify.send(batch.len()).unwrap();
                gate.recv().unwrap();
                rows.append_native(&batch, context)
            })
            .unwrap();
        drop(notify);
        assert_eq!(held.join().unwrap() as u64, report.output_rows);
    });
    assert_eq!(session.snapshot().completed_executions, before + 1);
    serde_json::from_str(rows.finish().unwrap().value()).unwrap()
}

#[test]
fn primitive_count_delivery_respects_the_declared_root_and_observed_reads() {
    let fixture = Fixture::new(&[Some(3), None, Some(1), Some(2)], &[30, 99, 10, 20], 2);
    // The extended floating domain keeps filtered expressions in the typed
    // pipeline. Exact unfiltered cardinality is independent of that policy.
    let (_, policy) = session_policy();
    let session = ResidentVortexSession::new_with_float_policy(
        64 << 20,
        1,
        shardloom_core::FloatPolicy::Extended,
    )
    .unwrap();
    let (source, observer) = session
        .prepare_observed_file(&fixture.path(), ReadObservationLimits::default())
        .unwrap();
    let token = CancellationToken::default();
    let footer = observer.snapshot().unwrap();
    for (name, request, _, expected) in cases(&fixture).into_iter().take(3) {
        let operation = runtime::prepared_dispatch::prepare_primitive_from_source(
            &request,
            policy,
            source.clone(),
            &token,
        )
        .unwrap();
        let before = session.snapshot();
        if name == "project" {
            assert!(operation.collect_count_rows(&token).is_err());
            assert_eq!(
                session.snapshot().completed_executions,
                before.completed_executions
            );
            continue;
        }
        assert!(operation.collect_bounded_rows(&token).is_err());
        let (count, rows) = operation.collect_count_rows(&token).unwrap();
        assert_eq!(json!({"count_all":count}), expected[0]);
        assert_eq!(
            serde_json::from_str::<Value>(rows.result_jsonl.value()).unwrap(),
            expected[0]
        );
        assert_eq!(
            session.snapshot().completed_executions,
            before.completed_executions + 1
        );
        let certificate = &rows.execution.native_io_certificate;
        assert!(certificate.is_certified());
        if name == "count" {
            assert_eq!(observer.snapshot().unwrap(), footer);
            assert_eq!(
                certificate.representation_transition_order(),
                "metadata_only->metadata_only"
            );
            assert!(
                certificate
                    .source_pushdown_report
                    .proof_basis
                    .contains("native_pipeline_file_kernel_invocations=1")
            );
            assert!(!certificate.side_effects.data_read);
        } else {
            assert!(rows.execution.primitive_execution.is_none());
            assert!(certificate.side_effects.data_read);
        }
        drop(rows);
        let after = session.snapshot();
        assert_eq!(
            after.reserved_without_source_segment_cache(),
            before.reserved_without_source_segment_cache(),
            "{name}: {before:?} -> {after:?}"
        );
    }
    drop(source);
    drop(observer);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn primitive_one_preparation_serves_owned_stream_single_and_shared_outputs() {
    let fixture = Fixture::new(&[Some(3), None, Some(1), Some(2)], &[30, 99, 10, 20], 2);
    for (name, request, columns, expected) in cases(&fixture) {
        let (session, policy) = session_policy();
        let (source, observer) = session
            .prepare_observed_file(&fixture.path(), ReadObservationLimits::default())
            .unwrap();
        let footer = observer.snapshot().unwrap();
        let token = CancellationToken::default();
        let operation = runtime::prepared_dispatch::prepare_primitive_from_source(
            &request, policy, source, &token,
        )
        .unwrap_or_else(|error| panic!("{name}: {error}"));
        let names = columns
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>();
        let held = operation.execute_native(&token).unwrap();
        assert_eq!(held.execution.output_rows, expected.len() as u64, "{name}");
        let io = &held.execution.native_io_certificate.side_effects;
        assert!(!io.fallback_attempted);
        if name == "count" {
            assert!(!io.data_read && !io.data_decoded && !io.row_read);
            assert_eq!(held.execution.scan_batches, 0);
        }
        assert_eq!(
            consume_with_backpressure(&operation, &session),
            expected,
            "{name}"
        );
        let json = operation.collect_jsonl(&token).unwrap();
        assert_eq!(
            json.result_jsonl
                .value()
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .collect::<Vec<_>>(),
            expected,
            "{name}",
        );
        drop(json);
        for count in [1, 3] {
            let targets = [Format::Vortex, Format::ArrowIpc, Format::Parquet]
                .into_iter()
                .take(count)
                .map(|format| {
                    (
                        fixture
                            .0
                            .join(format!("{name}-{count}-{}", format.as_str())),
                        format,
                    )
                })
                .collect::<Vec<_>>();
            let before = session.snapshot().completed_executions;
            let result = operation
                .write_many_shared_controlled(&targets, false, &token)
                .unwrap();
            assert_eq!(
                result.replay.as_ref().map(|replay| replay.replays),
                (count > 1).then_some(count)
            );
            assert_eq!(
                session.snapshot().completed_executions,
                before + 1,
                "{name}/{count}"
            );
            assert_eq!(result.outputs.len(), count);
            for (path, format) in targets {
                assert_eq!(
                    read_binary(&path, format, &columns),
                    expected,
                    "{name}/{format:?}"
                );
            }
        }
        assert_eq!(session.snapshot().prepared_source_opens, 1);
        let final_reads = observer
            .close_and_drain(std::time::Duration::from_secs(5))
            .unwrap();
        if name == "count" {
            assert_eq!(final_reads.completed_ranges, footer.completed_ranges);
        } else {
            assert!(
                final_reads.completed_ranges.len() > footer.completed_ranges.len(),
                "{name}"
            );
        }
        drop(operation);
        drop(observer);
        let text = held.result.to_bounded_json(&names, 8192).unwrap();
        assert_eq!(
            serde_json::from_str::<Vec<Value>>(text.value()).unwrap(),
            expected,
            "{name}"
        );
        drop(text);
        drop(held);
        assert_eq!(session.snapshot().memory.reserved_bytes, 0, "{name}");
    }
}

#[test]
fn primitive_consumer_errors_cancellation_pressure_and_replacement_never_rebind() {
    let fixture = Fixture::new(&[Some(3), None, Some(1), Some(2)], &[30, 99, 10, 20], 2);
    for (name, request, _, expected) in cases(&fixture) {
        let (session, policy) = session_policy();
        let source = session.prepare_file(fixture.path()).unwrap();
        let token = CancellationToken::default();
        let operation = runtime::prepared_dispatch::prepare_primitive_from_source(
            &request, policy, source, &token,
        )
        .unwrap();
        let mut delivered = 0;
        let rejected = operation
            .for_each_batch(&token, |_, _| {
                delivered += 1;
                Err(shardloom_core::ShardLoomError::InvalidOperation(
                    "stop this consumer".into(),
                ))
            })
            .err()
            .unwrap();
        assert!(
            rejected.to_string().contains("stop this consumer"),
            "{name}: {rejected}"
        );
        assert_eq!(delivered, 1);
        let stop = CancellationToken::default();
        let interrupted = operation
            .for_each_batch(&stop, |_, _| {
                stop.cancel();
                Ok(())
            })
            .err()
            .unwrap();
        assert!(
            interrupted.to_string().to_lowercase().contains("cancel"),
            "{name}: {interrupted}"
        );
        let memory = session.memory().snapshot();
        let occupied = session
            .memory()
            .reserve(memory.limit_bytes - memory.reserved_bytes)
            .unwrap();
        assert!(operation.execute_native(&token).is_err(), "{name}");
        drop(occupied);
        assert_eq!(
            operation
                .execute_native(&token)
                .unwrap()
                .execution
                .output_rows,
            expected.len() as u64
        );
        // First observation invalidates a handle. Compare the first
        // diagnostic on two independent handles and the latched refusal on reuse.
        let (writer_session, _) = session_policy();
        let writer = runtime::prepared_dispatch::prepare_primitive_from_source(
            &request,
            policy,
            writer_session.prepare_file(fixture.path()).unwrap(),
            &token,
        )
        .unwrap();
        fixture.replace();
        let path = fixture.0.join(format!("replaced-{name}"));
        let original = operation.execute_native(&token).err().unwrap().to_string();
        assert!(
            original.contains("prepared source changed"),
            "{name}: {original}"
        );
        let error = writer
            .write_controlled(&path, Format::Vortex, false, &token)
            .err()
            .unwrap();
        assert_eq!(error.to_string(), original, "{name}");
        let latched = operation
            .write_controlled(&path, Format::Vortex, false, &token)
            .err()
            .unwrap();
        assert!(
            latched.to_string().contains("generation invalidated"),
            "{latched}"
        );
        assert_eq!(writer_session.snapshot().prepared_source_opens, 1);
        assert!(!path.exists());
        assert_eq!(session.snapshot().prepared_source_opens, 1);
        drop(operation);
        assert_eq!(session.snapshot().memory.reserved_bytes, 0, "{name}");
    }
}

#[test]
fn primitive_shared_spill_scope_refunds_denial_retries_and_honors_original_cancellation() {
    let fixture = Fixture::new(&[Some(3), None, Some(1), Some(2)], &[30, 99, 10, 20], 2);
    let (session, policy) = session_policy();
    let (_, mut request, columns, expected) = cases(&fixture).pop().unwrap();
    let workspace = fixture.0.join("runs");
    fs::create_dir(&workspace).unwrap();
    let spill = crate::VortexSortSpillPolicy::new(&workspace, 64 << 20, 2 << 20).unwrap();
    let quota = spill.quota_owner.bind(spill.quota_bytes).unwrap();
    request.sort_rows.as_mut().unwrap().spill = Some(spill.clone());
    let token = CancellationToken::default();
    let operation = runtime::prepared_dispatch::prepare_primitive_from_source(
        &request,
        policy,
        session.prepare_file(fixture.path()).unwrap(),
        &token,
    )
    .unwrap();
    let targets = [Format::Vortex, Format::ArrowIpc, Format::Parquet]
        .map(|format| (fixture.0.join(format.as_str()), format));
    let pending = quota.reserve(spill.quota_bytes).unwrap();
    let denial = operation
        .write_many_shared_controlled(&targets, false, &token)
        .err()
        .unwrap();
    assert!(denial.to_string().contains("quota"), "{denial}");
    assert!(targets.iter().all(|(path, _)| !path.exists()));
    assert_eq!(fs::read_dir(&workspace).unwrap().count(), 0);
    drop(pending);
    assert_eq!(quota.snapshot().unwrap().pending_bytes, 0);
    let written = operation
        .write_many_shared_controlled(&targets, false, &token)
        .unwrap();
    let replay = written.replay.unwrap();
    let state = quota.snapshot().unwrap();
    assert_eq!(state.pending_bytes + state.live_bytes, 0);
    assert!(state.peak_live_bytes > 0);
    assert_eq!(
        replay.shared_spill_peak_disk_bytes,
        Some(state.peak_live_bytes)
    );
    assert_eq!(fs::read_dir(&workspace).unwrap().count(), 0);
    for (path, format) in targets {
        assert_eq!(read_binary(&path, format, &columns), expected);
    }
    spill.cancel();
    let path = fixture.0.join("cancelled");
    assert!(operation.execute_native(&token).is_err());
    assert!(
        operation
            .write_controlled(&path, Format::Vortex, false, &token)
            .is_err()
    );
    assert!(!path.exists());
    assert_eq!(fs::read_dir(&workspace).unwrap().count(), 0);
}

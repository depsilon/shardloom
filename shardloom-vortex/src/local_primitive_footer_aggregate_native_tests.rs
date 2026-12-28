//! Complete scalar oracles and actual completed native reads after preparation.
//! Completed filesystem bytes include cache/coalescing effects, not device I/O.

use super::*;
use crate::{
    VortexAggregateHavingExpr, VortexSimpleAggregateMeasure, VortexSimpleAggregateRequest,
    local_primitives::{self as runtime, VortexLocalPrimitiveExecutionMode},
    resident_session::read_observer::{ObservedFileReadAt, ReadObservationLimits},
};
use serde_json::{Value, json};
use shardloom_core::{ColumnRef, ComparisonOp, DatasetUri, PredicateExpr, StatValue};
use std::{
    fs,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use vortex::{
    VortexSessionDefault as _,
    array::{
        IntoArray as _,
        arrays::{PrimitiveArray, StructArray},
        stats::Stat,
        validity::Validity,
    },
    file::WriteOptionsSessionExt as _,
    io::{
        runtime::{BlockingRuntime as _, single::SingleThreadRuntime},
        session::RuntimeSessionExt as _,
    },
    layout::layouts::flat::writer::FlatLayoutStrategy,
    session::VortexSession,
};

const SIGNED: &str = "renamed_signed";
const UNSIGNED: &str = "renamed_unsigned";
const DRAIN: Duration = Duration::from_secs(10);
static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    directory: PathBuf,
    signed: Vec<Option<i64>>,
    unsigned: Vec<Option<u64>>,
}

impl Fixture {
    #[allow(clippy::too_many_lines)] // Keep independent nullable values and the three native metadata controls together.
    fn new(rows: usize, all_null: bool) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "shardloom-footer-aggregate-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        fs::create_dir(&directory).unwrap();
        let signed = (0..rows)
            .map(|row| {
                if all_null {
                    None
                } else {
                    match row % 7 {
                        0 => Some(i64::MIN),
                        1 => Some(i64::MAX),
                        2 => None,
                        3 => Some(9_007_199_254_740_993),
                        4 => Some(-9_007_199_254_740_993),
                        _ => Some(i64::try_from(row).unwrap()),
                    }
                }
            })
            .collect::<Vec<_>>();
        let unsigned = (0..rows)
            .map(|row| {
                if all_null {
                    None
                } else {
                    match row % 5 {
                        0 => Some(u64::MAX),
                        1 => Some(0),
                        2 => None,
                        3 => Some(9_007_199_254_740_993),
                        _ => Some(u64::try_from(row).unwrap()),
                    }
                }
            })
            .collect::<Vec<_>>();
        let fixture = Self {
            directory,
            signed,
            unsigned,
        };
        let array = StructArray::try_new(
            [SIGNED, UNSIGNED].into(),
            vec![
                PrimitiveArray::from_option_iter(fixture.signed.iter().copied()).into_array(),
                PrimitiveArray::from_option_iter(fixture.unsigned.iter().copied()).into_array(),
            ],
            rows,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array();
        let runtime = SingleThreadRuntime::default();
        let session = VortexSession::default().with_handle(runtime.handle());
        for (name, statistics) in [
            ("complete", vec![Stat::Min, Stat::Max, Stat::NullCount]),
            ("disabled", vec![]),
            ("missing-max", vec![Stat::Min, Stat::NullCount]),
        ] {
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(fixture.path(name))
                .unwrap();
            let mut writer = session
                .write_options()
                .with_strategy(Arc::new(FlatLayoutStrategy::default()))
                .with_file_statistics(
                    statistics
                        .iter()
                        .copied()
                        .filter_map(vortex::aggregates::stat_aggregate_fn)
                        .collect(),
                )
                .blocking(&runtime)
                .writer(&mut file, array.dtype().clone());
            writer.push(array.clone()).unwrap();
            assert_eq!(
                writer.finish().unwrap().row_count(),
                u64::try_from(rows).unwrap()
            );
            file.sync_all().unwrap();
        }
        fixture
    }

    fn path(&self, profile: &str) -> PathBuf {
        self.directory.join(format!("{profile}.vortex"))
    }

    fn request(&self, profile: &str) -> VortexQueryPrimitiveRequest {
        VortexQueryPrimitiveRequest::simple_aggregate(
            DatasetUri::new(self.path(profile).display().to_string()).unwrap(),
            VortexSimpleAggregateRequest::new(vec![
                measure("count", None, "all_rows"),
                measure("count", Some(SIGNED), "signed_present"),
                measure("min", Some(SIGNED), "signed_low"),
                measure("max", Some(SIGNED), "signed_high"),
                measure("count", Some(UNSIGNED), "unsigned_present"),
                measure("min", Some(UNSIGNED), "unsigned_low"),
                measure("max", Some(UNSIGNED), "unsigned_high"),
            ]),
        )
    }

    fn oracle(&self) -> Value {
        // Independent source values and exact standard-library integer operations;
        // never reconstruct a result from footer statistics or the engine report.
        json!({"all_rows":self.signed.len(),
            "signed_present":self.signed.iter().flatten().count(),
            "signed_low":self.signed.iter().flatten().min(),
            "signed_high":self.signed.iter().flatten().max(),
            "unsigned_present":self.unsigned.iter().flatten().count(),
            "unsigned_low":self.unsigned.iter().flatten().min(),
            "unsigned_high":self.unsigned.iter().flatten().max()})
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.directory).unwrap();
    }
}

fn measure(function: &str, column: Option<&str>, alias: &str) -> VortexSimpleAggregateMeasure {
    VortexSimpleAggregateMeasure::new(
        function,
        column.map(|name| ColumnRef::new(name).unwrap()),
        alias.into(),
    )
}

fn payload(report: &VortexLocalPrimitiveExecutionReport) -> Value {
    serde_json::from_str(
        report
            .result_summary
            .as_deref()
            .unwrap()
            .rsplit_once(" values=")
            .unwrap()
            .1,
    )
    .unwrap()
}

fn observed_prepare(
    request: &VortexQueryPrimitiveRequest,
    parallelism: usize,
) -> (PreparedVortexAggregate, ObservedFileReadAt) {
    canonical(request).unwrap();
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4).unwrap();
    validate_policy(policy).unwrap();
    let (policy, _) = policy.with_physical_policy_for_request(request);
    let session = ResidentVortexSession::new(16 << 20, parallelism).unwrap();
    let uri = request.source_uri.as_ref().unwrap();
    let path = runtime::local_vortex_path(uri, request.kind)
        .unwrap()
        .unwrap();
    let (source, observer) = session
        .prepare_observed_file(&path, ReadObservationLimits::default())
        .unwrap();
    // Substitute only the read-at observer. Keep the real file binding and
    // assert that these unfiltered scalars need no dedicated worker pool.
    let prepared = prepare_bound_aggregate(
        request,
        policy,
        &session,
        PreparedAggregateSource::File(source),
        None,
    )
    .unwrap();
    assert!(prepared.binding.lowering.plan.residual_predicate.is_none());
    assert_eq!(prepared.binding.cpu, AggregateCpu::OnDemand);
    assert_eq!(prepared.snapshot().provider_background_workers, 0);
    assert!(prepared.binding.reuse.is_none());
    (prepared, observer)
}

fn assert_metadata(report: &VortexLocalPrimitiveExecutionReport, rows: usize, measures: usize) {
    assert_eq!(
        report.mode,
        VortexLocalPrimitiveExecutionMode::MetadataPreservingAggregate
    );
    assert!(!report.has_errors());
    assert!(
        !report.fallback_execution_allowed && !report.arrow_converted && !report.spill_io_performed
    );
    assert!(
        !report.data_read && !report.data_decoded && !report.data_materialized && !report.row_read
    );
    assert!(
        !report.upstream_scan_called
            && !report.streaming_scan_used
            && !report.full_stream_collected
    );
    assert!(!report.filter_pushdown_applied && !report.projection_pushdown_applied);
    assert!(!report.upstream_filter_expression_used && !report.upstream_projection_expression_used);
    assert_eq!(report.arrays_read_count, 0);
    assert_eq!(report.max_chunk_rows, 0);
    assert_eq!(
        report.reader_splits,
        [] as [crate::source_backed_encoded_execution::VortexReaderBackedSplitEvidence; 0]
    );
    assert_eq!(report.rows_scanned, u64::try_from(rows).unwrap());
    let work = payload(report);
    let proof = &work["metadata_aggregate"];
    assert_eq!(proof["source"], "held_vortex_file_footer");
    assert_eq!(proof["source_rows_covered"], rows);
    assert_eq!(proof["source_rows_visited"], 0);
    assert_eq!(proof["source_payload_arrays_read"], 0);
    assert_eq!(proof["measures_proven"], measures);
    assert_eq!(proof["all_measures_completed"], true);
    assert_eq!(proof["nonnullable_struct_root"], true);
    assert_eq!(proof["file_preparation_reads_excluded"], true);
}

#[test]
fn persisted_result_footer_answers_after_producer_teardown_and_file_move() {
    const OUTPUT_ROWS: usize = 65_536;
    let mut fixture = Fixture::new(70_001, false);
    let first_path = fixture.path("produced");
    let request = VortexQueryPrimitiveRequest::project(
        DatasetUri::new(fixture.path("disabled").display().to_string()).unwrap(),
        shardloom_plan::ProjectionRequest::All,
    )
    .with_source_order_limit(OUTPUT_ROWS);
    let written = crate::execute_vortex_local_primitive_row_export_with_policy(
        &request,
        &first_path,
        crate::VortexLocalPrimitiveRowExportFormat::Vortex,
        false,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap(),
    )
    .unwrap();
    assert_eq!(written.rows_written, OUTPUT_ROWS as u64);
    drop(written);
    fs::rename(first_path, fixture.path("persisted")).unwrap();
    for profile in ["complete", "disabled", "missing-max"] {
        fs::remove_file(fixture.path(profile)).unwrap();
    }
    fixture.signed.truncate(OUTPUT_ROWS);
    fixture.unsigned.truncate(OUTPUT_ROWS);
    let (prepared, observer) = observed_prepare(&fixture.request("persisted"), 1);
    let memory = prepared.session.memory().clone();
    let baseline = memory.snapshot().reserved_bytes;
    let before = observer.snapshot().unwrap();
    assert!(before.completed_read_bytes > 0);
    let result = prepared.execute().unwrap();
    assert!(result.native_io_certificate.is_certified());
    assert_eq!(payload(&result.report)["values"], fixture.oracle());
    assert_metadata(&result.report, OUTPUT_ROWS, 7);
    assert_eq!(observer.snapshot().unwrap(), before);
    drop(result);
    assert_eq!(memory.snapshot().reserved_bytes, baseline);
    drop(prepared);
    assert_eq!(observer.close_and_drain(DRAIN).unwrap().pending_jobs, 0);
    drop(observer);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn footer_aggregate_native_complete_scalar_values_avoid_actual_post_prepare_reads() {
    // Flat primitive payload exceeds footer prefetch; a tiny cached file would
    // not provide a non-vacuous completed-read control after preparation.
    let fixture = Fixture::new(65_536, false);
    for parallelism in [1, 2] {
        for profile in ["complete", "disabled"] {
            let request = fixture.request(profile);
            let (prepared, observer) = observed_prepare(&request, parallelism);
            let memory = prepared.session.memory().clone();
            let baseline = memory.snapshot().reserved_bytes;
            let before = observer.snapshot().unwrap();
            assert!(before.completed_read_bytes > 0);
            assert_eq!(prepared.snapshot().prepared_source_opens, 1);
            for execution in 1..=3 {
                let result = prepared.execute().unwrap();
                assert!(result.native_io_certificate.is_certified());
                assert!(!result.native_io_certificate.fallback_attempted);
                assert_eq!(payload(&result.report)["values"], fixture.oracle());
                assert_eq!(result.runtime.completed_executions, execution);
                assert_eq!(result.runtime.prepared_source_opens, 1);
                if profile == "complete" {
                    assert_eq!(result.runtime.provider_background_workers, 0);
                    assert!(
                        payload(&result.report)
                            .get("aggregate_provider_background_workers")
                            .is_none()
                    );
                    assert_metadata(&result.report, fixture.signed.len(), 7);
                    assert!(
                        payload(&result.report)["metadata_aggregate"]["exact_statistics_consumed"]
                            .as_u64()
                            .unwrap()
                            > 0
                    );
                    assert_eq!(observer.snapshot().unwrap(), before);
                } else {
                    assert_eq!(
                        result.runtime.provider_background_workers,
                        prepared.snapshot().admitted_max_parallelism - 1
                    );
                    assert!(payload(&result.report)["metadata_aggregate"].is_null());
                    assert!(
                        result.report.arrays_read_count > 0 && result.report.upstream_scan_called
                    );
                }
                drop(result);
                assert_eq!(memory.snapshot().reserved_bytes, baseline);
            }
            let after = observer.snapshot().unwrap();
            if profile == "disabled" {
                assert!(after.completed_read_bytes > before.completed_read_bytes);
                assert!(after.completed_read_calls > before.completed_read_calls);
            }
            assert_eq!(after.failed_read_calls, 0);
            assert_eq!(after.failed_before_read, 0);
            assert_eq!(after.rejected_requests, 0);
            drop(prepared);
            let final_reads = observer.close_and_drain(DRAIN).unwrap();
            assert!(final_reads.closed);
            assert_eq!(final_reads.pending_jobs, 0);
            assert_eq!(final_reads.completed_read_bytes, after.completed_read_bytes);
            drop(observer);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn footer_aggregate_native_metadata_completion_needs_only_bounded_evidence_credit() {
    let fixture = Fixture::new(65_536, false);
    for parallelism in [1, 2] {
        for profile in ["complete", "disabled"] {
            let request = fixture.request(profile);
            let (prepared, observer) = observed_prepare(&request, parallelism);
            let memory = prepared.session.memory().clone();
            let baseline = memory.snapshot().reserved_bytes;
            // Executed source/scan certificates now own credited metadata. Leave
            // only this bounded control allowance; the no-statistics control
            // must still fail before any payload read can complete.
            let evidence_budget = 64 << 10;
            let held = memory
                .reserve(memory.snapshot().limit_bytes - baseline - evidence_budget)
                .unwrap();
            let before = observer.snapshot().unwrap();
            for cancellable in [false, true] {
                let result = if cancellable {
                    prepared.execute_cancellable(
                        &shardloom_exec::compute_pool::CancellationToken::default(),
                    )
                } else {
                    prepared.execute()
                };
                if profile == "complete" {
                    let result = result.unwrap();
                    assert_metadata(&result.report, fixture.signed.len(), 7);
                    assert_eq!(payload(&result.report)["values"], fixture.oracle());
                } else {
                    assert!(
                        result
                            .err()
                            .unwrap()
                            .to_string()
                            .contains("memory reservation denied")
                    );
                }
                assert_eq!(
                    memory.snapshot().reserved_bytes,
                    memory.snapshot().limit_bytes - evidence_budget
                );
                let observed = observer.snapshot().unwrap();
                if profile == "complete" {
                    assert_eq!(observed, before);
                } else {
                    // Ordinary admission may attempt a read, but the held
                    // grant must refuse it before any payload read completes.
                    assert_eq!(observed.completed_read_calls, before.completed_read_calls);
                    assert_eq!(observed.completed_read_bytes, before.completed_read_bytes);
                    assert_eq!(observed.completed_ranges, before.completed_ranges);
                    assert!(observed.failed_before_read > before.failed_before_read);
                    assert_eq!(observed.pending_jobs, 0);
                }
            }
            drop(held);
            assert_eq!(memory.snapshot().reserved_bytes, baseline);
            let result = prepared.execute().unwrap();
            assert_eq!(payload(&result.report)["values"], fixture.oracle());
            if profile == "disabled" {
                assert!(
                    observer.snapshot().unwrap().completed_read_bytes > before.completed_read_bytes
                );
            }
            drop(result);
            drop(prepared);
            observer.close_and_drain(DRAIN).unwrap();
            drop(observer);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn footer_aggregate_native_pruned_completion_needs_only_bounded_evidence_credit() {
    let fixture = Fixture::new(65_536, false);
    for parallelism in [1, 2] {
        let mut request = fixture.request("complete");
        request.predicate = Some(PredicateExpr::Compare {
            column: ColumnRef::new(SIGNED).unwrap(),
            op: ComparisonOp::Gt,
            value: StatValue::Int64(i64::MAX),
        });
        let (prepared, observer) = observed_prepare(&request, parallelism);
        let memory = prepared.session.memory().clone();
        let baseline = memory.snapshot().reserved_bytes;
        let evidence_budget = 64 << 10;
        let held = memory
            .reserve(memory.snapshot().limit_bytes - baseline - evidence_budget)
            .unwrap();
        let before = observer.snapshot().unwrap();
        let result = prepared.execute().unwrap();
        assert!(result.native_io_certificate.is_certified());
        assert_eq!(result.runtime.provider_background_workers, 0);
        assert!(
            payload(&result.report)
                .get("aggregate_provider_background_workers")
                .is_none()
        );
        assert!(!result.report.upstream_scan_called && !result.report.data_read);
        assert_eq!(
            payload(&result.report)["values"],
            json!({"all_rows":0,"signed_present":0,"signed_low":null,"signed_high":null,
                "unsigned_present":0,"unsigned_low":null,"unsigned_high":null})
        );
        assert_eq!(observer.snapshot().unwrap(), before);
        assert_eq!(
            memory.snapshot().reserved_bytes,
            memory.snapshot().limit_bytes - evidence_budget
                + result.file_scan_metadata.as_ref().unwrap().bytes()
        );
        drop((result, held, prepared));
        observer.close_and_drain(DRAIN).unwrap();
        drop(observer);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn footer_aggregate_native_empty_all_null_and_missing_statistic_match_full_scan() {
    for (rows, all_null) in [(0, false), (11, true), (19, false)] {
        let fixture = Fixture::new(rows, all_null);
        for profile in ["complete", "disabled", "missing-max"] {
            let request = fixture.request(profile);
            let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                .expect("explicit fixture allocation");
            let ordinary =
                runtime::execute_vortex_local_primitive_with_policy(&request, policy).unwrap();
            assert_eq!(payload(&ordinary)["values"], fixture.oracle());
            let prepared = prepare_aggregate(&request, policy).unwrap();
            let memory = prepared.session.memory().clone();
            for _ in 0..2 {
                let result = prepared.execute().unwrap();
                assert!(result.native_io_certificate.is_certified());
                assert_eq!(payload(&result.report)["values"], fixture.oracle());
                if rows == 0 || profile == "complete" || (all_null && profile == "missing-max") {
                    assert_metadata(&result.report, rows, 7);
                } else {
                    assert!(payload(&result.report)["metadata_aggregate"].is_null());
                    assert!(result.report.arrays_read_count > 0);
                }
            }
            drop(prepared);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
#[allow(clippy::too_many_lines)] // One complete scalar contract across ordinary/prepared/HAVING/native text exports.
fn footer_aggregate_native_aliases_having_and_text_exports_share_scalar_contract() {
    let fixture = Fixture::new(19, false);
    for (reject_having, offset) in [(false, 0), (true, 0), (false, 1), (true, 2)] {
        let reject = reject_having || offset != 0;
        let mut request = fixture.request("complete");
        let aggregate = request.simple_aggregate.as_mut().unwrap();
        aggregate.offset = offset;
        aggregate.measures = vec![
            measure("max", Some(UNSIGNED), "hi"),
            measure("count", None, "n"),
        ];
        aggregate.having = vec![VortexAggregateHavingExpr::new(
            "n",
            ComparisonOp::Gt,
            if reject_having { "20" } else { "0" },
        )];
        request.projection =
            shardloom_plan::ProjectionRequest::columns(aggregate.projected_columns());
        let expected = if reject {
            json!({})
        } else {
            json!({"hi":u64::MAX,"n":19})
        };
        let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 4).unwrap();
        let ordinary =
            runtime::execute_vortex_local_primitive_with_policy(&request, policy).unwrap();
        assert_metadata(&ordinary, 19, 2);
        assert_eq!(payload(&ordinary)["values"], expected);
        assert_eq!(ordinary.rows_projected, Some(u64::from(!reject)));
        let prepared = prepare_aggregate(&request, policy).unwrap();
        let result = prepared.execute().unwrap();
        assert_metadata(&result.report, 19, 2);
        assert_eq!(payload(&result.report)["values"], expected);
        assert_eq!(result.report.projected_columns, ["hi", "n"]);
        assert!(result.native_io_certificate.is_certified());
        let owned = prepared.execute_owned().unwrap();
        assert_eq!(owned.execution.report.arrays_read_count, 0);
        let columns = vec!["hi".to_string(), "n".to_string()];
        let values: serde_json::Value = serde_json::from_str(
            owned
                .result
                .to_bounded_json(&columns, 65536)
                .unwrap()
                .value(),
        )
        .unwrap();
        assert_eq!(values, if reject { json!([]) } else { json!([expected]) });
        for format in [
            runtime::VortexLocalPrimitiveRowExportFormat::Jsonl,
            runtime::VortexLocalPrimitiveRowExportFormat::Csv,
        ] {
            let target = fixture.directory.join(format!(
                "result-{reject_having}-{offset}.{}",
                format.as_str()
            ));
            let report = runtime::execute_vortex_local_primitive_row_export_with_policy(
                &request, &target, format, false, policy,
            )
            .unwrap();
            assert_eq!(report.projected_columns, ["hi", "n"]);
            assert_eq!(report.arrays_read_count, 0);
            assert!(!report.evidence.upstream_scan_called);
            assert!(
                !report.evidence.side_effects.data_read
                    && !report.evidence.side_effects.data_decoded
            );
            let text = fs::read_to_string(target).unwrap();
            match format {
                runtime::VortexLocalPrimitiveRowExportFormat::Jsonl => {
                    if reject {
                        assert_eq!(text, "");
                    } else {
                        assert_eq!(
                            serde_json::from_str::<Value>(text.trim()).unwrap(),
                            expected
                        );
                    }
                }
                runtime::VortexLocalPrimitiveRowExportFormat::Csv => {
                    assert_eq!(
                        text,
                        if reject {
                            "hi,n\n".into()
                        } else {
                            format!("hi,n\n{},19\n", u64::MAX)
                        }
                    );
                }
                _ => unreachable!(),
            }
        }
    }
}

#[test]
fn footer_aggregate_native_generation_is_checked_before_and_after_metadata_completion() {
    for after_completion in [false, true] {
        let fixture = Fixture::new(19, false);
        let request = fixture.request("complete");
        let (prepared, observer) = observed_prepare(&request, 1);
        let memory = prepared.session.memory().clone();
        let before = observer.snapshot().unwrap();
        let mutate = || {
            fs::OpenOptions::new()
                .write(true)
                .open(fixture.path("complete"))
                .unwrap()
                .set_len(8)
                .unwrap();
        };
        if after_completion {
            let outcome =
                prepared
                    .source
                    .file()
                    .unwrap()
                    .with_native_execution(|file, session, runtime| {
                        let scan = read_lowered_vortex_simple_aggregate_scan(
                            request.source_uri.as_ref().unwrap(),
                            &request,
                            prepared.binding.policy,
                            runtime::aggregate_scan_source::AggregateScanSource::File(file),
                            session,
                            runtime,
                            runtime::aggregate_scan_runtime::ScanCpu::Resident,
                            None,
                            &prepared.binding.lowering,
                            Instant::now(),
                            None,
                            None,
                        )?;
                        let work: Value = serde_json::from_str(&scan.result_summary).unwrap();
                        assert_eq!(work["values"], fixture.oracle());
                        assert_eq!(work["metadata_aggregate"]["all_measures_completed"], true);
                        mutate();
                        Ok(scan)
                    });
            assert!(
                outcome
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("prepared source changed")
            );
        } else {
            mutate();
            assert!(
                prepared
                    .execute()
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("prepared source changed")
            );
        }
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(prepared.snapshot().prepared_source_opens, 1);
        assert_eq!(observer.snapshot().unwrap(), before);
        drop(prepared);
        observer.close_and_drain(DRAIN).unwrap();
        drop(observer);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write_multitype_fixture(tag: &str) -> (DirGuard, PathBuf, usize) {
    use vortex::array::arrays::{BoolArray, VarBinViewArray};

    let dir = std::env::temp_dir().join(format!(
        "shardloom-footer-multitype-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed),
    ));
    fs::create_dir(&dir).unwrap();
    let guard = DirGuard(dir.clone());
    let rows = 5_usize;
    let array = StructArray::try_new(
        [
            "i32_col", "i64_ok", "i64_wide", "f64_ok", "f64_nan", "flag", "text",
        ]
        .into(),
        vec![
            PrimitiveArray::from_option_iter([Some(10_i32), None, Some(-4), Some(20), Some(14)])
                .into_array(),
            PrimitiveArray::from_option_iter([Some(100_i64), Some(-20), None, Some(40), Some(80)])
                .into_array(),
            PrimitiveArray::from_option_iter([
                Some((1_i64 << 53) + 7),
                Some(1),
                Some(2),
                Some(3),
                Some(4),
            ])
            .into_array(),
            PrimitiveArray::from_option_iter([
                Some(-2.5_f64),
                None,
                Some(4.5),
                Some(1.5),
                Some(8.5),
            ])
            .into_array(),
            PrimitiveArray::from_option_iter([
                Some(1.0_f64),
                Some(f64::NAN),
                Some(3.0),
                None,
                Some(2.0),
            ])
            .into_array(),
            BoolArray::from_iter([Some(true), None, Some(false), Some(true), Some(true)])
                .into_array(),
            VarBinViewArray::from_iter_nullable_str([
                Some("bravo"),
                None,
                Some("alpha"),
                Some("delta"),
                Some("charlie"),
            ])
            .into_array(),
        ],
        rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();

    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    for (name, stats) in [
        (
            "complete",
            vec![
                Stat::Min,
                Stat::Max,
                Stat::Sum,
                Stat::NullCount,
                Stat::NaNCount,
            ],
        ),
        ("disabled", vec![]),
    ] {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dir.join(format!("{name}.vortex")))
            .unwrap();
        let mut writer = session
            .write_options()
            .with_strategy(Arc::new(FlatLayoutStrategy::default()))
            .with_file_statistics(
                stats
                    .iter()
                    .copied()
                    .filter_map(vortex::aggregates::stat_aggregate_fn)
                    .collect(),
            )
            .blocking(&runtime)
            .writer(&mut file, array.dtype().clone());
        writer.push(array.clone()).unwrap();
        writer.finish().unwrap();
        file.sync_all().unwrap();
    }
    (guard, dir, rows)
}

#[test]
fn footer_aggregate_native_multitype_metadata_completion_matches_scan() {
    let (_guard, dir, rows) = write_multitype_fixture("complete");
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 2).unwrap();
    let uri = |name: &str| {
        DatasetUri::new(dir.join(format!("{name}.vortex")).display().to_string()).unwrap()
    };
    let metadata_measures = vec![
        measure("count", Some("text"), "text_count"),
        measure("count", Some("flag"), "flag_count"),
        measure("min", Some("flag"), "flag_min"),
        measure("max", Some("flag"), "flag_max"),
        measure("count", Some("f64_ok"), "f64_count"),
        measure("min", Some("f64_ok"), "f64_min"),
        measure("max", Some("f64_ok"), "f64_max"),
        measure("sum", Some("i32_col"), "i32_sum"),
        measure("avg", Some("i32_col"), "i32_avg"),
        measure("sum", Some("i64_ok"), "i64_sum"),
        measure("avg", Some("i64_ok"), "i64_avg"),
    ];
    let complete_req = VortexQueryPrimitiveRequest::simple_aggregate(
        uri("complete"),
        VortexSimpleAggregateRequest::new(metadata_measures.clone()),
    );
    let scan_req = VortexQueryPrimitiveRequest::simple_aggregate(
        uri("disabled"),
        VortexSimpleAggregateRequest::new(metadata_measures),
    );
    let complete_report =
        runtime::execute_vortex_local_primitive_with_policy(&complete_req, policy).unwrap();
    let scan_report =
        runtime::execute_vortex_local_primitive_with_policy(&scan_req, policy).unwrap();
    assert!(runtime::footer_aggregate::report_is_safe(
        &complete_req,
        &complete_report
    ));
    assert_metadata(&complete_report, rows, 11);
    assert!(scan_report.arrays_read_count > 0);
    assert_eq!(
        payload(&complete_report)["values"],
        payload(&scan_report)["values"]
    );
}

#[test]
fn footer_aggregate_native_multitype_declines_match_scan() {
    let (_guard, dir, _) = write_multitype_fixture("declines");
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 2).unwrap();
    let uri = |name: &str| {
        DatasetUri::new(dir.join(format!("{name}.vortex")).display().to_string()).unwrap()
    };
    for declined in [
        measure("sum", Some("f64_ok"), "v"),
        measure("sum", Some("i64_wide"), "v"),
        measure("min", Some("text"), "v"),
        measure("max", Some("text"), "v"),
    ] {
        let req_c = VortexQueryPrimitiveRequest::simple_aggregate(
            uri("complete"),
            VortexSimpleAggregateRequest::new(vec![declined.clone()]),
        );
        let req_s = VortexQueryPrimitiveRequest::simple_aggregate(
            uri("disabled"),
            VortexSimpleAggregateRequest::new(vec![declined]),
        );
        let rep_c = runtime::execute_vortex_local_primitive_with_policy(&req_c, policy).unwrap();
        let rep_s = runtime::execute_vortex_local_primitive_with_policy(&req_s, policy).unwrap();
        assert!(payload(&rep_c)["metadata_aggregate"].is_null());
        assert!(rep_c.arrays_read_count > 0);
        assert_eq!(payload(&rep_c)["values"], payload(&rep_s)["values"]);
    }
    let nan_req_c = VortexQueryPrimitiveRequest::simple_aggregate(
        uri("complete"),
        VortexSimpleAggregateRequest::new(vec![measure("min", Some("f64_nan"), "v")]),
    );
    let nan_req_s = VortexQueryPrimitiveRequest::simple_aggregate(
        uri("disabled"),
        VortexSimpleAggregateRequest::new(vec![measure("min", Some("f64_nan"), "v")]),
    );
    let err_c =
        runtime::execute_vortex_local_primitive_with_policy(&nan_req_c, policy).unwrap_err();
    let err_s =
        runtime::execute_vortex_local_primitive_with_policy(&nan_req_s, policy).unwrap_err();
    assert_eq!(err_c.to_string(), err_s.to_string());
}

#[test]
fn footer_aggregate_native_wide_i64_cancellation_preserves_exact_sum_and_avg() {
    let dir = std::env::temp_dir().join(format!(
        "shardloom-footer-wide-cancel-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed),
    ));
    fs::create_dir(&dir).unwrap();
    let _guard = DirGuard(dir.clone());
    let rows = 4_usize;
    let array = StructArray::try_new(
        ["wide"].into(),
        vec![
            PrimitiveArray::from_iter([i64::MAX, -i64::MAX, (1_i64 << 54) + 5, -(1_i64 << 54)])
                .into_array(),
        ],
        rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();

    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    for (name, stats) in [
        (
            "complete",
            vec![
                Stat::Min,
                Stat::Max,
                Stat::Sum,
                Stat::NullCount,
                Stat::NaNCount,
            ],
        ),
        ("disabled", vec![]),
    ] {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dir.join(format!("{name}.vortex")))
            .unwrap();
        let mut writer = session
            .write_options()
            .with_strategy(Arc::new(FlatLayoutStrategy::default()))
            .with_file_statistics(
                stats
                    .iter()
                    .copied()
                    .filter_map(vortex::aggregates::stat_aggregate_fn)
                    .collect(),
            )
            .blocking(&runtime)
            .writer(&mut file, array.dtype().clone());
        writer.push(array.clone()).unwrap();
        writer.finish().unwrap();
        file.sync_all().unwrap();
    }

    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 2).unwrap();
    let uri = |name: &str| {
        DatasetUri::new(dir.join(format!("{name}.vortex")).display().to_string()).unwrap()
    };
    let measures = vec![
        measure("sum", Some("wide"), "wide_sum"),
        measure("avg", Some("wide"), "wide_avg"),
    ];
    let rep_c = runtime::execute_vortex_local_primitive_with_policy(
        &VortexQueryPrimitiveRequest::simple_aggregate(
            uri("complete"),
            VortexSimpleAggregateRequest::new(measures.clone()),
        ),
        policy,
    )
    .unwrap();
    let rep_s = runtime::execute_vortex_local_primitive_with_policy(
        &VortexQueryPrimitiveRequest::simple_aggregate(
            uri("disabled"),
            VortexSimpleAggregateRequest::new(measures),
        ),
        policy,
    )
    .unwrap();
    assert_eq!(
        payload(&rep_c)["values"],
        json!({"wide_sum": 5.0, "wide_avg": 1.25})
    );
    assert_eq!(payload(&rep_c)["values"], payload(&rep_s)["values"]);
}

fn write_footer_partition_pair(
    dir: &std::path::Path,
    session: &VortexSession,
    runtime: &SingleThreadRuntime,
    idx: usize,
    (ints, floats): (&[Option<i64>], &[Option<f64>]),
    all_stats: &[vortex::array::aggregate_fn::AggregateFnRef],
    (stats_uris, scan_uris): (&mut Vec<DatasetUri>, &mut Vec<DatasetUri>),
) {
    let array = StructArray::try_new(
        ["i", "f"].into(),
        vec![
            PrimitiveArray::from_option_iter(ints.iter().copied()).into_array(),
            PrimitiveArray::from_option_iter(floats.iter().copied()).into_array(),
        ],
        ints.len(),
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    for (kind, file_stats, out) in [
        ("complete", all_stats.to_vec(), stats_uris),
        ("disabled", Vec::new(), scan_uris),
    ] {
        let path = dir.join(format!("{kind}-p{idx}.vortex"));
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        let mut writer = session
            .write_options()
            .with_strategy(Arc::new(FlatLayoutStrategy::default()))
            .with_file_statistics(file_stats)
            .blocking(runtime)
            .writer(&mut file, array.dtype().clone());
        writer.push(array.clone()).unwrap();
        writer.finish().unwrap();
        file.sync_all().unwrap();
        out.push(DatasetUri::new(path.display().to_string()).unwrap());
    }
}

#[test]
fn footer_aggregate_native_partitioned_completion_handles_mixed_and_empty_partitions() {
    let dir = std::env::temp_dir().join(format!(
        "shardloom-footer-partitioned-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed),
    ));
    fs::create_dir(&dir).unwrap();
    let _guard = DirGuard(dir.clone());
    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    let all_stats: Vec<_> = [
        Stat::Min,
        Stat::Max,
        Stat::Sum,
        Stat::NullCount,
        Stat::NaNCount,
    ]
    .into_iter()
    .filter_map(vortex::aggregates::stat_aggregate_fn)
    .collect();

    let parts: [Vec<Option<i64>>; 3] = [
        vec![],
        vec![None, None],
        vec![Some(-10), Some(20), Some(5), None],
    ];
    let f_parts: [Vec<Option<f64>>; 3] = [
        vec![],
        vec![None, None],
        vec![Some(1.5), Some(-2.5), Some(9.25), None],
    ];

    let mut stats_uris = Vec::new();
    let mut scan_uris = Vec::new();
    for (idx, (ints, floats)) in parts.iter().zip(&f_parts).enumerate() {
        write_footer_partition_pair(
            &dir,
            &session,
            &runtime,
            idx,
            (ints, floats),
            &all_stats,
            (&mut stats_uris, &mut scan_uris),
        );
    }

    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 2).unwrap();
    let measures = vec![
        measure("count", None, "all_rows"),
        measure("count", Some("i"), "i_cnt"),
        measure("min", Some("i"), "i_min"),
        measure("max", Some("i"), "i_max"),
        measure("sum", Some("i"), "i_sum"),
        measure("avg", Some("i"), "i_avg"),
        measure("min", Some("f"), "f_min"),
        measure("max", Some("f"), "f_max"),
    ];
    let complete_req = VortexQueryPrimitiveRequest::simple_aggregate(
        stats_uris[0].clone(),
        VortexSimpleAggregateRequest::new(measures.clone()),
    );
    let scan_req = VortexQueryPrimitiveRequest::simple_aggregate(
        scan_uris[0].clone(),
        VortexSimpleAggregateRequest::new(measures),
    );
    let rep_c = runtime::execute_vortex_local_partitioned_primitive_with_policy(
        &complete_req,
        &stats_uris,
        policy,
    )
    .unwrap();
    let rep_s = runtime::execute_vortex_local_partitioned_primitive_with_policy(
        &scan_req, &scan_uris, policy,
    )
    .unwrap();

    assert!(runtime::footer_aggregate::report_is_safe(
        &complete_req,
        &rep_c
    ));
    assert_eq!(rep_c.arrays_read_count, 0);
    assert_eq!(
        payload(&rep_c)["metadata_aggregate"]["partitions_covered"],
        3
    );
    assert!(rep_s.arrays_read_count > 0);
    assert_eq!(payload(&rep_c)["values"], payload(&rep_s)["values"]);
    for (mut request, uris) in [(complete_req, stats_uris), (scan_req, scan_uris)] {
        request.simple_aggregate.as_mut().unwrap().offset = 1;
        let skipped = runtime::execute_vortex_local_partitioned_primitive_with_policy(
            &request, &uris, policy,
        )
        .unwrap();
        assert_eq!(skipped.rows_projected, Some(0));
        assert_eq!(payload(&skipped)["rows"], 0);
        assert_eq!(payload(&skipped)["values"], json!({}));
    }
}

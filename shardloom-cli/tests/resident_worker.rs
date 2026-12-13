#![cfg(all(feature = "vortex-local-primitives", unix))]

use std::{
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdout, Command, Stdio},
};

use serde_json::{Value, json};

#[path = "support/complete_result.rs"]
mod complete_result;

#[path = "support/resident_aggregate.rs"]
mod aggregate;

#[path = "support/resident_unary.rs"]
mod unary;

#[path = "support/resident_relational.rs"]
mod relational;

#[path = "support/resident_resources.rs"]
mod resources;

struct Worker {
    child: Child,
    output: BufReader<ChildStdout>,
}

impl Worker {
    fn new() -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_shardloom"))
            .arg("python-worker")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        Self { child, output }
    }

    fn request(&mut self, args: &[&str]) -> Value {
        self.raw_request(&json!({"args": args}).to_string())
    }

    fn raw_request(&mut self, request: &str) -> Value {
        let input = self.child.stdin.as_mut().unwrap();
        writeln!(input, "{request}").unwrap();
        input.flush().unwrap();
        let mut line = String::new();
        assert!(self.output.read_line(&mut line).unwrap() > 0);
        let result: Value = serde_json::from_str(&line).unwrap();
        let mut keys = std::collections::BTreeSet::new();
        for field in result["fields"].as_array().unwrap() {
            let key = field["key"].as_str().unwrap();
            assert!(keys.insert(key), "repeated report field: {key}");
        }
        result
    }

    fn collect(&mut self, path: &Path, columns: &str, workers: &str) -> Value {
        self.request(&[
            "run",
            "dataframe",
            "--input",
            path.to_str().unwrap(),
            "--input-format",
            "vortex",
            "--request",
            "collect",
            "--bounded",
            "true",
            "--vortex-primitive",
            "project",
            "--vortex-columns",
            columns,
            "--materialization-policy",
            "bounded",
            "--memory-gb",
            "1",
            "--max-parallelism",
            workers,
        ])
    }

    fn count(&mut self, path: &Path, workers: &str) -> Value {
        self.request(&[
            "run",
            "dataframe",
            "--input",
            path.to_str().unwrap(),
            "--input-format",
            "vortex",
            "--request",
            "collect",
            "--bounded",
            "true",
            "--vortex-primitive",
            "count",
            "--memory-gb",
            "1",
            "--max-parallelism",
            workers,
        ])
    }

    fn count_where(&mut self, path: &Path, predicate: &str, workers: &str) -> Value {
        self.request(&[
            "run",
            "dataframe",
            "--input",
            path.to_str().unwrap(),
            "--input-format",
            "vortex",
            "--request",
            "collect",
            "--bounded",
            "true",
            "--vortex-primitive",
            "count_where",
            "--vortex-predicate",
            predicate,
            "--memory-gb",
            "1",
            "--max-parallelism",
            workers,
        ])
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../shardloom-vortex/tests/fixtures/local_primitive_struct_five.vortex")
}

fn field<'a>(result: &'a Value, name: &str) -> &'a str {
    result["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|field| field["key"] == name)
        .unwrap_or_else(|| panic!("missing {name}: {result}"))["value"]
        .as_str()
        .unwrap()
}

// Cache invalidation releases prepared handles; the admitted owner and its
// lifetime counters survive every request in this worker.
fn assert_completed(result: &Value, opens: &str, executions: &str) {
    assert_eq!(result["status"], "success", "{result}");
    assert_eq!(field(result, "resident_source_opens"), opens);
    assert_eq!(field(result, "resident_completed_executions"), executions);
    assert_eq!(field(result, "public_workflow_fallback_attempted"), "false");
    assert_eq!(
        field(result, "public_workflow_external_engine_invoked"),
        "false"
    );
    assert_eq!(field(result, "output_row_count"), "5");
}

fn assert_filtered_count(result: &Value, count: &str, opens: &str, executions: &str) {
    assert_count_rows(result, count);
    assert_eq!(result["status"], "success", "{result}");
    for (name, value) in [
        ("count", count),
        ("resident_source_opens", opens),
        ("resident_completed_executions", executions),
        ("filtered_count_local_execution_count", count),
        ("local_primitive_report_present", "true"),
        ("local_primitive_native_io_certificate_emitted", "true"),
        ("local_primitive_native_io_certified", "true"),
        ("local_primitive_execution_certificate_emitted", "false"),
        ("local_primitive_no_query_answer_cache", "true"),
        ("public_workflow_fallback_attempted", "false"),
        ("public_workflow_external_engine_invoked", "false"),
    ] {
        assert_eq!(field(result, name), value, "{name}: {result}");
    }
}

#[test]
fn worker_preserves_one_lane_for_real_filtered_execution_and_rebinds_two() {
    let path = fixture();
    let mut worker = Worker::new();
    for (workers, opens, completed) in [
        ("1", "1", "1"),
        ("1", "1", "2"),
        ("2", "2", "3"),
        ("1", "3", "4"),
    ] {
        let result = worker.count_where(&path, "gt:value:2", workers);
        assert_filtered_count(&result, "3", opens, completed);
        assert_eq!(field(&result, "data_read"), "true");
        assert_eq!(field(&result, "public_workflow_max_parallelism"), workers);
        assert_eq!(
            field(&result, "local_primitive_max_parallelism_requested"),
            workers
        );
        assert_eq!(
            field(&result, "public_workflow_dynamic_parallelism_floor_applied"),
            "false"
        );
        let drivers =
            shardloom_exec::compute_pool::bounded_cpu_parallelism(workers.parse().unwrap()) - 1;
        assert_eq!(
            field(&result, "resident_provider_background_workers"),
            drivers.to_string()
        );
    }
}

#[test]
fn worker_reuses_filtered_counts_and_clears_changed_or_failed_operations() {
    let path = fixture();
    let mut worker = Worker::new();
    for completed in ["1", "2", "3"] {
        let result = worker.count_where(&path, "gt:value:2", "2");
        assert_filtered_count(&result, "3", "1", completed);
        assert_eq!(field(&result, "data_read"), "true");
    }
    let pruned = worker.count_where(&path, "gt:value:99", "2");
    assert_filtered_count(&pruned, "0", "1", "4");
    assert_eq!(field(&pruned, "data_read"), "false");
    assert_eq!(field(&pruned, "resident_provider_background_workers"), "0");
    assert_filtered_count(
        &worker.count_where(&path, "gt:value:99", "2"),
        "0",
        "1",
        "5",
    );
    assert_filtered_count(
        &worker.count_where(&path, "gt:value:99", "1"),
        "0",
        "2",
        "6",
    );
    assert_eq!(worker.raw_request("{invalid")["status"], "error");
    assert_filtered_count(
        &worker.count_where(&path, "gt:value:99", "1"),
        "0",
        "2",
        "7",
    );
    assert_eq!(
        worker.count_where(&path, "gt:missing:2", "1")["status"],
        "error"
    );
    assert_filtered_count(
        &worker.count_where(&path, "gt:value:99", "1"),
        "0",
        "3",
        "8",
    );
    assert_completed(&worker.collect(&path, "metric", "2"), "4", "9");
    assert_filtered_count(
        &worker.count_where(&path, "gt:value:2", "2"),
        "3",
        "4",
        "10",
    );
}

#[test]
fn worker_invalidates_metadata_pruned_filtered_count_before_returning_zero() {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "shardloom-worker-filtered-count-{}-{stamp}",
        std::process::id()
    ));
    std::fs::create_dir(&root).unwrap();
    let source = root.join("input.vortex");
    std::fs::copy(fixture(), &source).unwrap();
    let mut worker = Worker::new();
    assert_filtered_count(
        &worker.count_where(&source, "gt:value:99", "2"),
        "0",
        "1",
        "1",
    );
    let replacement = root.join("replacement.vortex");
    std::fs::copy(fixture(), &replacement).unwrap();
    std::fs::rename(replacement, &source).unwrap();
    let invalidated = worker.count_where(&source, "gt:value:99", "2");
    assert_eq!(invalidated["status"], "error", "{invalidated}");
    assert!(invalidated.to_string().contains("prepared source changed"));
    assert_filtered_count(
        &worker.count_where(&source, "gt:value:99", "2"),
        "0",
        "2",
        "2",
    );
    drop(worker);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn worker_reuses_prepared_native_execution_and_rebinds_changed_requests() {
    let path = fixture();
    let mut worker = Worker::new();
    let first = worker.collect(&path, "metric", "2");
    assert_completed(&first, "1", "1");
    let second = worker.collect(&path, "metric", "2");
    assert_completed(&second, "1", "2");
    assert_eq!(
        complete_result::rows(&first),
        complete_result::rows(&second)
    );
    assert_ne!(complete_result::rows(&first), [] as [serde_json::Value; 0]);
    let changed = worker.collect(&path, "metric", "3");
    assert_completed(&changed, "2", "3");
    assert_eq!(
        complete_result::rows(&first),
        complete_result::rows(&changed)
    );
    assert_eq!(worker.request(&["--version"])["status"], "success");
    assert_completed(&worker.collect(&path, "metric", "3"), "2", "4");
}

#[test]
fn worker_rechecks_the_requested_alias_while_sharing_the_reader() {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("shardloom-alias-{}-{stamp}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let source = root.join("source.vortex");
    let alias = root.join("alias.vortex");
    std::fs::copy(fixture(), &source).unwrap();
    std::os::unix::fs::symlink(&source, &alias).unwrap();
    let mut worker = Worker::new();
    assert_completed(&worker.collect(&source, "metric", "2"), "1", "1");
    assert_completed(&worker.collect(&alias, "metric", "2"), "1", "2");

    // The original descriptor and pathname still match. Only the name used
    // by the second declaration changes, to a file with a different schema.
    std::fs::remove_file(&alias).unwrap();
    std::fs::copy(
        fixture().with_file_name("metadata_footer_u64_20000.vortex"),
        &alias,
    )
    .unwrap();
    let invalidated = worker.collect(&alias, "metric", "2");
    assert_eq!(invalidated["status"], "error", "{invalidated}");
    assert!(invalidated.to_string().contains("prepared source changed"));
    let rebound = worker.count(&alias, "2");
    assert_eq!(field(&rebound, "count"), "20000");
    assert_eq!(field(&rebound, "resident_source_opens"), "2");
    assert_completed(&worker.collect(&source, "metric", "2"), "2", "4");
    drop(worker);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn worker_rejects_replaced_source_then_reprepares_without_stale_answers() {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root =
        std::env::temp_dir().join(format!("shardloom-worker-{}-{stamp}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let source = root.join("input.vortex");
    std::fs::copy(fixture(), &source).unwrap();
    let mut worker = Worker::new();
    assert_completed(&worker.collect(&source, "metric", "2"), "1", "1");
    let replacement = root.join("replacement.vortex");
    std::fs::copy(fixture(), &replacement).unwrap();
    std::fs::rename(replacement, &source).unwrap();
    let invalidated = worker.collect(&source, "metric", "2");
    assert_eq!(invalidated["status"], "error", "{invalidated}");
    assert!(
        invalidated.to_string().contains("prepared source changed"),
        "{invalidated}"
    );
    assert_completed(&worker.collect(&source, "metric", "2"), "2", "2");
    drop(worker);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn worker_releases_retained_source_before_binding_error_or_directory_dispatch() {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "shardloom-worker-binding-{}-{stamp}",
        std::process::id()
    ));
    std::fs::create_dir(&root).unwrap();
    let source = root.join("input.vortex");
    std::fs::copy(fixture(), &source).unwrap();
    let mut worker = Worker::new();
    for (with_part, before_opens, before_executions, after_opens, after_executions) in
        [(false, "1", "1", "2", "2"), (true, "2", "3", "4", "5")]
    {
        assert_completed(
            &worker.collect(&source, "metric", "2"),
            before_opens,
            before_executions,
        );
        std::fs::remove_file(&source).unwrap();
        std::fs::create_dir(&source).unwrap();
        if with_part {
            std::fs::copy(fixture(), source.join("part.vortex")).unwrap();
        }
        let nonresident = worker.collect(&source, "metric", "2");
        if with_part {
            // The one member is now admitted with the same held source API
            // as a single file. It produces rows and the handle is released.
            assert_eq!(nonresident["status"], "success", "{nonresident}");
            assert_eq!(field(&nonresident, "resident_source_opens"), "3");
            assert_eq!(field(&nonresident, "result_payload_complete"), "true");
            assert_eq!(field(&nonresident, "output_row_count"), "5");
        } else {
            assert_eq!(nonresident["status"], "error");
        }
        std::fs::remove_dir_all(&source).unwrap();
        std::fs::copy(fixture(), &source).unwrap();
        // Restoring the original spelling must still open a new generation.
        assert_completed(
            &worker.collect(&source, "metric", "2"),
            after_opens,
            after_executions,
        );
        assert_eq!(worker.request(&["--version"])["status"], "success");
    }
    drop(worker);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn worker_collects_fresh_typed_memory_without_durable_publication() {
    fn args_for<'a>(binding: &'a str, policy: &'a str) -> [&'a str; 16] {
        [
            "run",
            "dataframe",
            "--source-bindings",
            binding,
            "--sql",
            "SELECT id,label FROM 'memory://inline'",
            "--request",
            "collect",
            "--bounded",
            "true",
            "--execution-policy",
            policy,
            "--memory-gb",
            "1",
            "--max-parallelism",
            "2",
        ]
    }
    let mut worker = Worker::new();
    let binding = serde_json::json!({"memory://inline":{"input_format":"memory","memory_input":{"kind":"rows","schema":[["id","int64"],["label","utf8"]],"rows":[["9223372036854775807","λ"],["-9223372036854775808","hello"]]}}}).to_string();
    let blocked = worker.request(&args_for(&binding, "native_vortex"));
    assert_eq!(blocked["status"], "unsupported");
    assert_eq!(
        field(&blocked, "public_workflow_blocker_id"),
        "cg21.route.native_vortex_input_required"
    );
    for key in [
        "source_io_performed",
        "output_io_performed",
        "fallback_attempted",
    ] {
        assert_eq!(field(&blocked, key), "false");
    }
    let args = args_for(&binding, "vortex_middle");
    for executions in ["1", "2"] {
        let result = worker.request(&args);
        assert_eq!(result["status"], "success", "{result}");
        assert_eq!(field(&result, "output_io_performed"), "false");
        assert_eq!(field(&result, "source_io_performed"), "false");
        assert_eq!(field(&result, "result_payload_complete"), "true");
        assert_eq!(field(&result, "resident_source_opens"), "0");
        assert_eq!(field(&result, "resident_completed_executions"), executions);
        assert_eq!(field(&result, "output_row_count"), "2");
        assert_eq!(
            field(&result, "public_workflow_fallback_attempted"),
            "false"
        );
        assert_eq!(
            complete_result::rows(&result),
            vec![
                json!({"id": i64::MAX, "label": "λ"}),
                json!({"id": i64::MIN, "label": "hello"})
            ]
        );
    }
    let changed_binding = serde_json::json!({"memory://inline":{"input_format":"memory","memory_input":{"kind":"rows","schema":[["id","int64"],["label","utf8"]],"rows":[["17","fresh"]]}}}).to_string();
    let changed = args_for(&changed_binding, "vortex_middle");
    let result = worker.request(&changed);
    assert_eq!(result["status"], "success", "{result}");
    assert_eq!(field(&result, "resident_completed_executions"), "3");
    assert_eq!(
        field(&result, "resident_relational_declaration_reused"),
        "false"
    );
    assert_eq!(
        complete_result::rows(&result),
        vec![json!({"id": 17, "label": "fresh"})]
    );
    for extra in [
        vec!["--vortex-predicate", "gt:id:0"],
        vec!["--materialization-policy", "zero_decode"],
        vec![
            "--output",
            "/tmp/shardloom-unrequested-memory-output.vortex",
        ],
        vec!["--sql", "SELECT COUNT(*)"],
        vec!["--vortex-source-order-limit", "1"],
    ] {
        let mut invalid = args.to_vec();
        invalid.extend(extra.iter().copied());
        assert_ne!(worker.request(&invalid)["status"], "success", "{extra:?}");
    }
}

#[test]
fn worker_rebinds_file_collections_after_directory_and_manifest_changes() {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "shardloom-worker-parts-{}-{stamp}",
        std::process::id()
    ));
    std::fs::create_dir(&root).unwrap();
    std::fs::copy(fixture(), root.join("part-1.vortex")).unwrap();
    let manifest = root.join("parts.vortex-manifest");
    let mut worker = Worker::new();
    for manifest_input in [false, true] {
        let path = if manifest_input { &manifest } else { &root };
        for (parts, count) in [(1, 5), (2, 10), (1, 5)] {
            let second = root.join("part-2.vortex");
            if parts == 2 {
                std::fs::copy(fixture(), &second).unwrap();
            } else if second.exists() {
                std::fs::remove_file(second).unwrap();
            }
            let paths = if parts == 1 {
                json!(["part-1.vortex"])
            } else {
                json!(["part-1.vortex", "part-2.vortex"])
            };
            std::fs::write(&manifest, json!({"paths": paths}).to_string()).unwrap();
            let sql = format!(
                "SELECT COUNT(*) AS n FROM (SELECT metric FROM '{}') AS all_parts",
                path.display()
            );
            let report = worker.request(&[
                "run",
                "sql",
                "--input",
                path.to_str().unwrap(),
                "--input-format",
                "vortex",
                "--sql",
                &sql,
                "--request",
                "collect",
                "--bounded",
                "true",
                "--memory-gb",
                "1",
                "--max-parallelism",
                "2",
            ]);
            assert_eq!(complete_result::rows(&report), vec![json!({"n": count})]);
            assert_eq!(
                field(&report, "resident_relational_handle_retained"),
                "false"
            );
            assert_eq!(
                field(&report, "resident_relational_declaration_reused"),
                "false"
            );
        }
    }
    drop(worker);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn worker_executes_resident_footer_count_each_call_and_releases_changed_handles() {
    let path = fixture();
    let mut worker = Worker::new();
    for (executions, opened) in [("1", "true"), ("2", "false"), ("3", "false")] {
        let result = worker.count(&path, "2");
        assert_metadata_count_certificate(&result, "5", executions, opened);
        assert_eq!(result["status"], "success", "{result}");
        assert_eq!(field(&result, "count"), "5");
        assert_eq!(field(&result, "resident_source_opens"), "1");
        assert_eq!(field(&result, "resident_completed_executions"), executions);
        assert_eq!(
            field(&result, "resident_footer_open_performed_this_call"),
            opened
        );
        assert_eq!(field(&result, "data_read"), "false");
        assert_eq!(field(&result, "data_decoded"), "false");
        assert_eq!(field(&result, "row_read"), "false");
        assert_eq!(field(&result, "local_primitive_report_present"), "false");
        assert_eq!(
            field(&result, "public_workflow_fallback_attempted"),
            "false"
        );
        assert_eq!(
            result["human_text"],
            "Input: Vortex\nSource preparation: Not reported\nExecution: ShardLoom\nOutput: Result\n\nExecution details:\nresult summary: 5\n"
        );
    }
    let changed = worker.count(&path, "3");
    assert_metadata_count_certificate(&changed, "5", "4", "true");
    assert_eq!(field(&changed, "resident_completed_executions"), "4");
    assert_completed(&worker.collect(&path, "metric", "3"), "2", "5");
    assert_eq!(
        field(&worker.count(&path, "3"), "resident_completed_executions"),
        "6"
    );
}

fn assert_metadata_count_certificate(result: &Value, count: &str, executions: &str, opened: &str) {
    assert_eq!(result["status"], "success", "{result}");
    assert_eq!(field(result, "count"), count);
    assert_count_rows(result, count);
    for (key, expected) in [
        ("local_primitive_native_io_certificate_emitted", "true"),
        ("local_primitive_native_io_certificate_status", "certified"),
        ("local_primitive_native_io_certified", "true"),
        (
            "local_primitive_native_io_certificate_path_id",
            "native_vortex_source_to_scalar_count_result",
        ),
        ("local_primitive_native_io_source_kind", "vortex"),
        (
            "local_primitive_native_io_pushdown_accepted_operations",
            "count_all",
        ),
        (
            "local_primitive_native_io_pushdown_guarantee",
            "exact_retained_footer_row_count",
        ),
        (
            "local_primitive_native_io_representation_transitions",
            "metadata_only->metadata_only",
        ),
        ("local_primitive_native_io_materialization_boundaries", ""),
        (
            "local_primitive_native_io_sink_target_format",
            "scalar_count_result",
        ),
        ("local_primitive_native_io_sink_requires_rows", "false"),
        (
            "local_primitive_native_io_sink_requires_decoded_columnar",
            "false",
        ),
        (
            "local_primitive_native_io_adapter_materialization_required",
            "false",
        ),
        ("local_primitive_no_query_answer_cache", "true"),
        ("local_primitive_execution_certificate_emitted", "false"),
    ] {
        assert_eq!(field(result, key), expected, "{key}");
    }
    for effect in [
        "data_read",
        "data_decoded",
        "data_materialized",
        "row_read",
        "arrow_converted",
        "object_store_io",
        "write_io",
        "spill_io_performed",
        "fallback_attempted",
        "fallback_execution_allowed",
    ] {
        assert_eq!(
            field(result, &format!("local_primitive_native_io_{effect}")),
            "false"
        );
    }
    assert_metadata_count_proof(result, count, executions, opened);
}

fn assert_count_rows(result: &Value, count: &str) {
    assert_eq!(
        complete_result::rows(result),
        vec![json!({"count_all": count.parse::<u64>().unwrap()})]
    );
    assert_eq!(
        field(result, "result_schema_format"),
        "vortex.dtype.serde.v1"
    );
    let schema: Value = serde_json::from_str(field(result, "result_schema_json")).unwrap();
    assert_eq!(
        schema,
        json!({"Struct": [{"names": ["count_all"], "dtypes": [{"Primitive": ["u64", false]}]}, false]})
    );
    assert_eq!(field(result, "output_row_count"), "1");
}

fn assert_metadata_count_proof(result: &Value, count: &str, executions: &str, opened: &str) {
    let proof = field(result, "resident_native_io_proof_basis");
    for expected in [
        format!(
            "source={};",
            field(result, "native_vortex_input_binding_sources")
        ),
        format!("vortex {};", field(result, "resident_provider_version")),
        format!("row_count={count};"),
        format!("completed_executions={executions};"),
        format!("footer_open_performed_this_call={opened};"),
        "feature=vortex-local-primitives,unix;".into(),
        "source_generation_validation=before_and_after_native_footer_count;".into(),
        "no_query_answer_cache=true;".into(),
    ] {
        assert!(proof.contains(&expected), "{proof}: missing {expected}");
    }
}

#[test]
fn worker_footer_count_rejects_source_replacement_then_reads_new_actual_count() {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "shardloom-count-worker-{}-{stamp}",
        std::process::id()
    ));
    std::fs::create_dir(&root).unwrap();
    let source = root.join("source.vortex");
    std::fs::copy(fixture(), &source).unwrap();
    let mut worker = Worker::new();
    assert_metadata_count_certificate(&worker.count(&source, "2"), "5", "1", "true");
    let replacement = root.join("replacement.vortex");
    std::fs::copy(
        fixture().with_file_name("metadata_footer_u64_20000.vortex"),
        &replacement,
    )
    .unwrap();
    std::fs::rename(&replacement, &source).unwrap();
    let invalidated = worker.count(&source, "2");
    assert_eq!(invalidated["status"], "error", "{invalidated}");
    assert!(invalidated.to_string().contains("prepared source changed"));
    assert!(
        invalidated["fields"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| {
                !matches!(
                    entry["key"].as_str(),
                    Some(
                        "local_primitive_native_io_certificate_emitted"
                            | "local_primitive_native_io_certified"
                    )
                ) || entry["value"] != "true"
            })
    );
    let rebound = worker.count(&source, "2");
    assert_eq!(rebound["status"], "success", "{rebound}");
    assert_eq!(field(&rebound, "count"), "20000");
    assert_eq!(field(&rebound, "resident_completed_executions"), "2");
    assert_metadata_count_certificate(&rebound, "20000", "2", "true");
    assert_metadata_count_certificate(&worker.count(&source, "2"), "20000", "3", "false");
    drop(worker);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn worker_parse_failures_release_prepared_context_before_next_valid_request() {
    let path = fixture();
    let mut worker = Worker::new();
    for (case, invalid) in [
        json!({"args": ["run", "dataframe", "--unexpected-resident-argument"]}).to_string(),
        json!({"args": ["run", "dataframe", "--format"]}).to_string(),
        "{malformed JSON".into(),
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(
            field(&worker.count(&path, "2"), "resident_completed_executions"),
            (case * 2 + 1).to_string()
        );
        assert_eq!(
            field(&worker.count(&path, "2"), "resident_completed_executions"),
            (case * 2 + 2).to_string()
        );
        let error = worker.raw_request(invalid);
        assert_eq!(error["status"], "error", "{error}");
    }
    assert_eq!(
        field(&worker.count(&path, "2"), "resident_completed_executions"),
        "7"
    );
}

#[test]
fn worker_releases_memory_runtime_on_a_different_public_run_route() {
    let path = fixture();
    let binding = serde_json::json!({"memory://inline":{"input_format":"memory","memory_input":{"kind":"rows","schema":[["id","int64"]],"rows":[["42"]]}}}).to_string();
    let memory = [
        "run",
        "dataframe",
        "--source-bindings",
        &binding,
        "--sql",
        "SELECT id FROM 'memory://inline'",
        "--request",
        "collect",
        "--bounded",
        "true",
        "--memory-gb",
        "4",
        "--max-parallelism",
        "2",
    ];
    let mut worker = Worker::new();
    assert_eq!(
        field(&worker.request(&memory), "resident_completed_executions"),
        "1"
    );
    assert_eq!(
        field(&worker.request(&memory), "resident_completed_executions"),
        "2"
    );
    let profile = worker.request(&[
        "run",
        "dataframe",
        "--input",
        path.to_str().unwrap(),
        "--input-format",
        "vortex",
        "--native-vortex-operation-family",
        "profile",
        "--request",
        "collect",
        "--bounded",
        "true",
        "--memory-gb",
        "4",
        "--max-parallelism",
        "2",
    ]);
    // A failed route releases prepared memory sources while preserving the
    // command owner's lifetime observations.
    assert_eq!(profile["status"], "unsupported", "{profile}");
    assert_eq!(
        field(&worker.request(&memory), "resident_completed_executions"),
        "3"
    );
}

fn assert_worker_reused_source(result: &Value, expected_opens: &str, expected_executions: &str) {
    assert_eq!(result["status"], "success", "{result}");
    assert_eq!(field(result, "resident_source_opens"), expected_opens);
    assert_eq!(
        field(result, "resident_completed_executions"),
        expected_executions
    );
    assert_eq!(
        field(result, "resident_footer_open_performed_this_call"),
        "false"
    );
}

fn assert_worker_sql_and_join_reuse(worker: &mut Worker, path_str: &str) {
    let sql_stmt = format!("SELECT SUM(metric) AS total FROM '{path_str}' WHERE value >= 4");
    let sql_result = worker.request(&[
        "run",
        "sql",
        "--input",
        path_str,
        "--input-format",
        "vortex",
        "--sql",
        &sql_stmt,
        "--request",
        "collect",
        "--bounded",
        "true",
        "--materialization-policy",
        "bounded",
        "--memory-gb",
        "1",
        "--max-parallelism",
        "2",
    ]);
    assert_worker_reused_source(&sql_result, "1", "6");
    assert_eq!(
        complete_result::rows(&sql_result),
        vec![json!({"total": 90.0})]
    );

    let rel_stmt = format!(
        "SELECT l.value, r.metric FROM '{path_str}' AS l JOIN '{path_str}' AS r ON l.value = r.value WHERE l.value = 5"
    );
    let rel_result = worker.request(&[
        "run",
        "sql",
        "--sql",
        &rel_stmt,
        "--request",
        "collect",
        "--bounded",
        "true",
        "--materialization-policy",
        "bounded",
        "--memory-gb",
        "1",
        "--max-parallelism",
        "2",
    ]);
    assert_worker_reused_source(&rel_result, "1", "7");
    assert_eq!(
        complete_result::rows(&rel_result),
        vec![json!({"l.value": 5, "r.metric": 50})]
    );
}

#[test]
fn worker_preserves_file_keyed_source_across_all_query_families_and_version_calls() {
    let path = fixture();
    let path_str = path.to_str().unwrap();
    let mut worker = Worker::new();

    assert_metadata_count_certificate(&worker.count(&path, "2"), "5", "1", "true");
    assert_eq!(worker.request(&["--version"])["status"], "success");
    assert_filtered_count(&worker.count_where(&path, "gt:value:2", "2"), "3", "1", "2");
    assert_completed(&worker.collect(&path, "metric", "2"), "1", "3");

    let aggregate = json!({
        "measures": [
            {"function": "count", "alias": "rows_alias"},
            {"function": "sum", "column": "metric", "alias": "total_alias"}
        ]
    })
    .to_string();
    let agg_result = worker.request(&[
        "run",
        "dataframe",
        "--input",
        path_str,
        "--input-format",
        "vortex",
        "--request",
        "collect",
        "--bounded",
        "true",
        "--materialization-policy",
        "bounded",
        "--vortex-primitive",
        "aggregate",
        "--vortex-aggregate",
        &aggregate,
        "--memory-gb",
        "1",
        "--max-parallelism",
        "2",
    ]);
    assert_worker_reused_source(&agg_result, "1", "4");

    let unary_result = worker.request(&[
        "run",
        "dataframe",
        "--input",
        path_str,
        "--input-format",
        "vortex",
        "--request",
        "collect",
        "--bounded",
        "true",
        "--materialization-policy",
        "bounded",
        "--vortex-primitive",
        "distinct",
        "--vortex-columns",
        "value",
        "--memory-gb",
        "1",
        "--max-parallelism",
        "2",
    ]);
    assert_worker_reused_source(&unary_result, "1", "5");

    assert_worker_sql_and_join_reuse(&mut worker, path_str);
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn build_ipc_worker_request(streaming: bool) -> Value {
    let binding = json!({
        "memory://ipc_src": {
            "input_format": "memory",
            "memory_input": {
                "kind": "batches",
                "schema": [["id", "int64"], ["name", "utf8"]],
                "streaming": streaming,
            }
        }
    })
    .to_string();
    json!({
        "args": [
            "run",
            "sql",
            "--source-bindings",
            binding,
            "--sql",
            "SELECT id, name FROM 'memory://ipc_src' WHERE id >= 10 ORDER BY id",
            "--request",
            "collect",
            "--bounded",
            "true",
            "--materialization-policy",
            "bounded",
            "--memory-gb",
            "1",
            "--max-parallelism",
            "1"
        ],
        "stream_results": true,
        "batch_rows": 2048,
        "wire_format": "arrow_ipc",
    })
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn encode_ipc_id_name_batch() -> Vec<u8> {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(5), Some(20), Some(10)])),
            Arc::new(StringArray::from(vec![
                Some("low"),
                Some("high"),
                Some("mid"),
            ])),
        ],
    )
    .unwrap();
    let mut ipc_buf = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut ipc_buf, &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    ipc_buf
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn decode_ipc_id_name_batch(out_ipc: &[u8]) -> (Vec<i64>, Vec<Option<String>>) {
    use arrow_array::{Array as _, RecordBatch, cast::AsArray as _};

    let reader =
        arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(out_ipc), None).unwrap();
    let out_batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
    assert_eq!(out_batches.len(), 1);
    let ids = out_batches[0]
        .column(0)
        .as_primitive::<arrow_array::types::Int64Type>()
        .values()
        .to_vec();
    let names = out_batches[0].column(1).as_string_view_opt().map_or_else(
        || {
            let s = out_batches[0].column(1).as_string::<i32>();
            (0..s.len())
                .map(|i| (!s.is_null(i)).then(|| s.value(i).to_owned()))
                .collect()
        },
        |view| {
            (0..view.len())
                .map(|i| (!view.is_null(i)).then(|| view.value(i).to_owned()))
                .collect()
        },
    );
    (ids, names)
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn assert_arrow_ipc_wire_format_roundtrip(streaming: bool) {
    use std::io::Read as _;

    let mut child = Command::new(env!("CARGO_BIN_EXE_shardloom"))
        .args(["python-worker", "--batch-stream"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    writeln!(stdin, "{}", build_ipc_worker_request(streaming)).unwrap();
    stdin.flush().unwrap();

    let mut header_line = String::new();
    stdout.read_line(&mut header_line).unwrap();
    let req0: Value = serde_json::from_str(header_line.trim_end()).unwrap();
    assert_eq!(req0["kind"], "input");
    assert_eq!(req0["uri"], "memory://ipc_src");
    assert_eq!(req0["index"], 0);

    let ipc_buf = encode_ipc_id_name_batch();
    let rows_hdr = json!({
        "kind": "rows_ipc",
        "uri": "memory://ipc_src",
        "index": 0,
        "byte_len": ipc_buf.len(),
    });
    writeln!(stdin, "{rows_hdr}").unwrap();
    stdin.write_all(&ipc_buf).unwrap();
    stdin.flush().unwrap();

    header_line.clear();
    stdout.read_line(&mut header_line).unwrap();
    let req1: Value = serde_json::from_str(header_line.trim_end()).unwrap();
    assert_eq!(req1["kind"], "input");
    assert_eq!(req1["index"], 1);
    writeln!(
        stdin,
        "{{\"kind\":\"end\",\"uri\":\"memory://ipc_src\",\"index\":1}}"
    )
    .unwrap();
    stdin.flush().unwrap();

    header_line.clear();
    stdout.read_line(&mut header_line).unwrap();
    let batch_hdr: Value = serde_json::from_str(header_line.trim_end()).unwrap();
    assert_eq!(batch_hdr["kind"], "batch_ipc", "{batch_hdr}");
    assert_eq!(batch_hdr["index"], 0);
    assert_eq!(batch_hdr["row_count"], 2);
    let byte_len = usize::try_from(batch_hdr["byte_len"].as_u64().unwrap()).unwrap();
    let mut out_ipc = vec![0_u8; byte_len];
    stdout.read_exact(&mut out_ipc).unwrap();

    let (ids, names) = decode_ipc_id_name_batch(&out_ipc);
    assert_eq!(ids, vec![10, 20]);
    let name_refs: Vec<Option<&str>> = names.iter().map(Option::as_deref).collect();
    assert_eq!(name_refs, vec![Some("mid"), Some("high")]);

    writeln!(stdin, "{{\"kind\":\"ack\",\"index\":0}}").unwrap();
    stdin.flush().unwrap();

    header_line.clear();
    stdout.read_line(&mut header_line).unwrap();
    let env: Value = serde_json::from_str(header_line.trim_end()).unwrap();
    assert_eq!(env["status"], "success", "{env}");
    assert_eq!(
        field(&env, "native_batch_protocol"),
        "shardloom.native_batches.arrow_ipc.v1"
    );
    assert_eq!(
        field(&env, "result_materialization_boundary"),
        "bounded_native_batches_to_incremental_arrow_ipc"
    );
    assert_eq!(field(&env, "output_row_count"), "2");
    assert_eq!(field(&env, "native_result_batches_acknowledged"), "1");
    assert!(child.wait().unwrap().success());
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn batch_stream_arrow_ipc_wire_format_roundtrips_inputs_and_results() {
    assert_arrow_ipc_wire_format_roundtrip(false);
    assert_arrow_ipc_wire_format_roundtrip(true);
}

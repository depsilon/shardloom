//! Contract checks for the SQL declaration and durable retry boundary.

use super::*;
use crate::sql_local_source_runtime::native_relational::SQL_BIND_COUNT;

fn sample_job(ws: &TestDir, sql: &str) -> PortableWorkerJob {
    let file = ws.join("sales data.parquet");
    write_parquet_fixture(&file);
    default_job(
        "request",
        "attempt",
        &ws.join("store"),
        sql,
        vec![cohort_input(&file)],
        WorkerRoutingPolicy::PrepareAndReuse,
    )
}

fn execute(job: &PortableWorkerJob) -> Result<PortableWorkerReport> {
    PortableWorker::execute(job, &CancellationToken::default())
}

#[test]
fn portable_worker_binds_original_statement_once_and_prepares_typed_scan() {
    let ws = TestDir::new("single-bind");
    let mut job = sample_job(
        &ws,
        "WITH eligible AS (SELECT id, val FROM OrDeRs WHERE id > 2) SELECT SUM(val) AS total FROM eligible",
    );
    job.inputs[0].path = {
        let new = ws.join("orders 'west' 🗻.parquet");
        fs::rename(&job.inputs[0].path, &new).unwrap();
        new
    };
    let original = job.sql.clone();
    for (n, policy) in [
        WorkerRoutingPolicy::PrepareAndReuse,
        WorkerRoutingPolicy::RequirePrepared,
        WorkerRoutingPolicy::DirectOnly,
    ]
    .into_iter()
    .enumerate()
    {
        job.request_id = format!("once-{n}");
        job.routing_policy = policy;
        SQL_BIND_COUNT.set(0);
        let report = execute(&job).unwrap();
        assert_eq!(SQL_BIND_COUNT.get(), 1);
        assert_eq!(job.sql, original);
        assert_eq!(
            parse_jsonl_rows(&report.inline_payload_bytes.unwrap()),
            [serde_json::json!({"total":70.0})]
        );
        assert!(report.session_peak_reserved_bytes > 0);
        assert_eq!(report.session_final_reserved_bytes, 0);
    }
}

#[test]
fn portable_worker_preserves_quoted_files_and_cte_scope() {
    let ws = TestDir::new("scoped-bindings");
    let mut job = sample_job(
        &ws,
        "WITH orders AS (SELECT id FROM 'orders' WHERE id = 2) SELECT id FROM orders",
    );
    let report = execute(&job).unwrap();
    assert_eq!(
        parse_jsonl_rows(&report.inline_payload_bytes.unwrap()),
        [serde_json::json!({"id":2})]
    );
    job.request_id = "exact-path".into();
    job.sql = format!(
        "SELECT a.id AS id FROM '{}' AS a INNER JOIN orders AS b ON a.id = b.id WHERE b.id = 1",
        job.inputs[0].path.display()
    );
    let report = execute(&job).unwrap();
    assert_eq!(
        parse_jsonl_rows(&report.inline_payload_bytes.unwrap()),
        [serde_json::json!({"id":1})]
    );
    job.request_id = "literal".into();
    job.sql = "SELECT 'FROM orders 🗻' AS tag FROM orders WHERE id = 1".to_string();
    let report = execute(&job).unwrap();
    assert_eq!(
        parse_jsonl_rows(&report.inline_payload_bytes.unwrap()),
        [serde_json::json!({"tag":"FROM orders 🗻"})]
    );
}

#[test]
fn portable_worker_rejects_undeclared_files_before_preparing_or_reading_an_input() {
    let ws = TestDir::new("closed-bindings");
    let other = ws.join("not-declared.parquet");
    write_parquet_fixture(&other);
    let mut job = sample_job(
        &ws,
        &format!(
            "SELECT id FROM orders UNION ALL SELECT id FROM '{}'",
            other.display()
        ),
    );
    for policy in [
        WorkerRoutingPolicy::PrepareAndReuse,
        WorkerRoutingPolicy::DirectOnly,
    ] {
        job.routing_policy = policy;
        assert!(
            execute(&job).is_err_and(|e| e.to_string().contains("undeclared")),
            "{policy:?}"
        );
        assert!(!job.output.durable_root.join("prepared").exists());
        assert!(!job.output.durable_root.join("committed").exists());
    }
    job.inputs[0].path = ws.join("does-not-exist.parquet");
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("undeclared")));
    job.sql = "WITH orders AS (SELECT 1 AS id) SELECT id FROM orders".into();
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("not referenced")));
}

#[test]
fn portable_worker_cannot_turn_a_narrow_preparation_into_a_whole_row() {
    let ws = TestDir::new("narrow-shape");
    let mut job = sample_job(&ws, "SELECT * FROM orders");
    job.inputs[0].prepare_columns = Some(vec!["val".into()]);
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("prepare_columns")));
    assert!(!job.output.durable_root.join("prepared").exists());
    job.sql = "SELECT val FROM orders LIMIT 1".into();
    let report = execute(&job).unwrap();
    assert_eq!(
        parse_jsonl_rows(&report.inline_payload_bytes.unwrap()),
        [serde_json::json!({"val":10})]
    );
    job.routing_policy = WorkerRoutingPolicy::RequirePrepared;
    job.request_id = "wide".into();
    job.sql = "SELECT DISTINCT * FROM orders".into();
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("prepare_columns")));
}

#[test]
fn portable_worker_durable_projection_requires_complete_field_demand() {
    let ws = TestDir::new("narrow-expressions");
    let mut job = sample_job(&ws, "");
    job.inputs[0].prepare_columns = Some(vec!["val".into()]);
    for (i, sql) in [
        "SELECT COLUMNS(*) IS NULL FROM orders",
        "SELECT val FROM orders WHERE NUM_NONNULLS(*) >= 2",
        "SELECT * FROM orders GROUP BY val",
        "SELECT val FROM orders UNION ALL SELECT val FROM orders UNION ALL SELECT * FROM orders LIMIT 0",
        "SELECT val FROM orders UNION ALL SELECT val FROM orders UNION ALL SELECT val FROM orders WHERE EXISTS (SELECT * FROM orders WHERE id > 1)",
        "SELECT val FROM (SELECT * FROM orders) AS o(val)",
        "SELECT val FROM orders ORDER BY id LIMIT 1",
    ].into_iter().enumerate() {
        job.sql = sql.into();
        job.request_id = format!("partial-{i}");
        let result = execute(&job);
        assert!(matches!(&result,Err(err) if err.to_string().contains("prepare_columns")),
            "{sql} returned {result:?}");
        assert!(!job.output.durable_root.join("prepared").exists());
    }

    job.request_id = "count".to_string();
    job.sql = "SELECT COUNT(*) AS n FROM orders WHERE val >= 30".into();
    let report = execute(&job).unwrap();
    assert_eq!(
        parse_jsonl_rows(&report.inline_payload_bytes.unwrap()),
        [serde_json::json!({"n":2})]
    );
    job.request_id = "compound".to_string();
    job.sql = "SELECT val FROM orders WHERE val = 10 UNION ALL SELECT val FROM orders WHERE val = 20 UNION ALL SELECT val FROM orders WHERE val = 30".into();
    job.routing_policy = WorkerRoutingPolicy::RequirePrepared;
    let report = execute(&job).unwrap();
    assert_eq!(
        parse_jsonl_rows(&report.inline_payload_bytes.unwrap()),
        [
            serde_json::json!({"val":10}),
            serde_json::json!({"val":20}),
            serde_json::json!({"val":30})
        ]
    );
}

#[test]
fn portable_worker_repeated_attempt_keeps_original_bytes_and_rejects_changed_job() {
    let ws = TestDir::new("repeated-attempt");
    let mut job = sample_job(&ws, "SELECT id FROM orders ORDER BY id");
    let first = execute(&job).unwrap();
    let store = DurableArtifactStore::new(job.output.durable_root.clone());
    let winner = store.read_committed_manifest(&job.request_id).unwrap();
    job.routing_policy = WorkerRoutingPolicy::DirectOnly;
    let repeated = execute(&job).unwrap();
    assert!(matches!(
        repeated.commit_outcome,
        CommitOutcome::FencedAlreadyCommitted { .. }
    ));
    assert_eq!(first.inline_payload_bytes, repeated.inline_payload_bytes);
    for field in ["statement", "scope", "format", "source"] {
        let mut changed = job.clone();
        changed.attempt_id = field.into();
        match field {
            "statement" => changed.sql = "SELECT val FROM orders ORDER BY val".into(),
            "scope" => changed.authorization_scope_id = "another.tenant".into(),
            "format" => changed.output.format = "parquet".into(),
            _ => {
                let path = ws.join("changed.parquet");
                write_alt_orders_fixture(&path);
                changed.inputs[0].path = path;
            }
        }
        assert!(
            execute(&changed).is_err_and(|e| e.to_string().contains("request identity")),
            "{field}"
        );
        assert_eq!(
            store.read_committed_manifest(&job.request_id).unwrap(),
            winner
        );
    }
    let file = store.resolve_rel_path(&winner.output_rel_path).unwrap();
    let mut bytes = fs::read(&file).unwrap();
    bytes[0] ^= 1;
    fs::write(&file, &bytes).unwrap();
    job.attempt_id = "corrupt".into();
    for cutoff in [0, 65536] {
        job.output.inline_max_bytes = cutoff;
        assert!(execute(&job).is_err_and(|e| e.to_string().contains("corrupted")));
        assert_eq!(fs::read(&file).unwrap(), bytes);
    }
}

#[test]
fn portable_worker_checks_typed_artifact_keys_before_creating_store_entries() {
    let ws = TestDir::new("artifact-identity");
    let root = ws.join("store");
    let store = DurableArtifactStore::new(root.clone());
    let current = DurablePreparedSourceIdentity::current(
        "a".repeat(64),
        7,
        "parquet".into(),
        FloatPolicy::Strict,
        RecursionLimit::default(),
        "tenant".into(),
    )
    .unwrap();
    for bad in [
        DurablePreparedSourceIdentity {
            source_sha256: "B".repeat(64),
            ..current.clone()
        },
        DurablePreparedSourceIdentity {
            source_format: "memory".into(),
            ..current.clone()
        },
        DurablePreparedSourceIdentity {
            source_format: "PARQUET".into(),
            ..current.clone()
        },
        DurablePreparedSourceIdentity {
            source_format: "json".into(),
            source_schema_sha256: Some("0".into()),
            ..current.clone()
        },
        current.clone().with_source_schema(Some("val:int64")),
        DurablePreparedSourceIdentity {
            projected_columns: Some(vec!["x".into(), "x".into()]),
            ..current.clone()
        },
        DurablePreparedSourceIdentity {
            runtime_version: "old".into(),
            ..current.clone()
        },
        DurablePreparedSourceIdentity {
            provider_arrow_version: "old".into(),
            ..current.clone()
        },
        DurablePreparedSourceIdentity {
            provider_vortex_version: "old".into(),
            ..current.clone()
        },
        DurablePreparedSourceIdentity {
            authorization_scope_id: "../other".into(),
            ..current.clone()
        },
        DurablePreparedSourceIdentity {
            float_policy: "unknown".into(),
            ..current.clone()
        },
        DurablePreparedSourceIdentity {
            recursion_limit: 0,
            ..current.clone()
        },
    ] {
        assert!(store.open_validated_prepared(&bad).is_err());
    }
    assert!(!root.exists());
    assert!(store.open_validated_prepared(&current).unwrap().is_none());
}

#[test]
fn portable_worker_prepared_source_is_specific_to_declared_text_schema() {
    let ws = TestDir::new("text-schema");
    let path = ws.join("data.jsonl");
    write_json_and_csv_fixtures(&path, &ws.join("unused.csv"));
    let mut input = cohort_input(&path);
    input.format = "jsonl".into();
    input.schema = Some("id:int64,grp:utf8,val:int64".into());
    let mut job = default_job(
        "text-one",
        "attempt",
        &ws.join("store"),
        "SELECT id FROM orders ORDER BY id",
        vec![input],
        WorkerRoutingPolicy::PrepareAndReuse,
    );
    let first = execute(&job).unwrap();
    job.inputs[0].schema = Some("id:int64,grp:utf8,val:float64".into());
    job.request_id = "text-two".into();
    job.routing_policy = WorkerRoutingPolicy::RequirePrepared;
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("missing")));
    job.routing_policy = WorkerRoutingPolicy::PrepareAndReuse;
    let second = execute(&job).unwrap();
    assert_ne!(first.prepared_artifact_ids, second.prepared_artifact_ids);
    assert_eq!(first.inline_payload_bytes, second.inline_payload_bytes);
}

#[test]
fn portable_worker_authorizes_only_regular_files_and_rejects_ambiguous_names() {
    let ws = TestDir::new("exact-file");
    let mut job = sample_job(&ws, "SELECT id FROM orders");
    let mut second = job.inputs[0].clone();
    second.reference = "ORDERS".to_owned();
    job.inputs.push(second);
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("ambiguous")));
    job.inputs.pop();
    let other = ws.join("another.parquet");
    write_parquet_fixture(&other);
    let file = job.inputs[0].path.clone();
    for (name, format) in [
        ("other.manifest", "parquet"),
        ("other.vortex-manifest", "vortex"),
        ("other.json", "vortex"),
        ("a[0-9].parquet", "parquet"),
    ] {
        let path = ws.join(name);
        fs::copy(&file, &path).unwrap();
        job.inputs[0].format = format.into();
        job.inputs[0].path = path;
        assert!(
            execute(&job).is_err_and(|e| e.to_string().contains("one regular file")),
            "{name}"
        );
    }
    for format in ["iceberg", "hudi", "delta", "memory"] {
        job.inputs[0].format = format.into();
        job.inputs[0].path = file.clone();
        assert!(execute(&job).is_err_and(|e| e.to_string().contains("local file format")));
    }
    let link = ws.join("link.parquet");
    std::os::unix::fs::symlink(&other, &link).unwrap();
    job.inputs = vec![cohort_input(&link)];
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("regular file")));
    assert!(!job.output.durable_root.join("prepared").exists());
    assert!(!job.output.durable_root.join("committed").exists());
}

#[test]
fn portable_worker_admits_one_interpretation_of_each_file_before_any_preparation() {
    let ws = TestDir::new("aliased-files");
    let mut job = sample_job(
        &ws,
        "SELECT a.id AS id FROM orders AS a JOIN pairs AS b ON a.id = b.id ORDER BY a.id",
    );
    let mut alias = job.inputs[0].clone();
    alias.reference = "pairs".into();
    alias.format = "arrow-ipc".into();
    job.inputs.push(alias);
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("conflicting formats")));
    job.inputs[1].format = "PARQUET".into();
    job.inputs[1].schema = Some("val:int64".into());
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("embedded schema")));
    job.inputs[1].schema = None;
    job.inputs[1].expected_sha256 = Some("0".repeat(64));
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("sha256 changed")));
    assert!(!job.output.durable_root.join("prepared").exists());
    job.inputs[1].expected_sha256 = None;
    let report = execute(&job).unwrap();
    assert_eq!(report.prepared_artifact_ids.len(), 2);
    assert_eq!(
        report.prepared_artifact_ids[0],
        report.prepared_artifact_ids[1]
    );
    assert_eq!(report.route_selected, "prepared_and_executed_vortex");
    assert_eq!(
        parse_jsonl_rows(&report.inline_payload_bytes.unwrap()).len(),
        4
    );
    job.routing_policy = WorkerRoutingPolicy::RequirePrepared;
    let retry = execute(&job).unwrap();
    assert_eq!(retry.route_selected, "reused_durable_prepared_vortex");
    assert!(matches!(
        retry.commit_outcome,
        CommitOutcome::FencedAlreadyCommitted { .. }
    ));
}

#[test]
fn portable_worker_pins_each_prepared_generation_once_per_attempt() {
    fn resolve(job: &PortableWorkerJob) -> Result<ResolvedBatch> {
        let (resources, _, _) = validate_job_contract(job)?;
        let cancel = CancellationToken::default();
        let session = ResidentVortexSession::new_with_policies(
            resources.memory_bytes(),
            resources.max_parallelism(),
            job.resources.float_policy,
            job.resources.recursion_limit,
        )?;
        let store = DurableArtifactStore::for_worker(
            job.output.durable_root.clone(),
            session.shared_memory_pool(),
            cancel.clone(),
        );
        let statement = Statement::admit(job, &session, &cancel)?;
        let inputs = validate_inputs(job, &statement.formats, &session, &store, &cancel)?;
        let attempt = store.begin_attempt(&job.request_id, &job.attempt_id)?;
        resolve_or_prepare_inputs(
            job, &store, &attempt, resources, &session, &inputs, &statement, &cancel,
        )
    }
    let ws = TestDir::new("shared-lease");
    let mut job = sample_job(
        &ws,
        "SELECT id FROM orders UNION ALL SELECT id FROM pairs UNION ALL SELECT id FROM copies",
    );
    let store = DurableArtifactStore::new(job.output.durable_root.clone());
    let mut pairs = job.inputs[0].clone();
    pairs.reference = "pairs".into();
    pairs.path = ws.join("restaged.parquet");
    fs::copy(&job.inputs[0].path, &pairs.path).unwrap();
    let mut copies = pairs.clone();
    copies.reference = "copies".into();
    job.inputs.extend([pairs, copies]);
    let first = resolve(&job).unwrap();
    let id = first.prepared_artifact_ids[0].clone();
    assert_eq!(
        first.prepared_artifact_ids,
        [id.clone(), id.clone(), id.clone()]
    );
    let readers = |n| {
        assert_eq!(
            store.reclaim_prepared(&id).unwrap(),
            ReclaimOutcome::ProtectedByRetainedOwners { owner_count: n }
        );
    };
    readers(1);
    job.routing_policy = WorkerRoutingPolicy::RequirePrepared;
    let next = resolve(&job).unwrap();
    assert_eq!(next.prepared_artifact_ids, first.prepared_artifact_ids);
    readers(2);
    drop(first);
    readers(1);
    drop(next);
    assert_eq!(
        store.reclaim_prepared(&id).unwrap(),
        ReclaimOutcome::Reclaimed
    );
    assert!(resolve(&job).is_err_and(|err| err.to_string().contains("missing")));
}

#[test]
fn portable_worker_checks_alias_demand_before_sharing_a_preparation() {
    let ws = TestDir::new("alias-projection");
    let mut job = sample_job(
        &ws,
        "SELECT id AS n FROM orders UNION ALL SELECT val AS n FROM pairs",
    );
    job.inputs[0].prepare_columns = Some(vec!["id".into()]);
    let mut alias = job.inputs[0].clone();
    alias.reference = "pairs".into();
    job.inputs.push(alias);
    assert!(execute(&job).is_err_and(|err| err.to_string().contains("prepare_columns")));
    assert!(!job.output.durable_root.join("committed/request").exists());

    job.inputs[1].prepare_columns = Some(vec!["val".into()]);
    let report = execute(&job).unwrap();
    assert_ne!(
        report.prepared_artifact_ids[0],
        report.prepared_artifact_ids[1]
    );
    assert_eq!(
        parse_jsonl_rows(&report.inline_payload_bytes.unwrap()),
        [1, 2, 3, 4, 10, 20, 30, 40].map(|n| serde_json::json!({"n": n}))
    );
    job.routing_policy = WorkerRoutingPolicy::RequirePrepared;
    job.inputs[1].prepare_columns = Some(vec!["id".into()]);
    assert!(execute(&job).is_err_and(|err| err.to_string().contains("prepare_columns")));
}

#[test]
fn portable_worker_keeps_direct_slots_distinct_from_shared_prepared_slots() {
    let ws = TestDir::new("mix-of-slots");
    let mut job = sample_job(&ws, "SELECT id FROM orders");
    job.inputs[0].prepare_columns = Some(vec!["id".into()]);
    let id = execute(&job).unwrap().prepared_artifact_ids.remove(0);
    job.request_id = "mixed".into();
    job.sql = "SELECT val AS n FROM orders UNION ALL SELECT id AS n FROM pairs UNION ALL SELECT id AS n FROM copies".into();
    job.routing_policy = WorkerRoutingPolicy::ReuseIfCompatible;
    for reference in ["pairs", "copies"] {
        let mut alias = job.inputs[0].clone();
        alias.reference = reference.into();
        job.inputs.push(alias);
    }
    job.inputs[0].prepare_columns = Some(vec!["val".into()]);
    let report = execute(&job).unwrap();
    assert_eq!(report.route_selected, "mixed_prepared_and_direct");
    assert_eq!(report.prepared_artifact_ids, [id.clone(), id]);
    assert_eq!(
        parse_jsonl_rows(&report.inline_payload_bytes.unwrap()),
        [10, 20, 30, 40, 1, 2, 3, 4, 1, 2, 3, 4].map(|n| serde_json::json!({"n": n}))
    );
}

#[test]
fn portable_worker_limits_binding_metadata_before_accessing_source_or_scratch() {
    let ws = TestDir::new("binding-memory");
    let mut job = sample_job(&ws, "SELECT id FROM orders");
    job.inputs[0].path = ws.join("absent.jsonl");
    job.inputs[0].format = "jsonl".into();
    job.inputs[0].schema = Some("x".repeat(131_072));
    job.resources.memory_bytes = 256 * 1024;
    job.resources.spill_buffer_bytes = None;
    let err = execute(&job).unwrap_err();
    assert!(
        matches!(err, ShardLoomError::MemoryReservationDenied { .. }),
        "{err}"
    );
    assert!(!job.output.durable_root.exists());
}

#[test]
fn portable_worker_reordered_bindings_and_relocated_files_keep_the_same_retry_identity() {
    let ws = TestDir::new("rebound-request");
    let mut job = sample_job(
        &ws,
        "SELECT a.id AS id FROM orders AS a JOIN payments AS b ON a.id = b.id ORDER BY a.id",
    );
    let path = ws.join("paid.arrow");
    write_arrow_ipc_fixture(&path);
    let mut paid = cohort_input(&path);
    paid.reference = "payments".into();
    paid.format = "arrow-ipc".into();
    job.inputs.push(paid);
    let initial = execute(&job).unwrap();
    job.inputs.reverse();
    let moved = ws.join("staged-again.arrow");
    fs::rename(&path, &moved).unwrap();
    job.inputs[0].path = moved;
    job.routing_policy = WorkerRoutingPolicy::DirectOnly;
    job.attempt_id = "attempt-2".into();
    let retried = execute(&job).unwrap();
    assert!(matches!(
        retried.commit_outcome,
        CommitOutcome::FencedAlreadyCommitted { .. }
    ));
    assert_eq!(initial.inline_payload_bytes, retried.inline_payload_bytes);
    job.resources.float_policy = FloatPolicy::Extended;
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("request identity")));
}

#[test]
fn portable_worker_never_exposes_a_manifest_redirect_or_an_oversized_manifest() {
    // Exercise the path check independently of accidental-damage detection.
    fn replace(path: &Path, bytes: &[u8]) {
        use sha2::{Digest as _, Sha256};
        fs::write(path, bytes).unwrap();
        fs::write(path.with_extension("sha256"), Sha256::digest(bytes)).unwrap();
    }
    let ws = TestDir::new("manifest-location");
    let job = sample_job(&ws, "SELECT val FROM orders");
    let report = execute(&job).unwrap();
    let store = DurableArtifactStore::new(job.output.durable_root.clone());
    let CommitOutcome::Committed { mut manifest } = report.commit_outcome else {
        panic!("first writer")
    };
    let original = store.resolve_rel_path(&manifest.output_rel_path).unwrap();
    let other = job.output.durable_root.join("other");
    fs::copy(&original, &other).unwrap();
    let manifest_path = job
        .output
        .durable_root
        .join("committed/request/manifest.json");
    let original_manifest = fs::read(&manifest_path).unwrap();
    assert_eq!(
        report.provider_arrow_version,
        shardloom_vortex::UPSTREAM_ARROW_PROVIDER_VERSION
    );
    assert_eq!(
        manifest.provider_arrow_version,
        report.provider_arrow_version
    );
    assert_eq!(
        manifest.provider_vortex_version,
        report.provider_vortex_version
    );
    for field in ["provider_arrow_version", "provider_vortex_version"] {
        let mut stale = serde_json::to_value(&manifest).unwrap();
        stale[field] = "old".into();
        replace(&manifest_path, &serde_json::to_vec(&stale).unwrap());
        assert!(
            store
                .read_committed_manifest("request")
                .is_err_and(|e| e.to_string().contains("invalid committed result manifest"))
        );
    }
    manifest.output_rel_path = "other".to_string();
    replace(&manifest_path, &serde_json::to_vec(&manifest).unwrap());
    assert!(
        store
            .read_committed_manifest("request")
            .is_err_and(|e| e.to_string().contains("invalid committed result manifest"))
    );
    assert!(execute(&job).is_err());
    replace(&manifest_path, &original_manifest);
    let prep = job
        .output
        .durable_root
        .join("prepared")
        .join(&report.prepared_artifact_ids[0]);
    let prep_manifest = prep.join("manifest.json");
    let bytes = fs::read(&prep_manifest).unwrap();
    let mut prepared: DurablePreparedSourceManifest = serde_json::from_slice(&bytes).unwrap();
    let duplicate = job.output.durable_root.join("other.vortex");
    fs::copy(prep.join("data.vortex"), &duplicate).unwrap();
    prepared.artifact_rel_path = "other.vortex".into();
    replace(&prep_manifest, &serde_json::to_vec(&prepared).unwrap());
    assert!(execute(&job).is_err_and(|e| e.to_string().contains("unauthorized prepared artifact")));
    replace(&prep_manifest, &bytes);
    fs::File::create(&manifest_path)
        .unwrap()
        .set_len(crate::object_store_runtime::MAX_OBJECT_STORE_COMMIT_MANIFEST_BYTES + 1)
        .unwrap();
    assert!(
        store
            .read_committed_manifest("request")
            .is_err_and(|e| e.to_string().contains("metadata budget"))
    );
    fs::write(&manifest_path, original_manifest).unwrap();
    fs::remove_file(&original).unwrap();
    std::os::unix::fs::symlink(&other, &original).unwrap();
    assert!(execute(&job).is_err());
    assert_eq!(
        fs::read(&other).unwrap(),
        report.inline_payload_bytes.unwrap()
    );
}

#[test]
fn portable_worker_metadata_damage_cannot_relabel_or_delete_published_results() {
    let ws = TestDir::new("manifest-checksum");
    let job = sample_job(&ws, "SELECT COUNT(id) FROM orders");
    let report = execute(&job).unwrap();
    let store = DurableArtifactStore::new(job.output.durable_root.clone());
    let prep = &report.prepared_artifact_ids[0];
    for (kind, id) in [("committed", &job.request_id), ("prepared", prep)] {
        let dir = job.output.durable_root.join(kind).join(id);
        let path = dir.join("manifest.json");
        let bytes = fs::read(&path).unwrap();
        let mut manifest: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        manifest["rows"] = 99.into();
        fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        assert!(execute(&job).is_err(), "damaged {kind} accepted");
        let reclaim = if kind == "committed" {
            store.reclaim_committed(id)
        } else {
            store.reclaim_prepared(id)
        };
        assert!(reclaim.is_err());
        assert!(path.is_file());
        fs::write(&path, bytes).unwrap();
        assert!(execute(&job).is_ok());
    }
}

#[test]
fn portable_worker_open_preparation_pins_its_owner_until_the_last_reader_drops() {
    let ws = TestDir::new("active-readers");
    let job = sample_job(&ws, "SELECT id FROM orders");
    let report = execute(&job).unwrap();
    let id = &report.prepared_artifact_ids[0];
    let store = DurableArtifactStore::new(job.output.durable_root.clone());
    let file = job
        .output
        .durable_root
        .join("prepared")
        .join(id)
        .join("manifest.json");
    let identity =
        serde_json::from_slice::<DurablePreparedSourceManifest>(&fs::read(file).unwrap())
            .unwrap()
            .identity;
    let open = || store.open_validated_prepared(&identity).unwrap().unwrap();
    let one = open();
    let two = open();
    let external = store
        .acquire_lease(ArtifactKind::Prepared, id, "reader")
        .unwrap();
    assert!(
        store
            .acquire_lease(ArtifactKind::Prepared, id, "reader")
            .is_err()
    );
    assert_eq!(
        store.reclaim_prepared(id).unwrap(),
        ReclaimOutcome::ProtectedByRetainedOwners { owner_count: 3 }
    );
    drop(one);
    drop(external);
    assert_eq!(
        store.reclaim_prepared(id).unwrap(),
        ReclaimOutcome::ProtectedByRetainedOwners { owner_count: 1 }
    );
    assert!(two.vortex_path.is_file());
    drop(two);
    let abandoned = job
        .output
        .durable_root
        .join("owners/prepared")
        .join(id)
        .join("stale.lease");
    fs::write(&abandoned, b"").unwrap();
    assert_eq!(
        store.reclaim_prepared(id).unwrap(),
        ReclaimOutcome::Reclaimed
    );
    assert!(!abandoned.exists());
    assert!(
        store
            .acquire_lease(ArtifactKind::Prepared, id, "reader")
            .is_err()
    );
    assert_eq!(store.reclaim_prepared(id).unwrap(), ReclaimOutcome::Absent);
}

#[test]
fn portable_worker_same_preparation_winner_owns_both_data_and_manifest() {
    let ws = TestDir::new("competing-preparation");
    let job = sample_job(&ws, "SELECT id FROM orders");
    let report = execute(&job).unwrap();
    let id = &report.prepared_artifact_ids[0];
    let store = DurableArtifactStore::new(job.output.durable_root.clone());
    let dir = job.output.durable_root.join("prepared").join(id);
    let manifest: DurablePreparedSourceManifest =
        serde_json::from_slice(&fs::read(dir.join("manifest.json")).unwrap()).unwrap();
    let losing = ws.join("different.vortex");
    let alt = ws.join("different.parquet");
    write_alt_orders_fixture(&alt);
    write_vortex_fixture(&losing, &alt);
    let original = fs::read(dir.join("data.vortex")).unwrap();
    assert_ne!(original, fs::read(&losing).unwrap());
    let winner = store
        .publish_prepared_vortex(&losing, &manifest.identity, 2)
        .unwrap();
    assert_eq!(winner.manifest, manifest);
    assert_eq!(fs::read(winner.vortex_path).unwrap(), original);
    assert!(losing.is_file());
}

#[test]
fn portable_worker_process_exit_releases_owners_and_abandoned_attempts() {
    use std::process::{Command, Stdio};
    const ROOT: &str = "SHARDLOOM_PORTABLE_LEASE_FIXTURE";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = PathBuf::from(root);
        let store = DurableArtifactStore::new(root.clone());
        let lease = store
            .acquire_lease(ArtifactKind::Committed, "request", "reader")
            .unwrap();
        let attempt = store.begin_attempt("request", "lost").unwrap();
        fs::write(attempt.spill_dir().join("partial"), b"abandoned").unwrap();
        fs::write(root.join("ready"), b"").unwrap();
        let mut release = String::new();
        std::io::stdin().read_line(&mut release).unwrap();
        assert_eq!(release, "exit\n");
        // Simulate process loss without running either Rust destructor.
        std::mem::forget((lease, attempt));
        return;
    }

    let ws = TestDir::new("lost-worker");
    let job = sample_job(&ws, "SELECT val FROM orders");
    let report = execute(&job).unwrap();
    let root = &job.output.durable_root;
    let store = DurableArtifactStore::new(root.clone());
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", std::thread::current().name().unwrap()])
        .env(ROOT, root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !root.join("ready").exists() {
        if child.try_wait().unwrap().is_some() || Instant::now() > deadline {
            let _ = child.kill();
            panic!("owner did not start: {:?}", child.wait_with_output());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let protected = store.reclaim_committed("request");
    let busy = store.begin_attempt("request", "lost");
    let payload = store.read_committed_manifest("request");
    std::io::Write::write_all(&mut child.stdin.take().unwrap(), b"exit\n").unwrap();
    let ended = child.wait_with_output().unwrap();
    assert!(ended.status.success(), "{ended:?}");
    assert_eq!(
        protected.unwrap(),
        ReclaimOutcome::ProtectedByRetainedOwners { owner_count: 1 }
    );
    assert!(busy.is_err());
    assert_eq!(
        payload.unwrap().output_bytes,
        report.inline_payload_bytes.unwrap().len() as u64
    );
    let fresh = store.begin_attempt("request", "lost").unwrap();
    assert!(!fresh.spill_dir().join("partial").exists());
    assert!(store.begin_attempt("request", "lost").is_err());
    drop(fresh);
    let replacement = store
        .acquire_lease(ArtifactKind::Committed, "request", "reader")
        .unwrap();
    drop(replacement);
    assert_eq!(
        store.reclaim_committed("request").unwrap(),
        ReclaimOutcome::Reclaimed
    );
}

#[test]
fn portable_worker_expired_staging_and_wrong_entry_identity_stay_isolated() {
    let ws = TestDir::new("lost-staging");
    let job = sample_job(&ws, "SELECT id FROM orders LIMIT 1");
    let root = &job.output.durable_root;
    let abandoned = root.join("committed/.staging-request");
    let other = root.join("committed/.staging-peer");
    for dir in [&abandoned, &other] {
        fs::create_dir_all(dir).unwrap();
        fs::write(dir.join("partial"), b"incomplete").unwrap();
    }
    let report = execute(&job).unwrap();
    assert!(!abandoned.exists());
    assert!(other.join("partial").exists());
    let store = DurableArtifactStore::new(root.clone());
    let id = &report.prepared_artifact_ids[0];
    for (kind, parent, key) in [
        (ArtifactKind::Prepared, "prepared", id.as_str()),
        (ArtifactKind::Committed, "committed", "request"),
    ] {
        let old = root.join(parent).join(key);
        let alias = root.join(parent).join("wrong");
        fs::rename(&old, &alias).unwrap();
        assert!(store.acquire_lease(kind, "wrong", "reader").is_err());
        let reclaim = match kind {
            ArtifactKind::Prepared => store.reclaim_prepared("wrong"),
            ArtifactKind::Committed => store.reclaim_committed("wrong"),
        };
        assert!(reclaim.is_err());
        assert!(alias.join("manifest.json").is_file());
        fs::rename(alias, old).unwrap();
    }
    assert!(store.read_committed_manifest("request").is_ok());
}

#[test]
fn portable_worker_materialization_preserves_values_and_bound_output_schema() {
    let ws = TestDir::new("prepare-output-schema");
    let mut job = sample_job(&ws, "");
    let parquet = job.inputs[0].path.clone();
    let ipc = ws.join("input.arrow");
    write_arrow_ipc_fixture(&ipc);
    let vortex = ws.join("input.vortex");
    write_vortex_fixture(&vortex, &parquet);
    let jsonl = ws.join("input.jsonl");
    write_json_and_csv_fixtures(&jsonl, &ws.join("unused.csv"));
    for (format, path, schema) in [
        ("parquet", parquet, None),
        ("arrow-ipc", ipc, None),
        ("vortex", vortex, None),
        ("jsonl", jsonl, Some("id:int64,grp:utf8,val:int64".into())),
    ] {
        let input = &mut job.inputs[0];
        input.path = path;
        input.format = format.into();
        input.schema = schema;
        for (i, sql) in [
            "SELECT id, grp, val FROM orders ORDER BY id",
            "SELECT SUM(val), COUNT(id), MIN(grp) FROM orders",
            "SELECT SUM(val) FROM orders",
            "SELECT SUM(val) AS s FROM orders WHERE id > 100",
            "SELECT id, val FROM orders WHERE id > 100",
            "SELECT grp, SUM(val) FROM orders GROUP BY grp ORDER BY grp",
            "SELECT o.id, o.val FROM orders AS o ORDER BY o.id LIMIT 2",
        ]
        .into_iter()
        .enumerate()
        {
            let mut reference = None;
            for (j, route) in [
                WorkerRoutingPolicy::DirectOnly,
                WorkerRoutingPolicy::PrepareAndReuse,
                WorkerRoutingPolicy::RequirePrepared,
            ]
            .into_iter()
            .enumerate()
            {
                job.sql = sql.into();
                job.request_id = format!("check-{format}-{i}-{j}");
                job.routing_policy = route;
                let report =
                    execute(&job).unwrap_or_else(|e| panic!("{format} {route:?} {sql} failed {e}"));
                let fields = report
                    .written_fields
                    .into_iter()
                    .collect::<BTreeMap<_, _>>();
                let actual = (
                    fields["result_schema_json"].clone(),
                    fields["result_schema_format"].clone(),
                    fields["output_row_count"].clone(),
                    report.inline_payload_bytes.unwrap(),
                );
                if let Some(expected) = &reference {
                    assert_eq!(&actual, expected, "{format} {route:?} {sql}");
                } else {
                    reference = Some(actual);
                }
            }
        }
    }
}

#[test]
fn portable_worker_all_writers_persist_the_native_schema_and_replay_only_the_winning_bytes() {
    use crate::native::portable_worker_store::hex_digest;
    use sha2::{Digest as _, Sha256};
    let ws = TestDir::new("writer-evidence");
    let mut job = sample_job(&ws, "SELECT id, grp FROM orders WHERE val > 10 ORDER BY id");
    let store = DurableArtifactStore::new(job.output.durable_root.clone());
    for format in [
        "vortex",
        "parquet",
        "arrow-ipc",
        "json",
        "jsonl",
        "csv",
        "avro",
        "orc",
    ] {
        job.request_id = format!("out-{format}");
        job.output.format = format.into();
        job.routing_policy = WorkerRoutingPolicy::DirectOnly;
        job.attempt_id = "initial".into();
        let initial = execute(&job).unwrap_or_else(|e| panic!("{format} failed {e}"));
        let CommitOutcome::Committed { manifest } = initial.commit_outcome else {
            panic!("missing winner for {format}");
        };
        assert_eq!(manifest.rows, 3);
        let schema = writer_schema(&initial.written_fields).unwrap();
        assert_eq!(
            manifest.result_schema_sha256,
            hex_digest(&Sha256::digest(schema.as_bytes()))
        );
        let path = store.resolve_rel_path(&manifest.output_rel_path).unwrap();
        let data = fs::read(&path).unwrap();
        assert_eq!(manifest.output_bytes, data.len() as u64);
        assert_eq!(manifest.output_sha256, hex_digest(&Sha256::digest(&data)));
        job.routing_policy = WorkerRoutingPolicy::PrepareAndReuse;
        job.attempt_id = "again".into();
        let retry = execute(&job).unwrap_or_else(|e| panic!("{format} retry failed {e}"));
        let CommitOutcome::FencedAlreadyCommitted {
            manifest: winner, ..
        } = retry.commit_outcome
        else {
            panic!("unexpected second writer for {format}");
        };
        assert_eq!(winner, manifest);
        assert_eq!(writer_schema(&retry.written_fields).unwrap(), schema);
        assert_eq!(retry.inline_payload_bytes, initial.inline_payload_bytes);
        assert_eq!(
            store.read_committed_manifest(&job.request_id).unwrap(),
            manifest
        );
        assert_eq!(fs::read(path).unwrap(), data);
    }
}

#[test]
fn portable_worker_interrupted_publication_leaves_no_partial_result() {
    use shardloom_exec::live_memory::LiveMemoryPool;
    let ws = TestDir::new("interrupted-publish");
    let root = ws.join("store");
    let file = ws.join("stage");
    fs::write(&file, vec![b'a'; 131_072]).unwrap();
    let key = "0".repeat(64);
    let stage = || StagedResult {
        request_id: "request",
        request_sha256: &key,
        attempt_id: "retry",
        staged_output_path: &file,
        output_format: "jsonl",
        result_schema_json: "{}",
        rows: 1,
        route_selected: "direct_source".to_owned(),
        prepared_artifact_ids: vec![],
    };
    let cancel = CancellationToken::default();
    let tiny = LiveMemoryPool::new(256).unwrap();
    let denied = DurableArtifactStore::for_worker(root.clone(), tiny.clone(), cancel.clone());
    assert!(denied.commit_attempt_output(stage(), 0).is_err());
    assert_eq!(tiny.snapshot().reserved_bytes, 0);
    assert!(
        fs::read_dir(root.join("committed"))
            .unwrap()
            .next()
            .is_none()
    );
    assert!(file.is_file());
    let pool = LiveMemoryPool::new(65_536).unwrap();
    let store = DurableArtifactStore::for_worker(root.clone(), pool.clone(), cancel.clone());
    let (outcome, inline) = store.commit_attempt_output(stage(), u64::MAX).unwrap();
    assert!(matches!(outcome, CommitOutcome::Committed { .. }));
    assert!(inline.is_none());
    assert_eq!(pool.snapshot().peak_reserved_bytes, 65_536);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
    let manifest = store.read_committed_manifest("request").unwrap();
    assert_eq!(manifest.output_bytes, 131_072);
    for changed in [
        StagedResult { rows: 2, ..stage() },
        StagedResult {
            result_schema_json: "[]",
            ..stage()
        },
    ] {
        assert!(store.commit_attempt_output(changed, 0).is_err());
    }
    cancel.cancel();
    assert!(store.commit_attempt_output(stage(), 0).is_err());
    let fresh = DurableArtifactStore::new(root);
    assert_eq!(fresh.read_committed_manifest("request").unwrap(), manifest);
}

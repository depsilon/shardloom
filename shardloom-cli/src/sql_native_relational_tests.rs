use super::super::{bytes_to_hex, parse_predicate, parse_sql_local_source_statement};
use super::*;
use serde_json::{Value, json};
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_vortex::resident_session::ResidentVortexSession;
use std::{
    fs,
    path::{Path, PathBuf},
};

#[path = "sql_native_relational_aggregate_expression_tests.rs"]
mod aggregate_expression_tests;
#[path = "sql_native_relational_aggregate_filter_tests.rs"]
mod aggregate_filter_tests;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "sql_canonical_plan_lowering_tests.rs"]
mod canonical_plan_lowering_tests;
#[path = "sql_native_relational_dynamic_tests.rs"]
mod dynamic_tests;
#[path = "sql_canonical_grouped_projection_tests.rs"]
mod grouped_projection;
#[path = "sql_native_relational_grouping_tests.rs"]
mod grouping_tests;
#[path = "sql_native_relational_memory_tests.rs"]
mod memory_tests;
#[path = "sql_native_relational_prepared_sampling_tests.rs"]
mod prepared_sampling_tests;
#[path = "sql_native_relational_retained_tests.rs"]
mod retained_tests;
#[path = "sql_native_relational_scalar_tests.rs"]
mod scalar_tests;
#[path = "sql_native_relational_statistical_tests.rs"]
mod statistical_tests;
#[path = "sql_native_relational_unary_tests.rs"]
mod unary_tests;
#[path = "sql_native_relational_window_frame_tests.rs"]
mod window_frame_tests;
#[path = "sql_native_workload_tests.rs"]
mod workload_tests;

#[test]
fn canonical_bound_parameters_and_inputs_execute_through_declaration() {
    use crate::native::NativeRelationDeclaration;
    use shardloom_core::{ExecutionResourceOrigin, ExecutionResources, ScalarValue};
    use std::{collections::BTreeMap, sync::Arc};

    let left = Arc::new(
        NativeRelationDeclaration::sql(
            "SELECT 1 AS k, 10 AS v UNION ALL SELECT 2 AS k, 20 AS v",
            vec![],
        )
        .unwrap(),
    );
    let mid = Arc::new(
        NativeRelationDeclaration::sql(
            "SELECT 1 AS k, 100 AS m UNION ALL SELECT 2 AS k, 200 AS m",
            vec![],
        )
        .unwrap(),
    );
    let right = Arc::new(
        NativeRelationDeclaration::sql(
            "SELECT 1 AS k, 5 AS w UNION ALL SELECT 3 AS k, 9 AS w",
            vec![],
        )
        .unwrap(),
    );
    let sql = "SELECT l.k AS k, l.v + m.m + r.w AS total \
               FROM left_in AS l \
               INNER JOIN mid_in AS m ON l.k = m.k \
               INNER JOIN right_in AS r ON r.k = m.k \
               WHERE l.v >= :min_v";
    let decl = NativeRelationDeclaration::sql_with_parameters(
        sql,
        vec![
            ("left_in".into(), left),
            ("mid_in".into(), mid),
            ("right_in".into(), right),
        ],
        BTreeMap::from([("min_v".into(), ScalarValue::Int64(5))]),
    )
    .unwrap();

    let resources =
        ExecutionResources::from_bytes(64 << 20, 2, ExecutionResourceOrigin::Context).unwrap();
    let session = ResidentVortexSession::new(64 << 20, 2).unwrap();
    let token = CancellationToken::default();
    let (prepared, _) = decl
        .prepare(resources, &session, &[], None, &token)
        .unwrap();
    let rows: Vec<Value> = prepared
        .collect_jsonl(&token)
        .unwrap()
        .result_jsonl
        .value()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(rows, vec![json!({"k": 1, "total": 115})]);
}

fn try_prepare_file_sql(
    statement: &str,
) -> NativeResult<(ResidentVortexSession, PreparedVortexRelational)> {
    use crate::native::{SqlSource, SqlSourceBinding, prepare_sql};
    use shardloom_core::{ExecutionResourceOrigin, ExecutionResources};

    let resources =
        ExecutionResources::from_bytes(64 << 20, 2, ExecutionResourceOrigin::Context).unwrap();
    let session = ResidentVortexSession::new(64 << 20, 2).unwrap();
    let bindings: Vec<SqlSourceBinding> = source_leaves(statement)?
        .into_iter()
        .map(|leaf| {
            let path_str = leaf.path.to_string_lossy().into_owned();
            let format = if path_str.ends_with(".parquet") {
                "parquet"
            } else {
                "vortex"
            };
            SqlSourceBinding {
                reference: path_str,
                source: SqlSource::File {
                    format: format.to_string(),
                    schema: None,
                },
            }
        })
        .collect();
    let prepared = prepare_sql(
        statement,
        resources,
        &session,
        &bindings,
        &CancellationToken::default(),
    )?;
    Ok((session, prepared))
}

fn fixture() -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../shardloom-vortex/tests/fixtures/local_primitive_struct_five.vortex")
        .display()
        .to_string()
}

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "shardloom-sql-composition-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn verify(statement: &str, expected: &Value) {
    verify_with_source_opens(statement, expected, 1);
}

fn verify_with_source_opens(statement: &str, expected: &Value, source_opens: u64) {
    let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
        .expect("explicit fixture allocation");
    policy.resource_envelope.memory_budget_bytes = 32 << 20;
    let prepared = prepare(statement, policy, |path| {
        DatasetUri::new(path.path.to_string_lossy().into_owned())
    })
    .unwrap_or_else(|error| panic!("{statement}: {error}"));
    assert_eq!(prepared.snapshot().prepared_source_opens, source_opens);
    for execution in 1..=2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
        let rows = result
            .result_jsonl
            .value()
            .lines()
            .map(|row| serde_json::from_str::<Value>(row).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(json!(rows), *expected, "{statement}");
        assert_eq!(result.execution.runtime.prepared_source_opens, source_opens);
        assert_eq!(result.execution.runtime.completed_executions, execution);
    }
}

#[test]
fn native_relational_sql_group_ordinals_bind_selected_constants_and_columns() {
    let source = fixture();
    verify(
        &format!(
            "SELECT 1,value,COUNT(*) AS n FROM '{source}' GROUP BY 1,2 ORDER BY value LIMIT 2"
        ),
        &json!([{"literal_1":1,"value":1,"n":1},{"literal_1":1,"value":2,"n":1}]),
    );
    for ordinal in ["0", "4", "3"] {
        assert!(
            parsed_native_query(&format!(
                "SELECT 1,value,COUNT(*) AS n FROM '{source}' GROUP BY {ordinal}"
            ))
            .is_err()
        );
    }
}

#[test]
fn native_relational_sql_correlated_having_retains_outer_parameters_after_grouping() {
    let source = fixture();
    for predicate in [
        format!(
            "value IN (SELECT value FROM '{source}' GROUP BY value HAVING count(*)=1 AND value=outer.value AND min(metric)<=outer.metric ORDER BY value DESC LIMIT 1)"
        ),
        format!(
            "(value,metric) IN (SELECT value,metric FROM '{source}' GROUP BY value,metric HAVING count(*)=1 AND value=outer.value AND min(metric)<=outer.metric ORDER BY value DESC LIMIT 1)"
        ),
        format!(
            "EXISTS (SELECT value FROM '{source}' GROUP BY value HAVING count(*)=1 AND value=outer.value AND min(metric)<=outer.metric ORDER BY value DESC LIMIT 1)"
        ),
        format!(
            "value >= ALL (SELECT value FROM '{source}' GROUP BY value HAVING value=outer.value ORDER BY value DESC LIMIT 1)"
        ),
    ] {
        verify(
            &format!("SELECT value FROM '{source}' WHERE {predicate} ORDER BY value ASC LIMIT 2"),
            &json!([{"value":1},{"value":2}]),
        );
    }
    verify(
        &format!(
            "SELECT zero FROM (SELECT 0 AS zero FROM '{source}' LIMIT 1) AS input WHERE EXISTS (SELECT count(*) AS n FROM '{source}' WHERE value>999 HAVING count(*)=outer.zero LIMIT 1) LIMIT 1"
        ),
        &json!([{"zero":0}]),
    );
}

#[test]
fn native_relational_sql_division_checks_only_evaluated_rows() {
    let source = fixture();
    for statement in [
        format!("SELECT value / 0 AS broken FROM '{source}' LIMIT 2"),
        format!("SELECT value FROM '{source}' WHERE value / 0 > 1 LIMIT 2"),
    ] {
        let prepared = prepare(
            &statement,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                .expect("explicit fixture allocation"),
            |path| DatasetUri::new(path.path.to_string_lossy().into_owned()),
        )
        .unwrap();
        assert!(
            prepared
                .collect_jsonl(&CancellationToken::default())
                .err()
                .expect("nonempty division by zero must fail")
                .to_string()
                .contains("division by zero")
        );
    }
    verify(
        &format!("SELECT value / 0 AS safe FROM '{source}' LIMIT 0"),
        &json!([]),
    );
    verify(
        &format!(
            "SELECT CASE WHEN value>0 THEN value ELSE value/0 END AS safe FROM '{source}' LIMIT 2"
        ),
        &json!([{"safe":1},{"safe":2}]),
    );
}

#[test]
fn native_relational_sql_nested_constructors_share_complete_projection() {
    let source = fixture();
    verify(
        &format!(
            "SELECT value,ARRAY[1,2,NULL] AS items,STRUCT(value,metric) AS payload FROM '{source}' ORDER BY value LIMIT 2"
        ),
        &json!([
            {"value":1,"items":[1,2,null],"payload":{"value":1,"metric":10}},
            {"value":2,"items":[1,2,null],"payload":{"value":2,"metric":20}}
        ]),
    );
}

#[test]
fn native_relational_sql_column_null_selection_preserves_values_and_bind_errors() {
    let source = fixture();
    verify(
        &format!(
            "SELECT value,CASE WHEN value=1 THEN metric ELSE value END AS chosen,value>=2 AS matched,NULLIF(value,value) AS erased,COALESCE(value,metric) AS restored FROM (SELECT * FROM '{source}' LIMIT 2) AS input"
        ),
        &json!([
            {"value":1,"chosen":10,"matched":false,"erased":null,"restored":1},
            {"value":2,"chosen":2,"matched":true,"erased":null,"restored":2},
        ]),
    );
    verify(
        &format!(
            "SELECT value,COALESCE(value,metric) AS chosen,NULLIF(value,value) AS erased,NULLIF(value,metric) AS original FROM '{source}' LIMIT 2"
        ),
        &json!([
            {"value":1,"chosen":1,"erased":null,"original":1},
            {"value":2,"chosen":2,"erased":null,"original":2},
        ]),
    );
    let statement = format!("SELECT COALESCE(value,absent) AS chosen FROM '{source}' LIMIT 0");
    assert!(
        prepare(
            &statement,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                .expect("explicit fixture allocation"),
            |path| DatasetUri::new(path.path.to_string_lossy().into_owned())
        )
        .is_err()
    );
    let statement = "SELECT COALESCE(first,second) AS chosen FROM '/missing/native.vortex' LIMIT 0";
    assert_eq!(source_count(statement).unwrap(), 1);
}

#[test]
fn native_relational_sql_trailing_offset_preserves_order_and_empty_binding() {
    let source = fixture();
    verify(
        &format!("SELECT value FROM '{source}' ORDER BY value DESC LIMIT 2 OFFSET 1"),
        &json!([{"value":4},{"value":3}]),
    );
    verify(
        &format!("SELECT value FROM '{source}' ORDER BY value DESC LIMIT 2 OFFSET 99"),
        &json!([]),
    );
    verify(
        &format!("SELECT value FROM '{source}' ORDER BY value DESC LIMIT 0 OFFSET 1"),
        &json!([]),
    );
    assert_eq!(
        source_count("SELECT value FROM '/missing/offset.vortex' LIMIT 1 OFFSET 2").unwrap(),
        1
    );
    for suffix in ["OFFSET -1", "OFFSET 1.5", "OFFSET 1 OFFSET 2"] {
        assert!(
            parsed_native_query(&format!("SELECT value FROM '{source}' LIMIT 2 {suffix}")).is_err()
        );
    }
    assert!(
        prepare(
            &format!("SELECT absent FROM '{source}' LIMIT 0 OFFSET 1"),
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                .expect("explicit fixture allocation"),
            |path| DatasetUri::new(path.path.to_string_lossy().into_owned())
        )
        .is_err()
    );
}

#[test]
fn native_relational_sql_wildcard_edits_resolve_the_immediate_input_once() {
    let source = fixture();
    verify(
        &format!("SELECT * RENAME (value AS metric, metric AS value) FROM '{source}' LIMIT 2"),
        &json!([{"metric":1,"value":10},{"metric":2,"value":20}]),
    );
    verify(
        &format!(
            "SELECT * EXCLUDE (metric) FROM (SELECT * RENAME (value AS first_key) FROM '{source}' LIMIT 2) AS renamed ORDER BY first_key DESC"
        ),
        &json!([{"first_key":2},{"first_key":1}]),
    );
    verify(
        &format!(
            "SELECT SUM(adjusted) AS total FROM (SELECT * RENAME (metric AS adjusted) FROM '{source}' LIMIT 2) AS scaled WHERE adjusted > 5"
        ),
        &json!([{"total":30.0}]),
    );
    for modifier in [
        "RENAME (value AS metric)",
        "RENAME (missing AS key)",
        "RENAME (value AS key,metric AS key)",
        "RENAME (value AS first,value AS second)",
        "RENAME (metric alias)",
        "RENAME (metric + value AS key)",
        "RENAME ()",
        "EXCLUDE (value,metric)",
        "EXCLUDE (missing)",
        "EXCLUDE (value,value)",
        "EXCLUDE (value AS key)",
        "EXCLUDE ()",
        "EXCLUDE (value) RENAME (metric AS key)",
        "REPLACE OR ADD (* EXCLUDE (value))",
    ] {
        let sql = format!("SELECT * {modifier} FROM '{source}' LIMIT 0");
        assert!(
            prepare(
                &sql,
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4).unwrap(),
                |path| DatasetUri::new(path.path.to_string_lossy().into_owned()),
            )
            .is_err(),
            "accepted {modifier}"
        );
    }
}

#[test]
fn native_relational_sql_replace_or_add_binds_the_previous_schema() {
    let source = fixture();
    verify(
        &format!(
            "SELECT * REPLACE OR ADD (value + 10 AS value,value + 1 AS original_plus_one) FROM '{source}' LIMIT 2"
        ),
        &json!([{"value":11,"metric":10,"original_plus_one":2},{"value":12,"metric":20,"original_plus_one":3}]),
    );
    verify(
        &format!(
            "SELECT * REPLACE OR ADD (value + 1 AS value) FROM (SELECT * REPLACE OR ADD (value * 2 AS value) FROM '{source}') AS doubled LIMIT 2"
        ),
        &json!([{"value":3,"metric":10},{"value":5,"metric":20}]),
    );
    let prepared = prepare(
        &format!(
            "SELECT * REPLACE OR ADD (value + 1 AS a) FROM (SELECT value AS a,value AS b FROM '{source}') AS renamed"
        ),
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
        |path| DatasetUri::new(path.path.to_string_lossy().into_owned()),
    );
    assert!(
        prepared
            .err()
            .expect("unknown input must fail even when replaced")
            .to_string()
            .contains("not present")
    );
    for projection in [
        "value",
        "*",
        "value AS x,value AS x",
        "SUM(value) AS total",
        "ROW_NUMBER() OVER (ORDER BY value) AS rn",
    ] {
        assert!(
            source_count(&format!(
                "SELECT * REPLACE OR ADD ({projection}) FROM 'missing.vortex'"
            ))
            .is_err(),
            "{projection}"
        );
    }
}

#[test]
fn native_relational_sql_derived_stages_preserve_limit_and_join_order() {
    let source = fixture();
    verify(
        &format!(
            "SELECT value FROM (SELECT value FROM '{source}' ORDER BY value DESC LIMIT 2) AS q WHERE value < 5"
        ),
        &json!([{"value":4}]),
    );
    verify(
        &format!(
            "SELECT l.value AS n,r.value AS m FROM (SELECT value FROM '{source}' ORDER BY value DESC LIMIT 2) AS l LEFT JOIN (SELECT value FROM '{source}' WHERE value < 5) AS r ON l.value = r.value ORDER BY n ASC"
        ),
        &json!([{"n":4,"m":4},{"n":5,"m":null}]),
    );
    verify(
        &format!(
            "SELECT q.n FROM (SELECT l.value AS n FROM '{source}' AS l JOIN '{source}' AS r ON l.value = r.value WHERE r.value > 3) AS q ORDER BY q.n DESC"
        ),
        &json!([{"q.n":5},{"q.n":4}]),
    );
}

#[test]
fn native_relational_sql_derived_windows_aggregates_and_set_branches_compose() {
    let source = fixture();
    verify(
        &format!(
            "SELECT value FROM '{source}' WHERE EXISTS (SELECT 1 FROM (SELECT value FROM '{source}' ORDER BY value DESC LIMIT 2) AS q WHERE value = outer.value) ORDER BY value ASC"
        ),
        &json!([{"value":4},{"value":5}]),
    );
    verify(
        &format!(
            "SELECT value FROM '{source}' WHERE value IN (SELECT value FROM (SELECT * FROM (SELECT value FROM '{source}' LIMIT 1) AS a UNION ALL SELECT * FROM (SELECT value FROM '{source}' ORDER BY value DESC LIMIT 1) AS b) AS combined) ORDER BY value ASC"
        ),
        &json!([{"value":1},{"value":5}]),
    );
    verify(
        &format!(
            "SELECT value FROM (SELECT value, ROW_NUMBER() OVER (ORDER BY value DESC) AS rn FROM '{source}') AS ranked WHERE rn <= 2 ORDER BY value ASC"
        ),
        &json!([{"value":4},{"value":5}]),
    );
    verify(
        &format!(
            "SELECT total FROM (SELECT SUM(value) AS total FROM (SELECT value FROM '{source}' LIMIT 3) AS first_rows) AS totals WHERE total > 5.0"
        ),
        &json!([{"total":6.0}]),
    );
    verify(
        &format!(
            "SELECT value FROM (SELECT value FROM (SELECT value FROM '{source}' ORDER BY value DESC LIMIT 2) AS a UNION ALL SELECT value FROM (SELECT value FROM '{source}' LIMIT 2) AS b) AS combined WHERE value != 4"
        ),
        &json!([{"value":5},{"value":1},{"value":2}]),
    );
    verify(
        &format!(
            "SELECT value FROM '{source}' WHERE value IN (SELECT value FROM (SELECT value FROM '{source}' ORDER BY value DESC LIMIT 2) AS q) ORDER BY value ASC"
        ),
        &json!([{"value":4},{"value":5}]),
    );
}

#[test]
fn native_relational_sql_derived_discovery_and_binding_are_scope_aware() {
    let statement = "SELECT x.value FROM (SELECT value FROM 'missing-a.vortex' UNION ALL SELECT value FROM 'missing-b.vortex') AS x WHERE value IN (SELECT value FROM (SELECT value FROM 'missing-c.vortex') AS y)";
    assert_eq!(source_count(statement).unwrap(), 3);
    let source = fixture();
    for (sql, message) in [
        (
            format!("SELECT * FROM (SELECT value AS renamed FROM '{source}') AS q WHERE value > 0"),
            "not present",
        ),
        (
            format!("SELECT value FROM '{source}' AS l JOIN '{source}' AS r ON l.value = r.value"),
            "ambiguous",
        ),
        (
            format!(
                "SELECT l.value FROM (SELECT l.value AS n FROM '{source}' AS l JOIN '{source}' AS r ON l.value = r.value) AS q"
            ),
            "not present",
        ),
    ] {
        let error = prepare(
            &sql,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                .expect("explicit fixture allocation"),
            |path| DatasetUri::new(path.path.to_string_lossy().into_owned()),
        )
        .err()
        .expect("invalid scope must fail");
        assert!(error.to_string().contains(message), "{sql}: {error}");
    }
}

fn successful_derived_relational_retained_memory(
    policy: VortexLocalPrimitiveExecutionPolicy,
    prepare_in: impl FnOnce(&ResidentVortexSession) -> PreparedVortexRelational,
) -> (u64, u64) {
    let session = ResidentVortexSession::new(
        policy.resource_envelope.memory_budget_bytes,
        policy.max_parallelism,
    )
    .unwrap();
    let memory = session.shared_memory_pool();
    let prepared = prepare_in(&session);
    let cold_reserved = prepared.snapshot().memory.reserved_bytes;
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(result.execution.output_columns, ["value"]);
    assert_eq!(result.execution.output_rows, 2);
    drop(result);
    let cache = prepared.snapshot().source_segment_cache.unwrap();
    assert!(cache.retained_entries > 0);
    assert!(cache.retained_capacity_bytes > 0);
    let reserved = derived_relational_source_reservation(&prepared);
    drop(prepared);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    (cold_reserved, reserved)
}

fn derived_relational_source_reservation(prepared: &PreparedVortexRelational) -> u64 {
    let snapshot = prepared.snapshot();
    let cache = snapshot.source_segment_cache.unwrap();
    assert!(!cache.counters_overflowed);
    snapshot
        .memory
        .reserved_bytes
        .checked_sub(cache.table_reserved_bytes)
        .and_then(|bytes| bytes.checked_sub(cache.retained_capacity_bytes))
        .expect("every cache-owned byte remains charged to the session")
}

fn assert_failed_derived_relational_reservation(
    prepared: &PreparedVortexRelational,
    reserved: u64,
) {
    let snapshot = prepared.snapshot();
    let cache = snapshot.source_segment_cache.unwrap();
    assert_eq!(cache.retained_entries, 0);
    assert_eq!(cache.table_reserved_bytes, 0);
    assert_eq!(cache.retained_capacity_bytes, 0);
    assert_eq!(snapshot.memory.reserved_bytes, reserved);
}

#[test]
fn native_relational_sql_derived_cancellation_consumer_failure_and_generation_cleanup() {
    let directory = TestDirectory::new();
    let left = directory.0.join("left.vortex");
    let right = directory.0.join("right.vortex");
    fs::copy(fixture(), &left).unwrap();
    fs::copy(fixture(), &right).unwrap();
    let sql = format!(
        "SELECT value FROM (SELECT l.value AS value FROM (SELECT value FROM '{}' LIMIT 2) AS l JOIN (SELECT value FROM '{}') AS r ON l.value = r.value) AS q",
        left.display(),
        right.display()
    );
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
        .expect("explicit fixture allocation");
    let prepare_in = |session: &ResidentVortexSession| {
        prepare_in_session(
            &sql,
            policy,
            session,
            |_| Ok(()),
            |path, _| {
                DatasetUri::new(path.path.to_string_lossy().into_owned()).map(|uri| vec![uri])
            },
            &CancellationToken::default(),
        )
        .unwrap()
    };
    // A successful cold execution independently establishes retained lazy file
    // metadata after accounting for its published segment cache. Failed calls
    // must retain exactly the metadata baseline and publish no cached segments.
    // Neither path may retain credit after teardown.
    let (cold_reserved, reserved) =
        successful_derived_relational_retained_memory(policy, prepare_in);

    let session = ResidentVortexSession::new(
        policy.resource_envelope.memory_budget_bytes,
        policy.max_parallelism,
    )
    .unwrap();
    let memory = session.shared_memory_pool();
    let prepared = prepare_in(&session);
    assert_eq!(prepared.snapshot().prepared_source_opens, 2);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, cold_reserved);
    let pre_cancel = CancellationToken::default();
    pre_cancel.cancel();
    assert!(prepared.collect_jsonl(&pre_cancel).is_err());
    assert_eq!(prepared.snapshot().memory.reserved_bytes, cold_reserved);
    let mut consumed = false;
    let failure = prepared
        .for_each_batch(&CancellationToken::default(), |_, _| {
            consumed = true;
            Err(unsupported_sql_error("test consumer failed"))
        })
        .err()
        .unwrap();
    assert!(consumed && failure.to_string().contains("test consumer failed"));
    assert_failed_derived_relational_reservation(&prepared, reserved);
    assert_eq!(prepared.snapshot().completed_executions, 0);
    let mid_cancel = CancellationToken::default();
    assert!(
        prepared
            .for_each_batch(&mid_cancel, |_, _| {
                mid_cancel.cancel();
                Ok(())
            })
            .is_err()
    );
    assert_failed_derived_relational_reservation(&prepared, reserved);
    assert_eq!(prepared.snapshot().completed_executions, 0);
    let collected = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(collected.execution.output_columns, ["value"]);
    assert_eq!(collected.execution.output_rows, 2);
    assert_eq!(prepared.snapshot().completed_executions, 1);
    drop(collected);
    let mut replaced = false;
    assert!(
        prepared
            .for_each_batch(&CancellationToken::default(), |_, _| {
                let replacement = directory.0.join("replacement.vortex");
                fs::copy(&right, &replacement).unwrap();
                fs::rename(replacement, &right).unwrap();
                replaced = true;
                Ok(())
            })
            .is_err()
    );
    assert!(replaced);
    assert_eq!(prepared.snapshot().completed_executions, 1);
    assert_eq!(derived_relational_source_reservation(&prepared), reserved);
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    drop(prepared);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_relational_sql_derived_resource_denial_and_empty_schema_are_explicit() {
    let source = fixture();
    let sql = format!(
        "SELECT * FROM (SELECT value AS renamed FROM '{source}' ORDER BY value DESC) AS q LIMIT 0"
    );
    let prepared = prepare(
        &sql,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
        |path| DatasetUri::new(path.path.to_string_lossy().into_owned()),
    )
    .unwrap();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(result.execution.output_columns, ["renamed"]);
    assert_eq!(result.execution.output_rows, 0);
    let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
        .expect("explicit fixture allocation");
    policy.resource_envelope.memory_budget_bytes = 1;
    assert!(
        prepare(&sql, policy, |path| DatasetUri::new(
            path.path.to_string_lossy().into_owned()
        ))
        .is_err()
    );
}

#[test]
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn native_relational_sql_every_writer_protects_nested_source_aliases() {
    use shardloom_vortex::local_primitives::VortexLocalPrimitiveRowExportFormat as Format;
    let directory = TestDirectory::new();
    let left = directory.0.join("left.vortex");
    let right = directory.0.join("right.vortex");
    let link = directory.0.join("right-hardlink.vortex");
    let symlink = directory.0.join("right-symlink.vortex");
    fs::copy(fixture(), &left).unwrap();
    fs::copy(fixture(), &right).unwrap();
    fs::hard_link(&right, &link).unwrap();
    std::os::unix::fs::symlink(&right, &symlink).unwrap();
    let sql = format!(
        "SELECT value FROM (SELECT value FROM '{}' UNION ALL SELECT value FROM (SELECT value FROM '{}') AS nested) AS combined",
        left.display(),
        right.display()
    );
    let prepared = prepare(
        &sql,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
        |path| DatasetUri::new(path.path.to_string_lossy().into_owned()),
    )
    .unwrap();
    let original = fs::read(&right).unwrap();
    let cancelled = CancellationToken::default();
    cancelled.cancel();
    for format in [
        Format::Vortex,
        Format::Parquet,
        Format::ArrowIpc,
        Format::Avro,
        Format::Orc,
        Format::Json,
        Format::Jsonl,
        Format::Csv,
    ] {
        for path in [&left, &right, &link, &symlink] {
            let error = prepared.write(path, format, true).err().unwrap();
            assert!(error.to_string().contains("source"));
        }
        let destination = directory.0.join(format!("cancelled.{}", format.as_str()));
        assert!(
            prepared
                .write_controlled(&destination, format, false, &cancelled)
                .is_err()
        );
        assert!(!destination.exists());
    }
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(fs::read(&right).unwrap(), original);
    assert_eq!(fs::read_dir(&directory.0).unwrap().count(), 4);
}

#[test]
fn native_relational_sql_join_predicates_and_grouped_having_execute_shared_native_nodes() {
    let source = fixture();
    verify(
        &format!(
            "SELECT l.value, r.value FROM '{source}' AS l LEFT JOIN '{source}' AS r ON l.value < r.value WHERE l.value >= 4 LIMIT 20"
        ),
        &json!([
            {"l.value":4,"r.value":5},{"l.value":5,"r.value":null}
        ]),
    );
    verify(
        &format!(
            "SELECT l.value, COUNT(*) AS rows FROM '{source}' AS l JOIN '{source}' AS r ON l.value < r.value GROUP BY l.value HAVING COUNT(*) > 2 ORDER BY rows DESC LIMIT 20"
        ),
        &json!([
            {"l.value":1,"rows":4},{"l.value":2,"rows":3}
        ]),
    );
    verify(
        &format!(
            "SELECT l.value FROM '{source}' AS l LEFT ANTI JOIN '{source}' AS r ON l.value < r.value LIMIT 20"
        ),
        &json!([{"l.value":5}]),
    );
}

#[test]
fn native_relational_sql_literal_on_precedes_full_join_null_extension() {
    let source = fixture();
    verify(
        &format!(
            "SELECT l.value,r.value FROM '{source}' AS l FULL JOIN '{source}' AS r ON l.value = r.value AND l.value > 3"
        ),
        &json!([
            {"l.value":1,"r.value":null},{"l.value":2,"r.value":null},
            {"l.value":3,"r.value":null},{"l.value":4,"r.value":4},
            {"l.value":5,"r.value":5},{"l.value":null,"r.value":1},
            {"l.value":null,"r.value":2},{"l.value":null,"r.value":3}
        ]),
    );
}

#[test]
fn sql_equijoin_whitespace_keeps_the_same_match_consumer_and_real_residuals() {
    let source = fixture();
    for (condition, rows, considered) in [
        ("l.value = r.value", 5, 1),
        ("l.value=r.value", 5, 1),
        ("r.value = l.value", 5, 1),
        ("l.value =r.value", 5, 1),
        ("l.value= r.value", 5, 1),
        ("(r.value=l.value)", 5, 1),
        ("l.value=r.value AND r.value=l.value", 5, 1),
        ("l.value=r.value AND l.value > 3", 2, 0),
        ("l.value>3 AND l.value=r.value", 2, 0),
        ("l.value=r.value OR r.value=1", 9, 0),
    ] {
        let sql = format!(
            "SELECT COUNT(*) AS hits FROM '{source}' AS l JOIN '{source}' AS r ON {condition}"
        );
        let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 2).unwrap();
        policy.resource_envelope.memory_budget_bytes = 32 << 20;
        let operation = prepare(&sql, policy, |path| {
            DatasetUri::new(path.path.to_string_lossy().into_owned())
        })
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let result = operation
            .collect_jsonl(&CancellationToken::default())
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(
            serde_json::from_str::<Value>(result.result_jsonl.value()).unwrap(),
            json!({"hits": rows}),
            "{sql}",
        );
        let work = result
            .execution
            .native_io_certificate
            .join_work
            .direct_aggregate;
        assert_eq!(work.chains_considered, considered, "{sql}");
    }
}

#[test]
fn native_relational_sql_extracts_only_unconditional_cross_input_equality_keys() {
    for (condition, expected) in [
        (
            "left.value = right.value AND left.value > 3",
            vec![("value", "value")],
        ),
        (
            "right.value = left.value AND right.value > 3",
            vec![("value", "value")],
        ),
        (
            "left.value = right.value AND (left.other = right.other OR left.value > 3)",
            vec![("value", "value")],
        ),
        ("left.value = right.value OR left.value > 3", vec![]),
        ("left.value = left.other AND left.value > 3", vec![]),
        (
            "left.value = right.value AND right.value = left.value AND left.other = right.other AND left.value > 3",
            vec![("value", "value"), ("other", "other")],
        ),
    ] {
        let sql_condition = condition.replace("left.", "l.").replace("right.", "r.");
        let parsed = parse_sql_local_source_statement(&format!(
            "SELECT l.value FROM '/missing/left.vortex' AS l JOIN '/missing/right.vortex' AS r ON {sql_condition} LIMIT 10"
        )).unwrap();
        let mut expression = parsed
            .join
            .unwrap()
            .on_predicate
            .unwrap()
            .to_expression()
            .unwrap();
        map_columns(&mut expression, &mut |name| {
            Ok(name.replacen("l.", "left.", 1).replacen("r.", "right.", 1))
        })
        .unwrap();
        let mut keys = Vec::new();
        assert_eq!(
            join_residual(Some(expression.clone()), &mut keys).unwrap(),
            Some(expression)
        );
        assert_eq!(
            keys.iter()
                .map(|key| (key.left.as_str(), key.right.as_str()))
                .collect::<Vec<_>>(),
            expected,
            "{condition}"
        );
    }
    let source = fixture();
    verify(
        &format!(
            "SELECT l.value,r.value FROM '{source}' AS l JOIN '{source}' AS r ON l.value = r.value OR l.value = 1"
        ),
        &json!([
            {"l.value":1,"r.value":1},{"l.value":1,"r.value":2},
            {"l.value":1,"r.value":3},{"l.value":1,"r.value":4},
            {"l.value":1,"r.value":5},{"l.value":2,"r.value":2},
            {"l.value":3,"r.value":3},{"l.value":4,"r.value":4},
            {"l.value":5,"r.value":5}
        ]),
    );
}

#[test]
fn native_relational_sql_column_aliases_preserve_source_values_without_arithmetic() {
    let source = fixture();
    verify(
        &format!(
            "SELECT l.value AS left_value,r.value AS right_value FROM '{source}' AS l LEFT JOIN '{source}' AS r ON l.value < r.value WHERE l.value >= 4"
        ),
        &json!([{"left_value":4,"right_value":5},{"left_value":5,"right_value":null}]),
    );
}

#[test]
fn native_relational_sql_scalar_aggregate_subquery_needs_no_grouping_or_having() {
    let source = fixture();
    verify(
        &format!(
            "SELECT value FROM '{source}' WHERE value IN (SELECT COUNT(*) AS n FROM '{source}' WHERE value <= outer.value)"
        ),
        &json!([{"value":1},{"value":2},{"value":3},{"value":4},{"value":5}]),
    );
}

#[test]
fn native_relational_sql_limit_admission_keeps_complete_subquery_values() {
    let source = fixture();
    let statement = format!(
        "SELECT value FROM '{source}' WHERE value IN (SELECT value FROM '{source}' LIMIT 64) LIMIT 10"
    );
    verify(
        &statement,
        &json!([{"value":1},{"value":2},{"value":3},{"value":4},{"value":5}]),
    );
}

#[test]
fn native_relational_sql_exists_binds_selected_columns_before_reducing_to_presence() {
    let source = fixture();
    let statement =
        format!("SELECT value FROM '{source}' WHERE EXISTS (SELECT absent_column FROM '{source}')");
    let result = prepare(
        &statement,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
        |path| DatasetUri::new(path.path.to_string_lossy().into_owned()),
    );
    assert!(result.is_err());
    assert!(result.err().unwrap().to_string().contains("absent_column"));
}

#[test]
fn native_relational_sql_sets_align_names_preserve_multiplicity_and_apply_only_global_limit() {
    let source = fixture();
    for (operator, expected) in [
        (
            "UNION ALL",
            json!([{"value":1},{"value":2},{"value":3},{"value":3},{"value":4},{"value":5}]),
        ),
        (
            "UNION",
            json!([{"value":1},{"value":2},{"value":3},{"value":4},{"value":5}]),
        ),
        ("INTERSECT", json!([{"value":3}])),
        ("EXCEPT", json!([{"value":1},{"value":2}])),
    ] {
        verify(
            &format!(
                "SELECT value FROM '{source}' WHERE value <= 3 {operator} SELECT value + 0 AS renamed FROM '{source}' WHERE value >= 3 ORDER BY value ASC LIMIT 20"
            ),
            &expected,
        );
    }
    verify(
        &format!(
            "SELECT DISTINCT l.value FROM '{source}' AS l JOIN '{source}' AS r ON l.value < r.value ORDER BY l.value DESC LIMIT 2"
        ),
        &json!([{"l.value":4},{"l.value":3}]),
    );
}

#[test]
fn native_relational_sql_windows_keep_input_order_and_can_order_by_the_result_alias() {
    let source = fixture();
    verify(
        &format!(
            "SELECT value, ROW_NUMBER() OVER (ORDER BY value DESC) AS position FROM '{source}' LIMIT 10"
        ),
        &json!([
            {"value":1,"position":5},{"value":2,"position":4},{"value":3,"position":3},{"value":4,"position":2},{"value":5,"position":1}
        ]),
    );
    verify(
        &format!(
            "SELECT value, LEAD(value, 2) OVER (ORDER BY value ASC) AS next FROM '{source}' ORDER BY next ASC NULLS LAST LIMIT 10"
        ),
        &json!([
            {"value":1,"next":3},{"value":2,"next":4},{"value":3,"next":5},{"value":4,"next":null},{"value":5,"next":null}
        ]),
    );
}

#[test]
fn native_relational_sql_subqueries_lower_relations_instead_of_unfilled_value_caches() {
    let source = fixture();
    verify(
        &format!(
            "SELECT value FROM '{source}' WHERE value IN (SELECT value FROM '{source}' WHERE value > 3) LIMIT 10"
        ),
        &json!([{"value":4},{"value":5}]),
    );
    verify(
        &format!(
            "SELECT value FROM '{source}' WHERE value > ALL (SELECT value FROM '{source}' WHERE value < 3) LIMIT 10"
        ),
        &json!([{"value":3},{"value":4},{"value":5}]),
    );
    verify(
        &format!(
            "SELECT value FROM '{source}' WHERE EXISTS (SELECT 1 FROM '{source}' WHERE value > outer.value) LIMIT 10"
        ),
        &json!([{"value":1},{"value":2},{"value":3},{"value":4}]),
    );
    verify(
        &format!(
            "SELECT value FROM '{source}' WHERE value IN (SELECT value FROM '{source}' WHERE value <= outer.value ORDER BY value DESC LIMIT 1) LIMIT 10"
        ),
        &json!([{"value":1},{"value":2},{"value":3},{"value":4},{"value":5}]),
    );
}

#[test]
fn native_relational_sql_projected_correlated_aggregate_and_predicate_projection_compose() {
    let source = fixture();
    verify(
        &format!(
            "SELECT value FROM '{source}' WHERE value IN (SELECT COUNT(*) AS n FROM '{source}' WHERE value <= outer.value HAVING COUNT(*) >= 1) LIMIT 10"
        ),
        &json!([{"value":1},{"value":2},{"value":3},{"value":4},{"value":5}]),
    );
    verify(
        &format!(
            "SELECT value, CASE WHEN value IN (SELECT value FROM '{source}' WHERE value > 3) THEN 'yes' ELSE 'no' END AS membership FROM '{source}' LIMIT 10"
        ),
        &json!([
            {"value":1,"membership":"no"},{"value":2,"membership":"no"},{"value":3,"membership":"no"},{"value":4,"membership":"yes"},{"value":5,"membership":"yes"}
        ]),
    );
}

#[test]
fn native_relational_sql_shape_inspection_does_not_open_missing_sources() {
    assert_eq!(source_count("SELECT l.value FROM '/missing/left.vortex' AS l JOIN '/missing/right.vortex' AS r ON l.value = r.value").unwrap(), 2);
    assert_eq!(source_count("SELECT value FROM '/missing/left.vortex' UNION SELECT value FROM '/missing/right.vortex'").unwrap(), 2);
    assert_eq!(
        source_count("SELECT value FROM '/missing/left.vortex' LIMIT 1").unwrap(),
        1
    );
    assert_eq!(source_count("SELECT value FROM '/missing/left.csv' WHERE value IN (SELECT value FROM '/missing/right.vortex' WHERE value IN (SELECT value FROM '/missing/nested.jsonl'))").unwrap(), 3);
    assert_eq!(source_count("SELECT value FROM '/missing/left.vortex' UNION SELECT value FROM '/missing/left.vortex' UNION SELECT value FROM '/missing/right.vortex'").unwrap(), 2);
    assert_eq!(source_count("SELECT CASE WHEN EXISTS (SELECT l.value FROM '/missing/left.vortex' AS l JOIN '/missing/right.vortex' AS r ON l.value = r.value) THEN 1 ELSE 0 END AS present FROM '/missing/outer.vortex'").unwrap(), 3);
}

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::{
    complete_result::{field_value, rows},
    local_primitive_struct_fixture, run_facade, unique_vortex_binding_dir,
};

struct Collection(PathBuf);

impl Collection {
    fn new(fixture: &Path, parts: usize) -> Self {
        let root = Self(unique_vortex_binding_dir("native-collection"));
        fs::create_dir_all(root.input()).unwrap();
        for index in 0..parts {
            fs::copy(
                fixture,
                root.input().join(format!("part-{index:03}.vortex")),
            )
            .unwrap();
        }
        root
    }

    fn input(&self) -> PathBuf {
        self.0.join("input")
    }
}

impl Drop for Collection {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn invoke(input: &Path, surface: &str, request: &str, operation: &[&str], success: bool) -> Value {
    let mut args = vec![
        "run",
        surface,
        "--input",
        input.to_str().unwrap(),
        "--input-format",
        "vortex",
        "--execution-policy",
        "native_vortex",
        "--request",
        request,
        "--bounded",
        "true",
        "--memory-gb",
        "1",
        "--max-parallelism",
        "1",
        "--format",
        "json",
    ];
    args.extend_from_slice(operation);
    let (ok, stdout) = run_facade(&args);
    assert_eq!(ok, success, "{args:?} {stdout}");
    serde_json::from_str(&stdout).unwrap()
}

fn assert_exact_count(input: &Path, parts: usize, count: u64) {
    let query = format!("SELECT COUNT(*) AS n FROM '{}'", input.display());
    for (surface, option, value, expected) in [
        (
            "dataframe",
            "--vortex-primitive",
            "count",
            json!({"count_all": count}),
        ),
        ("sql", "--sql", query.as_str(), json!({"n": count})),
    ] {
        let result = invoke(
            input,
            surface,
            "collect",
            &[option, value, "--materialization-policy", "zero_decode"],
            true,
        );
        assert_eq!(rows(&result), [expected]);
        assert_eq!(
            field_value(&result, "resident_source_opens"),
            parts.to_string()
        );
        assert_eq!(field_value(&result, "resident_completed_executions"), "1");
        assert_eq!(field_value(&result, "data_read"), "false");
        assert_eq!(
            field_value(&result, "local_primitive_arrays_read_count"),
            "0"
        );
    }
}

#[test]
fn one_directory_can_have_more_members_than_the_logical_input_limit() {
    let files = Collection::new(Path::new(&local_primitive_struct_fixture()), 129);
    assert_exact_count(&files.input(), 129, 645);
}

#[test]
fn a_scalar_collection_supports_exact_cardinality_without_inventing_columns() {
    let fixture = PathBuf::from(local_primitive_struct_fixture())
        .with_file_name("metadata_footer_u64_20000.vortex");
    let files = Collection::new(&fixture, 2);
    assert_exact_count(&files.input(), 2, 40_000);
    let rejected = invoke(
        &files.input(),
        "dataframe",
        "collect",
        &["--vortex-primitive", "project", "--vortex-columns", "value"],
        false,
    );
    assert_eq!(rejected["diagnostics"][0]["code"], "SL_INVALID_INPUT");
    assert!(
        rejected["diagnostics"][0]["reason"]
            .as_str()
            .unwrap()
            .contains("struct schema")
    );
}

#[test]
fn inspection_only_requests_never_open_the_input_or_execute_a_projection() {
    let files = Collection::new(Path::new(&local_primitive_struct_fixture()), 2);
    for input in [files.input(), files.0.join("missing")] {
        for request in ["route", "explain", "evidence"] {
            let report = invoke(
                &input,
                "dataframe",
                request,
                &["--vortex-primitive", "project", "--vortex-columns", "value"],
                false,
            );
            assert_eq!(
                field_value(&report, "public_workflow_blocker_id"),
                "cg21.route.inspection_only"
            );
            assert_eq!(field_value(&report, "runtime_execution"), "false");
            assert_eq!(
                field_value(&report, "execution"),
                "blocked_before_execution"
            );
        }
    }
}

#[cfg(feature = "vortex-write")]
#[test]
fn directory_and_manifest_fanout_delivers_one_result_to_jsonl_and_real_vortex() {
    let files = Collection::new(Path::new(&local_primitive_struct_fixture()), 2);
    let manifest = files.0.join("parts.vortex-manifest");
    fs::write(
        &manifest,
        r#"{"inputs":["input/part-001.vortex","input/part-000.vortex"]}"#,
    )
    .unwrap();
    for (name, input, operation, expected, scanned) in [
        (
            "count",
            files.input(),
            vec!["--vortex-primitive", "count"],
            vec![json!({"count_all":10})],
            "0",
        ),
        (
            "sum",
            manifest,
            vec![
                "--vortex-primitive",
                "aggregate",
                "--vortex-aggregate",
                r#"{"measures":[{"function":"sum","column":"metric","alias":"sum_metric"},{"function":"count","alias":"rows"}]}"#,
            ],
            vec![json!({"sum_metric":300.0,"rows":10})],
            "0",
        ),
        (
            "project",
            files.input(),
            vec!["--vortex-primitive", "project", "--vortex-columns", "value"],
            (1..=5)
                .cycle()
                .take(10)
                .map(|value| json!({"value":value}))
                .collect(),
            "10",
        ),
    ] {
        let jsonl = files.0.join(format!("{name}.jsonl"));
        let vortex = files.0.join(format!("{name}.vortex"));
        let fanout = format!("vortex={}", vortex.display());
        let mut args = operation;
        args.extend([
            "--output",
            jsonl.to_str().unwrap(),
            "--fanout-output",
            &fanout,
        ]);
        let result = invoke(&input, "dataframe", "write_jsonl", &args, true);
        assert_eq!(field_value(&result, "resident_source_opens"), "2");
        assert_eq!(
            field_value(&result, "resident_relational_handle_retained"),
            "false"
        );
        assert_eq!(field_value(&result, "resident_completed_executions"), "1");
        assert_eq!(
            field_value(&result, "relational_scan_rows_delivered"),
            scanned
        );
        assert_eq!(
            field_value(&result, "data_read"),
            (scanned != "0").to_string()
        );
        assert_eq!(
            field_value(&result, "native_vortex_result_export_replay_count"),
            "2"
        );
        assert_eq!(
            field_value(&result, "native_vortex_result_export_replay_rows_detached"),
            expected.len().to_string()
        );
        let written: Vec<Value> = fs::read_to_string(jsonl)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(written, expected);
        let query = format!("SELECT * FROM '{}'", vortex.display());
        let reopened = invoke(&vortex, "sql", "collect", &["--sql", &query], true);
        assert_eq!(rows(&reopened), expected);
    }
}

#[cfg(feature = "vortex-write")]
#[test]
fn one_collection_requires_ordered_names_before_count_or_projection() {
    let files = Collection::new(Path::new(&local_primitive_struct_fixture()), 0);
    let source = PathBuf::from(local_primitive_struct_fixture());
    let first = files.input().join("first.vortex");
    let second = files.input().join("second.vortex");
    for (path, projection) in [
        (&first, "value AS a, metric AS b"),
        (&second, "value AS b, metric AS a"),
    ] {
        let query = format!("SELECT {projection} FROM '{}'", source.display());
        invoke(
            &source,
            "sql",
            "write_vortex",
            &["--sql", &query, "--output", path.to_str().unwrap()],
            true,
        );
    }

    let count = format!("SELECT COUNT(*) FROM '{}'", files.input().display());
    for (surface, args) in [
        ("sql", vec!["--sql", count.as_str()]),
        ("dataframe", vec!["--vortex-primitive", "count"]),
        (
            "dataframe",
            vec!["--vortex-primitive", "project", "--vortex-columns", "a"],
        ),
    ] {
        let rejected = invoke(&files.input(), surface, "collect", &args, false);
        assert_eq!(rejected["diagnostics"][0]["code"], "SL_INVALID_INPUT");
        assert!(
            rejected["diagnostics"][0]["reason"]
                .as_str()
                .unwrap()
                .contains("different ordered columns")
        );
    }
    // Two explicit relations still union by position.
    let query = format!(
        "SELECT a FROM '{}' UNION ALL SELECT b FROM '{}'",
        first.display(),
        second.display()
    );
    let joined = invoke(&first, "sql", "collect", &["--sql", &query], true);
    let expected = (1..=5)
        .cycle()
        .take(10)
        .map(|a| json!({"a": a}))
        .collect::<Vec<_>>();
    assert_eq!(rows(&joined), expected);
}

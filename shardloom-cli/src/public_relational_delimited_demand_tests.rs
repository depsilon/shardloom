//! Declared delimited inputs use the ordinary reader after full source validation.
use super::*;

#[test]
fn declared_discovery_lends_checked_numeric_pages_to_the_first_matching_reader() {
    use std::fmt::Write;
    let fixture = Fixture::new();
    for (format, separator) in [("csv", ','), ("tsv", '\t')] {
        let path = fixture.0.join(format!("project.{format}"));
        let mut text = "id|unused|amount|keep\r\n".to_string();
        for i in 0..24_599 {
            let amount = if i == 8192 {
                String::new()
            } else {
                (i * 2).to_string()
            };
            let unused = if i == 8191 {
                "\"a\n\"\"b\"\"\""
            } else {
                "ignored-padding-constant-ignored-padding-constant"
            };
            writeln!(text, "{i}|{unused}|{amount}|{}", i % 2 == 0).unwrap();
        }
        let text = text.replace('|', &separator.to_string());
        fs::write(&path, &text).unwrap();
        for lanes in [1, 2] {
            let mut request = Fixture::request(
                &path,
                format,
                format!(
                    "SELECT amount, id FROM '{}' WHERE keep=true AND id>=8190 AND id<8195",
                    path.display()
                ),
            );
            request.source_schema = Some("keep:bool,amount:int64,id:int64,unused:utf8".into());
            request.resources.memory_bytes = Some((256_u64 << 20).to_string());
            request.resources.max_parallelism = Some(lanes.to_string());
            let operation = Fixture::prepare(&request).unwrap();
            for expected_bytes in [0, text.len() as u64] {
                let result = operation
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                let rows = result
                    .result_jsonl
                    .value()
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(
                    rows,
                    [
                        serde_json::json!({"amount":16380, "id":8190}),
                        serde_json::json!({"amount":null, "id":8192}),
                        serde_json::json!({"amount":16388, "id":8194}),
                    ]
                );
                assert!(result.execution.native_io_certificate.is_certified());
                let evidence = result.execution.input.as_ref().unwrap();
                assert_eq!(evidence.columnar_projected_columns, 3);
                assert_eq!(
                    evidence.columnar_schema_discovery_read_bytes,
                    text.len() as u64
                );
                assert_eq!(
                    evidence.columnar_data_read_bytes, expected_bytes,
                    "{format} {lanes}"
                );
            }
        }
        let mut request = Fixture::request(
            &path,
            format,
            format!("SELECT id FROM '{}'", path.display()),
        );
        request.source_schema = Some("id:int64,unused:utf8,amount:int64,keep:bool".into());
        fs::write(
            &path,
            format!("{text}24600{separator}x{separator}broken{separator}false\n"),
        )
        .unwrap();
        let error = Fixture::prepare(&request)
            .err()
            .expect("bad hidden amount")
            .to_string();
        assert!(error.contains("amount"), "{error}");
    }
}

#[test]
fn declared_discovery_reuses_group_order_and_window_inputs_below_an_output_limit() {
    use std::fmt::Write;
    let fixture = Fixture::new();
    for (format, separator) in [("csv", ','), ("tsv", '\t')] {
        let path = fixture.0.join(format!("blocked.{format}"));
        let mut text = "id|k|amount|unused\n".to_owned();
        for id in 0..18_001 {
            let unused = if id == 8192 {
                "\"two\nlines\""
            } else {
                "ignored"
            };
            writeln!(text, "{id}|{}|{}|{unused}", id % 3, id * 2).unwrap();
        }
        let text = text.replace('|', &separator.to_string());
        fs::write(&path, &text).unwrap();
        for (columns, clauses, expected) in [
            (
                "k, count(amount) AS hits",
                "GROUP BY k ORDER BY k LIMIT 1 OFFSET 1",
                serde_json::json!({"k":1,"hits":6000}),
            ),
            (
                "amount",
                "ORDER BY id DESC LIMIT 1 OFFSET 2",
                serde_json::json!({"amount":35996}),
            ),
            (
                "id, lag(amount) OVER (PARTITION BY k ORDER BY id) AS prior",
                "ORDER BY id DESC LIMIT 1",
                serde_json::json!({"id":18000,"prior":35994}),
            ),
        ] {
            let mut request = Fixture::request(
                &path,
                format,
                format!("SELECT {columns} FROM '{}' {clauses}", path.display()),
            );
            request.source_schema = Some("id:int64,k:int64,amount:int64,unused:utf8".into());
            request.resources.max_parallelism = Some("2".into());
            let operation = Fixture::prepare(&request).unwrap();
            for reread in [0, text.len() as u64] {
                let result = operation
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                let value =
                    serde_json::from_str::<serde_json::Value>(result.result_jsonl.value()).unwrap();
                assert_eq!(value, expected, "{format} {clauses}");
                assert!(result.execution.native_io_certificate.is_certified());
                let input = result.execution.input.unwrap();
                assert_eq!(
                    input.columnar_schema_discovery_read_bytes,
                    text.len() as u64
                );
                assert_eq!(input.columnar_data_read_bytes, reread, "{format} {clauses}");
            }
        }
    }
}

#[test]
fn declared_discovery_lends_exact_decimals_dates_and_quoted_text() {
    use std::fmt::Write;
    let fixture = Fixture::new();
    let path = fixture.0.join("scalars.csv");
    let mut text = "id,s,d,ts,cost,hidden\n".to_owned();
    let labels = [
        "",
        "\"\"",
        "NULL",
        "\"NULL\"",
        "\"x,\"\"λ\"\"\ny\"",
        " a ",
        "0",
        "雪",
    ];
    for id in 0..25_003 {
        let label = labels[id % labels.len()];
        let cost = if id % 8 == 1 {
            ""
        } else {
            "-99999999999999.02"
        };
        writeln!(
            text,
            "{id},{label},1969-12-31,1969-12-31T23:59:59.123456Z,{cost},17"
        )
        .unwrap();
    }
    fs::write(&path, &text).unwrap();
    let mut request = Fixture::request(
        &path,
        "csv",
        format!(
            "SELECT s, cost, ts, d, id FROM '{}' WHERE id>=8188 AND id<8196 ORDER BY id",
            path.display()
        ),
    );
    request.source_schema = Some(
        "cost:decimal128(18,2),ts:timestamp_micros,id:int64,d:date32,s:utf8,hidden:int64".into(),
    );
    request.resources.memory_bytes = Some((256_u64 << 20).to_string());
    request.resources.max_parallelism = Some("2".to_owned());
    let operation = Fixture::prepare(&request).unwrap();
    let token = CancellationToken::default();
    let first = operation.collect_jsonl(&token).unwrap();
    let again = operation.collect_jsonl(&token).unwrap();
    assert_eq!(first.result_jsonl.value(), again.result_jsonl.value());
    let rows = first
        .result_jsonl
        .value()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 8);
    for (row, label) in rows.iter().zip(["x,\"λ\"\ny", " a ", "0", "雪"]) {
        assert_eq!(row["s"], label);
    }
    assert!(rows[4]["s"].is_null() && rows[6]["s"].is_null());
    assert_eq!(rows[5]["s"], "");
    assert_eq!(rows[7]["s"], "NULL");
    assert!(rows[5]["cost"].is_null());
    assert_eq!(
        again.execution.input.unwrap().columnar_data_read_bytes,
        text.len() as u64
    );
    assert_eq!(first.execution.input.unwrap().columnar_data_read_bytes, 0);
    drop((first.result_jsonl, again.result_jsonl, operation));
    fs::write(
        &path,
        format!("{text}25003,x,1970-01-01,1970-01-01T00:00:00Z,0.00,broken\n"),
    )
    .unwrap();
    let error = Fixture::prepare(&request)
        .err()
        .expect("invalid hidden integer");
    assert!(error.to_string().contains("hidden"), "{error}");
}

#[test]
fn declared_discovery_resumes_at_the_first_uncovered_page_after_overflow() {
    let fixture = Fixture::new();
    let path = fixture.0.join("large.csv");
    let tail = "雪".repeat(60_000);
    for complete in [0, 2] {
        let prefix = format!(
            "k,label,guard\r\n{}",
            "0,short,3\r\n".repeat(complete * 8192)
        );
        let suffix = format!(
            "\r\n1,\"a\n\"\"b\"\"\",4\r\n{}2,\"{tail}\",5",
            "0,x,6\n".repeat(808)
        );
        let text = format!("{prefix}{suffix}");
        fs::write(&path, &text).unwrap();
        let mut request = Fixture::request(
            &path,
            "csv",
            format!(
                "SELECT label FROM '{}' WHERE k>0 ORDER BY k",
                path.display()
            ),
        );
        request.source_schema = Some("k:int64,label:utf8,guard:int64".into());
        for lanes in ["1", "2"] {
            request.resources.max_parallelism = Some(lanes.into());
            let operation = Fixture::prepare(&request).unwrap();
            let first = if complete == 0 {
                text.len()
            } else {
                suffix.len()
            };
            for expected in [first, text.len()] {
                let result = operation
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                let rows = result
                    .result_jsonl
                    .value()
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0]["label"], "a\n\"b\"");
                assert_eq!(rows[1]["label"], tail);
                let input = result.execution.input.unwrap();
                assert_eq!(
                    input.columnar_schema_discovery_read_bytes,
                    text.len() as u64
                );
                assert_eq!(
                    input.columnar_data_read_bytes, expected as u64,
                    "{lanes} lanes, {complete} pages"
                );
            }
        }
        fs::write(&path, format!("{text}\n0,discarded,invalid\n")).unwrap();
        let err = Fixture::prepare(&request)
            .err()
            .expect("invalid guard after overflow");
        assert!(err.to_string().contains("guard"));
    }
}

#[test]
fn declared_discovery_stops_retaining_at_first_rejected_page_with_busy_later_page() {
    use std::fmt::Write;
    let fixture = Fixture::new();
    for (format, separator) in [("csv", ','), ("tsv", '\t')] {
        let path = fixture.0.join(format!("prefix.{format}"));
        let mut text = "id|label|guard|padding\r\n".to_string();
        let mut first_missing = 0;
        for i in 0..25_000 {
            if i == 8192 {
                first_missing = text.len();
                text.push_str("\r\n");
            }
            let label = match i {
                0..8192 => "aa",
                // Each cell fits, but the cumulative page payload does not.
                8192..16384 => "this exceeds twelve bytes",
                16_384 => "\"two\"\"words\n雪\"",
                _ => "bb",
            };
            writeln!(text, "{i}|{label}|1|{}", "p".repeat(48)).unwrap();
        }
        let text = text.replace('|', &separator.to_string());
        fs::write(&path, &text).unwrap();
        let mut request = Fixture::request(
            &path,
            format,
            format!(
                "SELECT label FROM '{}' WHERE id>=16383 AND id<=16385 ORDER BY id",
                path.display()
            ),
        );
        request.resources.memory_bytes = Some((256_u64 << 20).to_string());
        request.source_schema = Some("label:utf8,id:int64,guard:int64,padding:utf8".into());
        for lanes in ["1", "2"] {
            request.resources.max_parallelism = Some(lanes.into());
            let operation = Fixture::prepare(&request).unwrap();
            for expected in [text.len() - first_missing, text.len()] {
                let result = operation
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                let rows: Vec<_> = result
                    .result_jsonl
                    .value()
                    .lines()
                    .map(|row| serde_json::from_str::<serde_json::Value>(row).unwrap())
                    .collect();
                assert_eq!(
                    rows,
                    [
                        serde_json::json!({"label":"this exceeds twelve bytes"}),
                        serde_json::json!({"label":"two\"words\n雪"}),
                        serde_json::json!({"label":"bb"}),
                    ]
                );
                let input = result.execution.input.unwrap();
                assert_eq!(
                    input.columnar_schema_discovery_read_bytes,
                    text.len() as u64
                );
                assert_eq!(
                    input.columnar_data_read_bytes, expected as u64,
                    "{format} {lanes}"
                );
            }
        }
    }
}

#[test]
fn declared_discovery_keeps_source_order_for_hidden_codecs_invalid_utf8_and_quotes() {
    let fixture = Fixture::new();
    let path = fixture.0.join("errors.csv");
    let ordinary =
        "1,23,true,unchanged-padding-unchanged-padding-unchanged-padding-unchanged-padding\n";
    let prefix = format!(
        "id,a,b,s\n{}1,bad,true,z\n{}",
        ordinary.repeat(16_383),
        ordinary.repeat(10)
    );
    let mut request = Fixture::request(
        &path,
        "csv",
        format!("SELECT SUM(id) FROM '{}'", path.display()),
    );
    request.resources.memory_bytes = Some((256_u64 << 20).to_string());
    request.source_schema = Some("id:int64,s:utf8,a:int64,b:bool".into());
    for suffix in [
        b"1,1,wrong,x\n".as_slice(),
        b"1,1,true,\"",
        b"1,\x80,true,x\n",
        b"1,1\n",
    ] {
        fs::write(&path, [prefix.as_bytes(), suffix].concat()).unwrap();
        let mut error = |lanes: &str| {
            request.resources.max_parallelism = Some(lanes.into());
            Fixture::prepare(&request)
                .err()
                .expect("invalid hidden value")
                .to_string()
        };
        let first = error("1");
        assert!(first.contains("column 'a'"), "{first}");
        assert_eq!(first, error("2"));
    }
}

#[test]
fn declared_discovery_passes_through_a_single_plain_wildcard() {
    let fixture = Fixture::new();
    let path = fixture.0.join("subquery.csv");
    let text = format!("a,b,c\n{}", "1,3,42\n2,4,90\n".repeat(6000));
    fs::write(&path, &text).unwrap();
    let mut request = Fixture::request(
        &path,
        "csv",
        format!(
            "SELECT * FROM (SELECT SUM(a) AS s FROM (SELECT * FROM '{}' WHERE b=4) q) r ORDER BY s LIMIT 1",
            path.display()
        ),
    );
    request.source_schema = Some("a:int64,b:int64,c:int64".into());
    let operation = Fixture::prepare(&request).unwrap();
    for reread in [0, text.len() as u64] {
        let result = operation
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let row = serde_json::from_str::<serde_json::Value>(result.result_jsonl.value()).unwrap();
        assert_eq!(row["s"].as_f64(), Some(12000.0));
        assert_eq!(
            result.execution.input.unwrap().columnar_data_read_bytes,
            reread
        );
    }
}

#[test]
fn declared_discovery_requires_full_input_below_each_limit_across_declarations() {
    use shardloom_vortex::relational_query::{
        VortexRelationalLimit, VortexRelationalPipeline, VortexRelationalPlan as Plan,
        VortexRelationalStage as Stage,
    };
    use std::sync::Arc;
    let scan = Arc::new(NativeRelationDeclaration::scan("fixture.csv").unwrap());
    let sql = |query: &str, child| {
        Arc::new(NativeRelationDeclaration::sql(query, vec![("t".into(), child)]).unwrap())
    };
    let limit = |input, count, pipeline| {
        let plan = if pipeline {
            Plan::Pipeline(Box::new(VortexRelationalPipeline {
                input: Plan::Input(0),
                stages: vec![Stage::Limit { offset: 0, count }],
            }))
        } else {
            Plan::Limit(Box::new(VortexRelationalLimit {
                input: Plan::Input(0),
                offset: 0,
                count,
            }))
        };
        Arc::new(NativeRelationDeclaration::compose(plan, vec![input]).unwrap())
    };
    for query in [
        "SELECT * FROM t",
        "SELECT n FROM (SELECT DISTINCT * FROM t) q",
        "SELECT n FROM t LIMIT 2",
        "SELECT n FROM t ORDER BY n LIMIT 0",
        "SELECT n FROM (SELECT n FROM t LIMIT 2) q ORDER BY n LIMIT 1",
    ] {
        assert_eq!(
            sql(query, scan.clone()).suggested_columns(),
            None,
            "{query}"
        );
    }
    for pipeline in [false, true] {
        let project = sql("SELECT n FROM t", scan.clone());
        let prefix = limit(project, 1, pipeline);
        assert_eq!(prefix.suggested_columns(), None);
        assert_eq!(
            sql("SELECT sum(n) FROM t", prefix).suggested_columns(),
            None
        );
        for query in [
            "SELECT sum(n) AS total FROM t",
            "SELECT n FROM t ORDER BY n",
        ] {
            let all = sql(query, scan.clone());
            assert_eq!(limit(all.clone(), 0, pipeline).suggested_columns(), None);
            assert_eq!(
                limit(all, 1, pipeline).suggested_columns(),
                Some(["n".into()].into())
            );
        }
    }
}

#[test]
fn declared_discovery_carries_typed_slots_through_an_unbound_child() {
    use shardloom_core::{ColumnRef, ExprId, Expression};
    use shardloom_vortex::{
        relational_query::{VortexRelationalPlan as Plan, VortexRelationalProject},
        resident_session::ResidentVortexSession,
    };
    use std::sync::Arc;

    let fixture = Fixture::new();
    let path = fixture.0.join("typed.csv");
    let text = format!("n,label\n{}", "17,unselected\n".repeat(9001));
    fs::write(&path, &text).unwrap();
    let mut request = Fixture::request(&path, "csv", String::new());
    request.sql_statement = None;
    request.source_schema = Some("n:uint64,label:utf8".into());
    let scan = NativeRelationDeclaration::scan(path.to_str().unwrap()).unwrap();
    let projected = NativeRelationDeclaration::compose(
        Plan::Project(Box::new(VortexRelationalProject {
            input: Plan::Input(0),
            expressions: vec![(
                "renamed".into(),
                Expression::column(ExprId::new("n").unwrap(), ColumnRef::new("n").unwrap()),
            )],
        })),
        vec![Arc::new(scan)],
    )
    .unwrap();
    let declaration = NativeRelationDeclaration::sql(
        "SELECT sum(renamed) AS total FROM t",
        vec![("t".into(), Arc::new(projected))],
    )
    .unwrap();
    assert_eq!(declaration.suggested_columns(), Some(["n".into()].into()));
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let (operation, _) = prepare_native_in_session(
        &declaration,
        &request,
        &session,
        |_| Ok(()),
        &token,
        session
            .reserve_input_scratch(declaration.metadata_bytes as u64)
            .unwrap(),
        None,
    )
    .unwrap();
    let result = operation.collect_jsonl(&token).unwrap();
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(
        input.columnar_schema_discovery_read_bytes,
        text.len() as u64
    );
    assert_eq!(input.columnar_projected_columns, 1);
    assert_eq!(input.columnar_data_read_bytes, 0);
    let observed = result.result_jsonl.value().trim();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(observed).unwrap()["total"].as_f64(),
        Some(153_017.0)
    );
    // Compare the exact public representation with normal file replay.
    let replay = operation.collect_jsonl(&token).unwrap();
    assert_eq!(replay.result_jsonl.value().trim(), observed);
    assert_eq!(
        replay.execution.input.unwrap().columnar_data_read_bytes,
        text.len() as u64
    );
}

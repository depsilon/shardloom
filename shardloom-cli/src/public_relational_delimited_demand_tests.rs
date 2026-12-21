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
fn declared_discovery_carries_nullable_list_children_through_top_k_and_caps_the_page() {
    let fixture = Fixture::new();
    for (format, delimiter) in [("csv", ","), ("tsv", "\t")] {
        let path = fixture.0.join(format!("list.{format}"));
        let prefix = format!(
            "items|id|payload|guard\n{}",
            "\"[null,1]\"|0|foo|1\n".repeat(8192)
        )
        .replace('|', delimiter);
        let mut request = Fixture::request(
            &path,
            format,
            format!(
                "SELECT id,payload,items FROM '{}' ORDER BY id DESC LIMIT 4",
                path.display()
            ),
        );
        request.source_schema = Some("id:int64,items:list<int64>,guard:int64,payload:utf8".into());
        request.resources.memory_bytes = Some((256_u64 << 20).to_string());
        for overflow in [false, true] {
            let extra = if overflow {
                "\"[0,1,2]\"|1|extra|1\n".repeat(5500)
            } else {
                String::new()
            };
            let suffix = format!(
                "[]|8|empty|1\n|9|missing|1\n{extra}\"[-4,null,-0]\"|7|nested|1\nnull|6|explicit|1\n"
            ).replace('|', delimiter);
            let text = format!("{prefix}{suffix}");
            fs::write(&path, &text).unwrap();
            for lanes in ["1", "2"] {
                request.resources.max_parallelism = Some(lanes.into());
                let operation = Fixture::prepare(&request).unwrap();
                for expected in [if overflow { suffix.len() } else { 0 }, text.len()] {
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
                            serde_json::json!({"id":9, "payload":"missing", "items":null}),
                            serde_json::json!({"id":8, "payload":"empty", "items":[]}),
                            serde_json::json!({"id":7, "payload":"nested", "items":[-4,null,0]}),
                            serde_json::json!({"id":6, "payload":"explicit", "items":null}),
                        ]
                    );
                    let input = result.execution.input.unwrap();
                    assert_eq!(
                        input.columnar_schema_discovery_read_bytes,
                        text.len() as u64
                    );
                    assert_eq!(
                        input.columnar_data_read_bytes, expected as u64,
                        "{format}/{lanes}/{overflow}"
                    );
                }
            }
            fs::write(
                &path,
                format!("{text}[1.5]{delimiter}0{delimiter}invalid{delimiter}1\n"),
            )
            .unwrap();
            let error = Fixture::prepare(&request).err().expect("fractional child");
            assert!(error.to_string().contains("items"), "{error}");
        }
    }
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
fn declared_discovery_reports_the_first_invalid_hidden_calendar_cell_across_pages() {
    let fixture = Fixture::new();
    let valid = "7|2000-02-29|\"1969-12-31T23:59:59.000001Z\"|unchanged-padding-for-workers\n";
    let bad_date = "7|1900-02-29|2000-02-29T00:00:00Z|x\n";
    let bad_time = "7|2000-02-29|2000-02-29T00:00:60Z|x\n";
    let prefix = valid.repeat(16_383);
    let middle = valid.repeat(8192);
    for (format, delimiter) in [("csv", ","), ("tsv", "\t")] {
        let path = fixture.0.join(format!("hidden-calendar.{format}"));
        for (first, later, expected) in [
            (bad_date, bad_time, "day must be in 01..=28"),
            (bad_time, bad_date, "second must be in 00..=59"),
        ] {
            let body = format!("id|d|ts|s\n{prefix}{first}{middle}{later}");
            fs::write(&path, body.replace('|', delimiter)).unwrap();
            let mut request = Fixture::request(
                &path,
                format,
                format!("SELECT id FROM '{}' LIMIT 1", path.display()),
            );
            request.source_schema = Some("ts:timestamp_micros,id:int64,s:utf8,d:date32".into());
            request.resources.memory_bytes = Some((256_u64 << 20).to_string());
            let mut error = |lanes: &str| {
                request.resources.max_parallelism = Some(lanes.into());
                Fixture::prepare(&request)
                    .err()
                    .expect("invalid hidden calendar field")
                    .to_string()
            };
            let serial = error("1");
            assert!(serial.contains(expected), "{serial}");
            assert_eq!(error("2"), serial);
        }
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
fn declared_discovery_uses_one_reader_for_set_branches_and_cardinality_only_scans() {
    let fixture = Fixture::new();
    let path = fixture.0.join("both.csv");
    let text = format!("id,payload,guard\r\n{}3,50,1\n", "1,30,2\n".repeat(11_000));
    fs::write(&path, &text).unwrap();
    let source = path.display();
    let token = CancellationToken::default();
    for (sql, total, columns) in [
        (format!("SELECT COUNT(*) AS n FROM '{source}'"), 11_001, 1),
        (
            format!(
                "SELECT SUM(v) AS n FROM (SELECT id AS v FROM '{source}' UNION ALL \
                     SELECT payload AS v FROM '{source}' WHERE guard=1) AS t"
            ),
            11_053,
            3,
        ),
        (
            format!(
                "SELECT SUM(v) AS n FROM (SELECT DISTINCT * FROM \
                     (SELECT payload AS v FROM '{source}') p) AS t"
            ),
            80,
            1,
        ),
    ] {
        let mut request = Fixture::request(&path, "csv", sql.clone());
        request.source_schema = Some("payload:int64,guard:int64,id:int64".into());
        for lanes in [1, 2] {
            request.resources.max_parallelism = Some(lanes.to_string());
            let operation = Fixture::prepare(&request).unwrap();
            for expected_bytes in [0, text.len() as u64] {
                let result = operation.collect_jsonl(&token).unwrap();
                let row =
                    serde_json::from_str::<serde_json::Value>(result.result_jsonl.value()).unwrap();
                assert_eq!(row["n"].as_f64(), Some(f64::from(total)), "{sql}");
                assert!(result.execution.native_io_certificate.is_certified());
                let metrics = result.execution.input.unwrap();
                assert_eq!(metrics.columnar_projected_columns, columns, "{sql}");
                assert_eq!(
                    metrics.columnar_schema_discovery_read_bytes,
                    text.len() as u64
                );
                assert_eq!(
                    metrics.columnar_data_read_bytes, expected_bytes,
                    "{sql}, {lanes} lanes"
                );
            }
        }
    }
}

#[test]
fn declared_discovery_limits_repeated_declarations_and_declines_unknown_branch_demand() {
    use std::sync::Arc;
    let scan = Arc::new(NativeRelationDeclaration::scan("same.csv").unwrap());
    let set = |query, left, right| {
        Arc::new(
            NativeRelationDeclaration::sql(query, vec![("a".into(), left), ("b".into(), right)])
                .unwrap(),
        )
    };
    let union = "SELECT k FROM a UNION ALL SELECT k FROM b";
    let decl = set(
        "SELECT k FROM a UNION ALL SELECT * FROM b",
        scan.clone(),
        scan.clone(),
    );
    assert!(decl.suggested_columns().is_empty());
    let mut branch = set(union, scan.clone(), scan);
    assert_eq!(
        branch.suggested_columns().into_values().next(),
        Some(["k".into()].into())
    );
    for _ in 0..9 {
        branch = set(union, branch.clone(), branch);
    }
    assert!(branch.suggested_columns().is_empty());
}

#[test]
fn declared_discovery_lends_each_join_input_once_and_checks_hidden_cells() {
    use std::fmt::Write;

    let fixture = Fixture::new();
    let a = fixture.0.join("left.csv");
    let b = fixture.0.join("right.tsv");
    let mut left = "id,value,ignored\n".to_owned();
    let mut right = "key_id\tweight\tguard\n".to_owned();
    for id in 0..10_481 {
        writeln!(left, "{id},5,unchanged").unwrap();
        writeln!(right, "{id}\t2\t0").unwrap();
    }
    fs::write(&a, &left).unwrap();
    fs::write(&b, &right).unwrap();
    let sql = format!(
        "SELECT SUM(f.value) AS total, SUM(d.weight) AS hits FROM '{}' AS f \
         LEFT JOIN '{}' AS d ON f.id=d.key_id",
        a.display(),
        b.display()
    );
    let mut request = Fixture::request(&a, "csv", sql);
    for (path, format, schema) in [
        (&a, "csv", "id:int64,value:int64,ignored:utf8"),
        (&b, "tsv", "key_id:int64,weight:int64,guard:int64"),
    ] {
        request.source_bindings_mut().insert(
            path.display().to_string(),
            super::super::super::super::PublicSourceBinding {
                input_format: format.into(),
                source_schema: Some(schema.into()),
                memory_input: None,
                table_snapshot: None,
            },
        );
    }
    let token = CancellationToken::default();
    let bytes = (left.len() + right.len()) as u64;
    for lanes in [1, 2] {
        request.resources.max_parallelism = Some(lanes.to_string());
        let operation = Fixture::prepare(&request).unwrap();
        for expected in [0, bytes] {
            let result = operation.collect_jsonl(&token).unwrap();
            let row =
                serde_json::from_str::<serde_json::Value>(result.result_jsonl.value()).unwrap();
            assert_eq!(row["total"].as_f64(), Some(52405.0));
            assert_eq!(row["hits"].as_f64(), Some(20962.0));
            assert!(result.execution.native_io_certificate.is_certified());
            let metrics = result.execution.input.unwrap();
            assert_eq!(metrics.columnar_projected_columns, 4);
            assert_eq!(metrics.columnar_schema_discovery_read_bytes, bytes);
            assert_eq!(metrics.columnar_data_read_bytes, expected, "{lanes} lanes");
        }
    }
    fs::write(&b, format!("{right}0\t2\tbroken\n")).unwrap();
    let error = Fixture::prepare(&request)
        .err()
        .expect("hidden build field");
    assert!(error.to_string().contains("guard"), "{error}");
}

#[test]
fn declared_discovery_carries_demand_through_composed_joins_and_full_row_distinct() {
    use std::sync::Arc;
    let scan = |path| Arc::new(NativeRelationDeclaration::scan(path).unwrap());
    let fact = scan("one.csv");
    let dim = scan("two.csv");
    let shape = "SELECT f.bucket AS k,f.amount AS v,d.name AS label FROM \
        (SELECT * FROM left_input AS f INNER JOIN right_input AS d ON f.id=d.key_id)";
    let join = |left, right| {
        Arc::new(
            NativeRelationDeclaration::sql(
                shape,
                vec![("left_input".into(), left), ("right_input".into(), right)],
            )
            .unwrap(),
        )
    };
    let query = NativeRelationDeclaration::sql(
        "SELECT k,label,SUM(v) AS total FROM t GROUP BY k,label",
        vec![("t".into(), join(fact.clone(), dim))],
    )
    .unwrap();
    let hints = query.suggested_columns();
    assert_eq!(hints.len(), 2);
    for names in hints.values() {
        for name in ["bucket", "amount", "name", "id", "key_id"] {
            assert!(names.contains(name), "{name} missing in {names:?}");
        }
        assert!(!names.contains("total"));
    }
    let repeated = join(fact.clone(), fact.clone()).suggested_columns();
    assert_eq!(repeated.len(), 1);
    assert_eq!(repeated.values().next(), hints.values().next());
    let projected = Arc::new(
        NativeRelationDeclaration::sql("SELECT a,b FROM t", vec![("t".into(), fact.clone())])
            .unwrap(),
    );
    let distinct = Arc::new(projected.unary("distinct_rows", "*", None).unwrap());
    let outer =
        NativeRelationDeclaration::sql("SELECT a FROM t", vec![("t".into(), distinct)]).unwrap();
    assert_eq!(
        outer.suggested_columns().into_values().next(),
        Some(["a".into(), "b".into()].into())
    );
    let all = Arc::new(fact.unary("distinct_rows", "*", None).unwrap());
    let outer = NativeRelationDeclaration::sql("SELECT a FROM t", vec![("t".into(), all)]).unwrap();
    assert!(outer.suggested_columns().is_empty());
}

#[test]
fn declared_discovery_requires_full_input_below_each_limit_across_declarations() {
    use shardloom_vortex::relational_query::{
        VortexRelationalLimit, VortexRelationalPipeline, VortexRelationalPlan as Plan,
        VortexRelationalStage as Stage,
    };
    use std::sync::Arc;
    let scan = Arc::new(NativeRelationDeclaration::scan("fixture.csv").unwrap());
    let columns = |declaration: &NativeRelationDeclaration| {
        declaration.suggested_columns().into_values().next()
    };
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
        assert_eq!(columns(&sql(query, scan.clone())), None, "{query}");
    }
    for pipeline in [false, true] {
        let project = sql("SELECT n FROM t", scan.clone());
        let prefix = limit(project, 1, pipeline);
        assert_eq!(columns(&prefix), None);
        assert_eq!(columns(&sql("SELECT sum(n) FROM t", prefix)), None);
        for query in [
            "SELECT sum(n) AS total FROM t",
            "SELECT n FROM t ORDER BY n",
        ] {
            let all = sql(query, scan.clone());
            assert_eq!(columns(&limit(all.clone(), 0, pipeline)), None);
            assert_eq!(columns(&limit(all, 1, pipeline)), Some(["n".into()].into()));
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
    assert_eq!(
        declaration.suggested_columns().into_values().next(),
        Some(["n".into()].into())
    );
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

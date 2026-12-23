//! The same native relational plan serves explicit joins, products and
//! correlated predicates. Exercise SQL name binding with real typed files.
use super::*;

fn query(sql: &str) -> Vec<Value> {
    collect_rows(&prepare_file_sql(sql))
}

#[test]
fn generated_aggregate_inputs_keep_direct_and_computed_dependencies_only() {
    let source = fixture();
    for from in [
        format!("'{source}' AS a, '{source}' AS b WHERE a.value=b.value"),
        format!("'{source}' AS a INNER JOIN '{source}' AS b ON a.value=b.value"),
    ] {
        let sql = format!(
            "SELECT a.value AS k, SUM(b.value + 1) AS n, COUNT(a.value) AS c \
             FROM {from} GROUP BY a.value ORDER BY k"
        );
        let (_session, prepared) = prepare_file_sql(&sql);
        let answer = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let certificate = &answer.execution.native_io_certificate;
        assert!(certificate.is_certified());
        let contracts = &certificate.file_scans.contracts;
        assert_eq!(contracts.len(), 2);
        for scan in contracts {
            assert_eq!(scan.projected_columns.as_deref().unwrap(), ["value"]);
        }
        let rows = answer
            .result_jsonl
            .value()
            .lines()
            .map(|row| serde_json::from_str::<Value>(row).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            rows,
            (1..=5)
                .map(|k| json!({"k":k,"n":f64::from(k+1),"c":1}))
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn computed_group_and_correlated_measure_keep_filter_and_input_columns() {
    let source = fixture();
    let rows = query(&format!(
        "SELECT a.value + 1 AS k, SUM(a.metric + 1) FILTER (WHERE a.value <= 3) AS n, MAX(a.metric) AS m FROM '{source}' AS a GROUP BY a.value + 1 ORDER BY k"
    ));
    assert_eq!(
        rows,
        (1..=5)
            .map(|k| json!({"k":k+1,"n":(k<=3).then_some(f64::from(k*10+1)),"m":k*10}))
            .collect::<Vec<_>>()
    );
    let rows = query(&format!(
        "SELECT a.value AS k FROM '{source}' AS a WHERE a.metric < (SELECT SUM(b.metric + 1) FROM '{source}' AS b WHERE b.value = a.value) ORDER BY k"
    ));
    assert_eq!(rows, (1..=5).map(|k| json!({"k":k})).collect::<Vec<_>>());
}

#[test]
fn product_keys_connect_nonadjacent_sources_and_keep_duplicate_rows_and_aliases() {
    let dir = TestDir::new("nonadjacent-product");
    let input = |name: &str, cols: &[(&str, Vec<Option<i64>>)]| {
        let path = dir.join(name);
        write_parquet_rows(&path, &batch_i64(cols), 2);
        path.display().to_string()
    };
    let a = input("a.parquet", &[("id", vec![Some(2), Some(1), None])]);
    let b = input("b.parquet", &[("id", vec![Some(4), Some(5)])]);
    let c = input(
        "c.parquet",
        &[
            ("p", vec![Some(2), Some(2), Some(1), None, Some(8)]),
            ("q", vec![Some(4), Some(4), Some(5), Some(5), Some(4)]),
            (
                "amount",
                vec![Some(12), Some(10), Some(8), Some(3), Some(9)],
            ),
        ],
    );
    for from in [
        format!("'{a}' a, '{b}' b, '{c}' c WHERE c.q = b.id AND a.id = c.p AND c.amount > b.id"),
        format!(
            "'{a}' a CROSS JOIN '{b}' b CROSS JOIN '{c}' c WHERE c.p = a.id AND c.q = b.id AND c.amount > b.id"
        ),
        format!(
            "'{a}' a JOIN '{c}' c ON a.id = c.p JOIN '{b}' b ON b.id = c.q WHERE c.amount > b.id"
        ),
    ] {
        let sql = format!(
            "SELECT a.id AS parent, b.id AS child, c.amount AS qty FROM {from} ORDER BY qty"
        );
        assert_eq!(
            query(&sql),
            vec![
                json!({"parent":1,"child":5,"qty":8}),
                json!({"parent":2,"child":4,"qty":10}),
                json!({"parent":2,"child":4,"qty":12}),
            ],
            "{sql}"
        );
    }
}

#[test]
fn filtered_left_join_preserves_unmatched_and_duplicate_rows_with_nullable_like() {
    let dir = TestDir::new("build-join");
    let a = dir.join("a.parquet");
    let b = dir.join("b.parquet");
    write_parquet_rows(
        &a,
        &batch_i64(&[("k", vec![Some(8), Some(2), Some(3), None])]),
        2,
    );
    write_parquet_rows(
        &b,
        &batch_i64_str(
            &[
                ("k", vec![Some(2), Some(8), Some(8), Some(8), Some(3), None]),
                (
                    "v",
                    vec![Some(1), Some(2), Some(3), Some(4), Some(5), Some(6)],
                ),
            ],
            &[(
                "label",
                vec![
                    None,
                    Some("red ball"),
                    Some("red-blue"),
                    Some("blue red"),
                    Some("red-blue"),
                    Some("other"),
                ],
            )],
        ),
        2,
    );
    for on in [
        "b.k = a.k AND b.label NOT LIKE '%red%blue%'",
        "b.label NOT LIKE '%red%blue%' AND a.k = b.k",
    ] {
        let sql = format!(
            "SELECT a.k AS k, b.v AS v FROM '{}' a LEFT JOIN '{}' b ON {on}",
            a.display(),
            b.display()
        );
        assert_eq!(
            query(&sql),
            vec![
                json!({"k":8,"v":2}),
                json!({"k":8,"v":4}),
                json!({"k":2,"v":null}),
                json!({"k":3,"v":null}),
                json!({"k":null,"v":null}),
            ],
            "{sql}"
        );
    }
}

#[test]
fn product_exists_correlates_per_key_and_applies_null_sensitive_residual_before_anti_join() {
    let dir = TestDir::new("product-exists");
    let a = dir.join("outer.parquet");
    let b = dir.join("inner.parquet");
    write_parquet_rows(
        &a,
        &batch_i64(&[
            ("id", vec![Some(1), Some(2), Some(3), Some(4), Some(5)]),
            ("k", vec![Some(1), Some(2), Some(3), Some(4), Some(5)]),
            ("v", vec![Some(10), Some(10), Some(10), None, Some(0)]),
        ]),
        2,
    );
    write_parquet_rows(
        &b,
        &batch_i64(&[
            (
                "k",
                vec![Some(1), Some(1), Some(1), Some(2), Some(3), Some(4), None],
            ),
            (
                "v",
                vec![
                    Some(10),
                    Some(12),
                    Some(12),
                    None,
                    Some(10),
                    Some(6),
                    Some(6),
                ],
            ),
        ]),
        2,
    );
    let (a, b) = (a.display(), b.display());
    for (negation, expected) in [("", vec![1]), ("NOT", vec![2, 3, 4, 5])] {
        let sql = format!(
            "SELECT a.id AS found FROM '{a}' a, '{a}' copy
            WHERE {negation} EXISTS (SELECT 1 FROM '{b}' b
            WHERE b.v <> a.v AND a.k=b.k AND b.v > 0) AND a.id=copy.id ORDER BY found"
        );
        assert_eq!(
            query(&sql),
            expected
                .into_iter()
                .map(|k| json!({"found":k}))
                .collect::<Vec<_>>(),
            "{sql}"
        );
    }
}

#[test]
fn product_keeps_ordered_float_reductions_even_under_a_total_group_sort() {
    let dir = TestDir::new("product-float-order");
    let a = dir.join("a.parquet");
    let b = dir.join("b.parquet");
    write_parquet_rows(
        &a,
        &batch_i64(&[
            ("id", vec![Some(3), Some(1), Some(2)]),
            ("group_id", vec![Some(1); 3]),
        ]),
        2,
    );
    let right = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Float64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![3, 2, 1, 4])),
            Arc::new(arrow_array::Float64Array::from(vec![1e20, 1., -1e20, 5.])),
        ],
    )
    .unwrap();
    write_parquet_rows(&b, &right, 2);
    let product = format!("'{}' a, '{}' b WHERE a.id=b.id", a.display(), b.display());
    for suffix in ["", " GROUP BY a.group_id ORDER BY a.group_id"] {
        let sql = format!(
            "SELECT sum(b.v) AS total, avg(b.v) AS mean, sum(b.v + 0.0) AS computed FROM {product}{suffix}"
        );
        assert_eq!(
            query(&sql),
            vec![json!({"total":1.0,"mean":1.0/3.0,"computed":1.0})],
            "{sql}"
        );
    }
}

#[test]
fn product_keeps_encounter_order_for_direct_output_and_prefix_consumers() {
    let dir = TestDir::new("product-prefix");
    let a = dir.join("a.parquet");
    let b = dir.join("b.parquet");
    write_parquet_rows(&a, &batch_i64(&[("k", vec![Some(9), Some(1)])]), 2);
    write_parquet_rows(
        &b,
        &batch_i64(&[
            ("k", vec![Some(1), Some(9), Some(9), None]),
            ("v", vec![Some(3), Some(2), Some(7), Some(8)]),
        ]),
        2,
    );
    let base = format!(
        "SELECT b.v AS v FROM '{}' a, '{}' b WHERE a.k=b.k",
        a.display(),
        b.display()
    );
    assert_eq!(
        query(&base),
        vec![json!({"v":2}), json!({"v":7}), json!({"v":3})]
    );
    assert_eq!(query(&format!("{base} LIMIT 1")), vec![json!({"v":2})]);
    let product = format!("'{}' a, '{}' b WHERE a.k=b.k", a.display(), b.display());
    for (statement, expected) in [
        (
            format!("SELECT a.k AS k FROM {product} GROUP BY a.k LIMIT 1"),
            json!({"k":9}),
        ),
        (
            format!(
                "SELECT a.k AS k, count(*) AS n FROM {product} GROUP BY a.k ORDER BY a.k - a.k LIMIT 1"
            ),
            json!({"k":9,"n":2}),
        ),
        (
            format!("SELECT b.v AS v FROM {product} ORDER BY b.k - a.k LIMIT 1"),
            json!({"v":2}),
        ),
    ] {
        assert_eq!(query(&statement), vec![expected], "{statement}");
    }
    assert_eq!(
        query(&format!(
            "SELECT sum(v) AS total FROM ({base} LIMIT 2) chosen"
        )),
        vec![json!({"total":9.0})]
    );
}

#[test]
fn integer_division_and_cast_keep_truncation_across_half_boundaries() {
    let dir = TestDir::new("integer-division");
    let path = dir.join("ticks.parquet");
    let days = [
        -76, -75, -74, -46, -45, -44, -16, -15, -14, 0, 14, 15, 16, 44, 45, 46, 74, 75, 76,
    ];
    let mut values = days.into_iter().map(Some).collect::<Vec<_>>();
    values.push(None);
    write_parquet_rows(&path, &batch_i64(&[("n", values)]), 3);
    let sql = format!(
        "SELECT CAST(n / 30 AS BIGINT) AS period FROM '{}'",
        path.display()
    );
    let mut expected = [
        -2, -2, -2, -1, -1, -1, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 2, 2, 2,
    ]
    .into_iter()
    .map(|value| json!({"period":value}))
    .collect::<Vec<_>>();
    expected.push(json!({"period":null}));
    assert_eq!(query(&sql), expected);
}

#[test]
fn grouped_membership_keeps_the_final_projection_and_having() {
    let dir = TestDir::new("grouped-membership");
    let path = dir.join("facts.parquet");
    let keys = vec![Some(1), Some(2), None, Some(2), Some(1), Some(3)];
    let vals = vec![Some(3), Some(1), Some(99), Some(1), Some(4), None];
    write_parquet_rows(&path, &batch_i64(&[("k", keys), ("v", vals)]), 2);
    let path = path.display();
    for (key, expected) in [("g.k", 1), ("g.k + 1", 2)] {
        let sql = format!(
            "SELECT a.k AS id, count(*) AS n FROM '{path}' a, '{path}' b
             WHERE a.k = b.k AND b.k IN (
                 SELECT {key} AS candidate FROM '{path}' g GROUP BY g.k HAVING sum(g.v) > 4
             ) GROUP BY a.k"
        );
        assert_eq!(query(&sql), vec![json!({"id":expected,"n":4})], "{sql}");
    }
}

#[test]
fn derived_alias_lists_bind_expanded_outputs_by_position_once() {
    let dir = TestDir::new("derived-alias");
    let p = dir.join("values.parquet");
    write_parquet_rows(
        &p,
        &batch_i64(&[("k", vec![Some(1), Some(2)]), ("v", vec![Some(4), Some(3)])]),
        1,
    );
    let p = p.display();
    for (sql, second_keys) in [
        (
            format!(
                "SELECT r.v AS first_key, r.k AS second_key FROM (SELECT * FROM '{p}') AS r(v,k) ORDER BY first_key"
            ),
            [json!(4), json!(3)],
        ),
        (
            format!(
                "WITH r(v,k) AS (SELECT k, sum(v) AS total FROM '{p}' GROUP BY k) SELECT v AS first_key, k AS second_key FROM r ORDER BY first_key"
            ),
            [json!(4.0), json!(3.0)],
        ),
    ] {
        assert_eq!(
            query(&sql),
            vec![
                json!({"first_key":1,"second_key":second_keys[0]}),
                json!({"first_key":2,"second_key":second_keys[1]})
            ],
            "{sql}"
        );
    }
    for (names, detail) in [
        ("one", "1 names for 2 output columns"),
        ("a,a", "duplicate column alias"),
        ("a,b,c", "3 names for 2 output columns"),
    ] {
        let sql = format!("SELECT * FROM (SELECT * FROM '{p}') r({names})");
        let error = try_prepare_file_sql(&sql).err().unwrap().to_string();
        assert!(error.contains(detail), "{sql}: {error}");
    }
}

#[test]
fn extract_calendar_parts_use_typed_date_fields_including_nulls() {
    let dir = TestDir::new("calendar-parts");
    let path = dir.join("calendar.parquet");
    let batch = RecordBatch::try_from_iter([(
        "day_value",
        Arc::new(arrow_array::Date32Array::from(vec![
            Some(-1),
            Some(19782),
            None,
        ])) as Arc<dyn arrow_array::Array>,
    )])
    .unwrap();
    write_parquet_rows(&path, &batch, 2);
    let sql = format!(
        "SELECT EXTRACT(YEAR FROM day_value) AS y, EXTRACT(month FROM day_value) AS m, EXTRACT(DAY FROM day_value) AS d FROM '{}'",
        path.display()
    );
    assert_eq!(
        query(&sql),
        vec![
            json!({"y":1969,"m":12,"d":31}),
            json!({"y":2024,"m":2,"d":29}),
            json!({"y":null,"m":null,"d":null})
        ]
    );
}

#[test]
fn decimal_predicates_bind_original_digits_and_preserve_numeric_case_results() {
    let dir = TestDir::new("decimal-predicate");
    let path = dir.join("amounts.parquet");
    let values = arrow_array::Decimal128Array::from(vec![
        Some(900_719_925_474_099_301_i128),
        Some(900_719_925_474_099_300),
        Some(-50),
        None,
    ])
    .with_precision_and_scale(20, 2)
    .unwrap();
    let batch =
        RecordBatch::try_from_iter([("amount", Arc::new(values) as Arc<dyn arrow_array::Array>)])
            .unwrap();
    write_parquet_rows(&path, &batch, 2);
    let p = path.display();
    let sql = format!(
        "SELECT count(*) AS hits FROM '{p}' WHERE amount = 9007199254740993.01 OR -0.500 = amount"
    );
    assert_eq!(query(&sql), vec![json!({"hits":2})]);
    let sql =
        format!("SELECT sum(CASE WHEN amount < 0 THEN amount ELSE 0 END) AS total FROM '{p}'");
    assert_eq!(query(&sql), vec![json!({"total":"decimal128(38,2):-50"})]);
    let sql = format!(
        "SELECT count(*) AS hits FROM '{p}' a, '{p}' b WHERE a.amount=CAST(b.amount AS decimal128(22,3))"
    );
    assert_eq!(query(&sql), vec![json!({"hits":3})]);
}

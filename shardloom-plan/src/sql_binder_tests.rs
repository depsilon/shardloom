// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::plan_ir::{PlanId, PlanLayer, PlanValidationStatus};

#[test]
fn cast_comparisons_bind_exact_literal_tokens_in_both_orders() {
    let decimal = |value| ScalarValue::Decimal128 {
        value,
        precision: 24,
        scale: 2,
    };
    for (target, token, expected) in [
        (
            "decimal(24,2)",
            "9007199254740993.01",
            decimal(900_719_925_474_099_301),
        ),
        ("numeric(24,2)", "(-1.2300)", decimal(-123)),
        ("numeric(24,2)", "-((+1.2300))", decimal(-123)),
        ("numeric(24,2)", "-(-1.2300)", decimal(123)),
        ("decimal128(24,2)", "+8", decimal(800)),
        ("numeric(24,2)", "1e1", decimal(1000)),
        ("decimal(24,2)", "'0.04'", decimal(4)),
        (
            "binary",
            "'a''東'",
            ScalarValue::Binary("a'東".as_bytes().to_vec()),
        ),
    ] {
        let cast = format!("TRY_CAST(x AS {target})");
        for (test, reversed) in [
            (format!("{cast} >= {token}"), false),
            (format!("{token} <= {cast}"), true),
        ] {
            let sql = format!("SELECT x FROM t WHERE {test}");
            let LogicalRelation::Project { input, .. } = bind_sql(&sql).unwrap().root else {
                panic!("{sql}")
            };
            let LogicalRelation::Filter { predicate, .. } = input.as_ref() else {
                panic!("{sql}")
            };
            let LogicalExpr::Compare { left, right, .. } = predicate else {
                panic!("{sql}")
            };
            let value = if reversed { left } else { right };
            assert_eq!(
                value.as_ref(),
                &LogicalExpr::Literal(expected.clone()),
                "{sql}"
            );
        }
    }
    for literal in ["123.00", "1.001", "-(1.001)", "'1.000'", "'invalid'"] {
        let sql = format!("SELECT x FROM t WHERE CAST(x AS decimal(4,2)) < {literal}");
        assert!(
            matches!(
                bind_sql_authoritative(&sql),
                Err(SqlBindErrorKind::AuthoritativeRejection(_))
            ),
            "{sql}"
        );
    }
}

#[test]
fn flat_predicates_keep_term_order_without_linear_nesting() {
    fn visit(expr: &LogicalExpr, depth: usize, names: &mut Vec<String>) {
        assert!(depth <= 8, "a flat predicate acquired linear nesting");
        if let LogicalExpr::Column { name, .. } = expr {
            names.push(name.clone());
        }
        expr.for_each_child(|child| visit(child, depth + 1, names));
    }

    let names = (0..65).map(|i| format!("x{i}")).collect::<Vec<_>>();
    for op in [" AND ", " OR "] {
        let chain = names
            .iter()
            .map(|name| format!("{name} IS NOT NULL"))
            .collect::<Vec<_>>()
            .join(op);
        let sql = format!("SELECT x0 FROM t WHERE {chain}");
        let mut syntax = SqlRoutingSyntax::default();
        let (bound, _) = bind_sql_for_route(&sql, Some(&mut syntax)).unwrap();
        assert_eq!(
            syntax.single_source.unwrap().where_clause.as_deref(),
            Some(chain.as_str())
        );
        let LogicalRelation::Project { input, .. } = bound.root else {
            panic!("project")
        };
        let LogicalRelation::Filter { predicate, .. } = input.as_ref() else {
            panic!("filter")
        };
        let mut order = vec![];
        visit(predicate, 0, &mut order);
        assert_eq!(order, names);
    }
}

#[test]
fn unbounded_non_associative_arithmetic_is_rejected_during_binding() {
    let limit = MAX_SQL_NESTING_DEPTH;
    let admitted = format!("SELECT x{} AS result FROM t", " - 1".repeat(limit));
    assert!(bind_sql_authoritative(&admitted).is_ok());
    for expression in [
        format!("x{}", " - 1".repeat(4096)),
        format!("x{}", " IS NOT NULL".repeat(limit + 1)),
        format!("CASE {} END", "WHEN x = 1 THEN 2 ".repeat(limit + 1)),
        format!("abs(x{})", " - 1".repeat(limit)),
    ] {
        let sql = format!("SELECT {expression} AS result FROM t");
        let Err(SqlBindErrorKind::AuthoritativeRejection(error)) = bind_sql_authoritative(&sql)
        else {
            panic!("a deep expression must be refused without reassociation");
        };
        assert!(error.to_string().contains("24 levels"), "{error}");
    }
}

#[test]
fn execution_binding_avoids_inspection_work_and_keeps_the_same_tree() {
    let sql = "  WITH t AS (SELECT id FROM orders WHERE id > :n)
               SELECT a.id FROM t AS a JOIN t AS b ON a.id = b.id
               WHERE EXISTS (SELECT id FROM 'orders' AS c WHERE c.id = a.id);  ";
    let mut route = SqlRoutingSyntax::default();
    SOURCE_SUMMARY_VISITS.set(0);
    let (bound, syntax) = bind_sql_declaration(sql, Some(&mut route)).unwrap();
    assert_eq!(SOURCE_SUMMARY_VISITS.get(), 0);
    assert!(std::ptr::eq(
        bound.normalized_sql,
        sql.trim().trim_end_matches(';')
    ));

    let (plan, public_syntax) = bind_sql_with_syntax(sql).unwrap();
    assert!(SOURCE_SUMMARY_VISITS.get() >= 4);
    assert_eq!(syntax, public_syntax);
    assert_eq!(BoundSqlPlan::from(bound), plan);
    assert_eq!(
        plan.source_refs
            .iter()
            .map(|r| (r.reference.as_str(), r.quoted_path))
            .collect::<Vec<_>>(),
        [("orders", false), ("t", false), ("orders", true)]
    );
}

#[test]
fn route_syntax_reuses_ast_offsets_and_never_survives_rejection() {
    let mut route = SqlRoutingSyntax::default();
    for (sql, sources, limit) in [
        (
            "  SELECT 'é' AS note, COUNT(*) FROM 't''é.vortex' /* LIMIT 3 */ ;  ",
            1,
            false,
        ),
        (
            "\n SELECT id FROM (SELECT id FROM t LIMIT 1) AS inner_t",
            1,
            false,
        ),
        (
            " SELECT k FROM t WHERE label IS DISTINCT FROM 'n' LIMIT 0",
            1,
            true,
        ),
        (
            "WITH u AS (SELECT id FROM x) SELECT id FROM u UNION ALL SELECT id FROM y LIMIT 2",
            3,
            true,
        ),
        (
            "SELECT 'FROM fake' AS label,EXTRACT(YEAR FROM ts) AS year FROM \"real\"",
            1,
            false,
        ),
    ] {
        let _ = bind_sql_for_route(sql, Some(&mut route));
        assert_eq!(route, SqlRoutingSyntax::inspect(sql), "{sql}");
        assert_eq!(route.sources.len(), sources, "{sql}");
        assert_eq!(route.has_top_level_limit, limit, "{sql}");
        assert_eq!(route.sources, extract_source_ref_spans(sql), "{sql}");
        assert_eq!(
            route.has_top_level_limit,
            inspect_sql(sql).unwrap().has_top_level_limit
        );
        assert_eq!(route.relational, is_relational_sql_candidate(sql));
    }
    let sql = " \n  SELECT n IS NOT DISTINCT FROM 42 AS ok FROM 't''é.vortex' LIMIT 1";
    bind_sql_for_route(sql, Some(&mut route)).unwrap();
    let span = &route.sources[0];
    assert_eq!(&sql[span.start..span.end], "'t''é.vortex'");
    assert_eq!(
        route.single_source.as_ref().unwrap().projection,
        "n IS NOT DISTINCT FROM 42 AS ok"
    );
    for raw in ["SELECT ? FROM t", " ", "SELECT :2 FROM t"] {
        assert!(bind_sql_for_route(raw, Some(&mut route)).is_err());
        assert_eq!(route, SqlRoutingSyntax::default());
    }
}

#[test]
fn unaliased_measures_keep_utf8_offsets_in_binding_order() {
    let sql = "  WITH q AS (SELECT 'é' AS label,SUM( value + 1 ) AS n,MAX(2) FROM t) \
                SELECT '日' AS tag,SUM(n + 2),COUNT(*) FILTER (WHERE n > 1) FROM q AS a; ";
    let (bound, syntax) = bind_sql_with_syntax(sql).unwrap();
    assert!(!syntax.positional_names);
    let starts = syntax
        .reduction_offsets
        .iter()
        .map(|start| {
            let suffix = &bound.normalized_sql[*start..];
            suffix.split_once('(').unwrap().0
        })
        .collect::<Vec<_>>();
    assert_eq!(starts, ["SUM", "COUNT", "MAX"]);
    assert_eq!(bind_sql(sql).unwrap(), bound);
    for sql in [
        "SELECT SUM(x) / COUNT(*) FROM t",
        "SELECT SUM(x), CAST(1 AS INT) FROM t",
        "SELECT SUM(x) FROM t f",
        "SELECT SUM(x), COUNT(*) n FROM t",
        r#"SELECT SUM(x), COUNT(*) AS "n" FROM t"#,
    ] {
        let (_, syntax) = bind_sql_with_syntax(sql).unwrap();
        assert!(syntax.positional_names, "{sql}");
        assert!(syntax.reduction_offsets.is_empty(), "{sql}");
    }
}

#[test]
fn expression_walks_stop_at_query_scopes_and_short_circuit() {
    let bound = bind_sql(
        "SELECT SUM(DISTINCT x ORDER BY y) FILTER (WHERE ok), k IN (SELECT z FROM nested) FROM t",
    )
    .unwrap();
    let LogicalRelation::Project { items, .. } = &bound.root else {
        panic!()
    };
    let item = |idx: usize| match &items[idx] {
        LogicalProjectionItem::Expr { expr, .. } => expr.as_ref(),
        _ => panic!(),
    };
    let mut names = Vec::new();
    for expr in [item(0), item(1)] {
        expr.for_each_child(|child| {
            if let LogicalExpr::Column { name, .. } = child {
                names.push(name.as_str());
            }
        });
    }
    assert_eq!(names, ["x", "ok", "y", "k"]);
    assert!(item(1).subquery().is_some());
    let mut visited = 0;
    let result = item(0).try_for_each_child(|_| {
        visited += 1;
        if visited == 2 { Err("stop") } else { Ok(()) }
    });
    assert_eq!((result, visited), (Err("stop"), 2));
    let mut remaining = 1;
    assert!(item(0).any_child(|_| {
        remaining -= 1;
        true
    }));
    assert_eq!(remaining, 0);
}

#[test]
fn predicate_shape_checks_top_level_tokens_only() {
    for raw in [
        "v BETWEEN -1 AND +4",
        "v+1 >= 2",
        "v IS NOT NULL",
        "x>0 AND y<3",
        "x IN (1,2)",
    ] {
        assert!(has_top_level_predicate(raw).unwrap(), "{raw}");
    }
    for raw in [
        "'x>2'",
        "-- note\nSELECT x FROM t WHERE v>0",
        "CASE\nWHEN v>0 THEN x END",
        "func(x>0)",
        "\"and\" + 1",
        "arr[1>0]",
    ] {
        assert!(!has_top_level_predicate(raw).unwrap(), "{raw}");
    }
    assert!(has_top_level_predicate("a<b<c").is_err());
}

#[test]
fn binds_single_source_filter_aggregate_sort_limit_and_native_document() {
    let sql = "SELECT customer_id, COUNT(*) AS orders, SUM(amount) FILTER (WHERE amount > 0) AS total \
               FROM 'data/orders.vortex' \
               WHERE region = 'us-east' AND status IS DISTINCT FROM 'cancelled' \
               GROUP BY customer_id HAVING COUNT(*) >= :min_orders \
               ORDER BY total DESC NULLS LAST LIMIT 25 OFFSET 5";
    let bound = bind_sql(sql).expect("valid SQL should bind");
    assert_eq!(
        bound.named_parameters,
        BTreeSet::from(["min_orders".to_string()])
    );
    assert_eq!(
        bound.source_refs,
        vec![SqlSourceRef {
            reference: "data/orders.vortex".to_string(),
            quoted_path: true,
        }]
    );
    let doc = bound
        .to_native_plan_document(PlanId::new("sql.orders").unwrap())
        .expect("document builds");
    assert_eq!(doc.layer, PlanLayer::Logical);
    assert_eq!(doc.validation.status, PlanValidationStatus::Valid);
    assert!(!doc.validation.fallback_execution_allowed);
    assert!(
        doc.nodes
            .iter()
            .any(|n| n.label.starts_with("scan:data/orders.vortex"))
    );
    assert!(
        doc.nodes
            .iter()
            .any(|n| n.kind == NativePlanNodeKind::Filter)
    );
    assert!(
        doc.nodes
            .iter()
            .any(|n| n.kind == NativePlanNodeKind::Aggregate)
    );
    assert!(doc.nodes.iter().any(|n| n.kind == NativePlanNodeKind::Sort));
    assert!(
        doc.nodes
            .iter()
            .any(|n| n.kind == NativePlanNodeKind::Limit)
    );
}

#[test]
fn native_v1_records_unrepresentable_operators_without_inventing_scans() {
    use crate::plan_ir::PlanPortabilityReport;

    for (sql, label, scans) in [
        (
            "SELECT id FROM a UNION ALL SELECT id FROM b",
            "set:Union:distinct=false",
            2,
        ),
        (
            "SELECT id FROM a INTERSECT SELECT id FROM b",
            "set:Intersect:distinct=true",
            2,
        ),
        (
            "SELECT id FROM a EXCEPT SELECT id FROM b",
            "set:Except:distinct=true",
            2,
        ),
        (
            "SELECT row_number() OVER (ORDER BY id) AS n FROM a",
            "window:specs=1",
            1,
        ),
    ] {
        let bound = bind_sql(sql).unwrap();
        let doc = bound
            .to_native_plan_document(PlanId::new("sql.unsupported").unwrap())
            .unwrap();
        let restored =
            NativePlanDocument::from_native_serialized(&doc.to_native_serialized()).unwrap();
        for mut document in [doc, restored] {
            assert_eq!(
                document
                    .nodes
                    .iter()
                    .filter(|node| node.kind == NativePlanNodeKind::Scan)
                    .count(),
                scans,
                "{sql}"
            );
            let node = document
                .nodes
                .iter()
                .find(|node| node.label == label)
                .expect("operator label");
            assert_eq!(node.kind, NativePlanNodeKind::Unsupported, "{sql}");
            let proof = PlanPortabilityReport::native_skeleton(&document);
            assert_eq!(
                proof.unsupported_nodes,
                [format!("{}:unsupported", node.id.as_str())]
            );
            assert!(
                !proof.runtime_execution
                    && !proof.fallback_attempted
                    && !proof.fallback_execution_allowed
            );
            for _ in 0..2 {
                assert_eq!(
                    document.validation.status,
                    PlanValidationStatus::Unsupported
                );
                assert_eq!(document.validation.diagnostics.len(), 1);
                assert!(document.has_errors());
                assert!(!document.validation.fallback_execution_allowed);
                document.validate_skeleton();
            }
            document
                .nodes
                .retain(|node| node.kind != NativePlanNodeKind::Unsupported);
            document.validate_skeleton();
            assert_eq!(document.validation.status, PlanValidationStatus::Valid);
            assert!(!document.has_errors());
        }
    }
}

#[test]
fn binds_asof_left_join_tolerance_and_cte_materialization() {
    let sql = "WITH quotes AS MATERIALIZED (SELECT ts, sym, bid FROM 'quotes.vortex') \
               SELECT t.id, q.bid FROM 'trades.vortex' t \
               ASOF LEFT JOIN quotes q MATCH_CONDITION (t.ts >= q.ts) ON t.sym = q.sym TOLERANCE 500 \
               LIMIT 100";
    let bound = bind_sql(sql).expect("ASOF LEFT JOIN + TOLERANCE binds");
    let LogicalRelation::WithCte { ctes, body, .. } = &bound.root else {
        panic!("expected CTE wrapper, got {:?}", bound.root);
    };
    assert_eq!(ctes.len(), 1);
    assert_eq!(ctes[0].materialized, Some(true));
    let LogicalRelation::Limit { input, .. } = body.as_ref() else {
        panic!("expected Limit");
    };
    let LogicalRelation::Project { input, .. } = input.as_ref() else {
        panic!("expected Project");
    };
    let LogicalRelation::Join {
        join_type,
        tolerance,
        match_condition,
        on,
        ..
    } = input.as_ref()
    else {
        panic!("expected Join");
    };
    assert_eq!(*join_type, LogicalJoinType::AsOfLeft);
    assert_eq!(*tolerance, Some(500));
    assert!(match_condition.is_some());
    assert!(on.is_some());
}

#[test]
fn binds_windows_sets_subqueries_and_typed_literals() {
    let sql = "SELECT id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rk, \
               CAST(amount AS DECIMAL(18, 2)) AS amt, DATE '2026-11-23' AS dt \
               FROM 'emp.vortex' WHERE id IN (SELECT manager_id FROM 'mgr.vortex') \
               UNION ALL SELECT id, 1 AS rk, CAST(0 AS DECIMAL(18, 2)) AS amt, DATE '2026-11-23' AS dt FROM 'contractors.vortex' LIMIT 50";
    let bound = bind_sql(sql).expect("window + set + subquery should bind");
    assert_eq!(bound.source_refs.len(), 3);
    let summary = inspect_sql(sql).expect("inspect works");
    assert!(summary.is_relational_candidate);
    assert!(summary.has_top_level_limit);
}

#[test]
fn converts_scalar_logical_expr_to_core_expression() {
    let sql =
        "SELECT (price + 10) * 2 AS adj, CAST(score AS INT64) AS s FROM 'items.vortex' LIMIT 1";
    let bound = bind_sql(sql).expect("binds");
    let LogicalRelation::Limit { input, .. } = &bound.root else {
        panic!("expected limit");
    };
    let LogicalRelation::Project { items, .. } = input.as_ref() else {
        panic!("expected project");
    };
    let LogicalProjectionItem::Expr { expr, .. } = &items[0] else {
        panic!("expected expr");
    };
    let core_expr = expr
        .try_into_core_expression("proj.0")
        .expect("core conversion");
    assert!(matches!(
        core_expr.kind,
        shardloom_core::ExpressionKind::Binary { .. }
    ));
    let LogicalProjectionItem::Expr {
        expr: cast_expr, ..
    } = &items[1]
    else {
        panic!("expected cast expr");
    };
    let core_cast = cast_expr
        .try_into_core_expression("proj.1")
        .expect("cast converts");
    assert!(matches!(
        core_cast.kind,
        shardloom_core::ExpressionKind::Cast { .. }
    ));
}

#[test]
fn extracts_utf8_multiline_spans_and_retires_comment_and_quote_bugs() {
    let sql = "-- FROM 'fake_in_comment.csv'\nSELECT 'FROM ''inner.csv''' AS label, a IS NOT DISTINCT FROM b AS eq /* JOIN 'comment.csv' */\nFROM 'реальные_данные.vortex' AS t\nWHERE a = '1' AND b BETWEEN 2 AND 5 LIMIT 10";
    let spans = extract_source_ref_spans(sql);
    assert_eq!(
        spans.len(),
        1,
        "must ignore comments, strings, IS NOT DISTINCT FROM"
    );
    assert_eq!(spans[0].value, "реальные_данные.vortex");
    assert!(spans[0].quoted);
    assert_eq!(
        &sql[spans[0].start..spans[0].end],
        "'реальные_данные.vortex'"
    );

    let where_idx = find_top_level_keyword(sql, "where")
        .unwrap()
        .expect("WHERE found");
    let after_where = &sql
        [where_idx + "WHERE".len()..find_top_level_keyword(sql, "limit").unwrap().unwrap()]
        .trim();
    assert_eq!(
        split_top_level_conjunctions(after_where),
        vec!["a = '1'", "b BETWEEN 2 AND 5"]
    );
}

#[test]
fn keyword_discovery_rejects_short_streams_and_keeps_unicode_byte_offsets() {
    for raw in [
        "",
        " ",
        "-- empty",
        "/* keyword */",
        "ORDER",
        "ORDER /* run out */",
    ] {
        assert_eq!(find_keyword_anywhere_outside_quotes(raw, "ORDER BY"), None);
    }
    let text = "SELECT '東💡', 'ORDER BY', amount FROM 'é.vortex' ORDER/*résumé*/ BY amount";
    assert_eq!(
        find_keyword_anywhere_outside_quotes(text, "order by"),
        text.rfind("ORDER")
    );
    let spans = extract_source_ref_spans(text);
    assert_eq!(spans.len(), 1);
    assert_eq!(&text[spans[0].start..spans[0].end], "'é.vortex'");
}

#[test]
fn binder_reuses_the_lexical_parameter_contract_for_unicode_and_unused_ctes() {
    let text = "WITH unused AS (SELECT :min AS v FROM 'é.vortex')\n\
                SELECT '中:literal', :n AS n FROM '😃.vortex' WHERE k >= :n /* :comment */";
    let names = BTreeSet::from(["min".to_owned(), "n".to_owned()]);
    assert_eq!(extract_named_parameters(text).unwrap(), names);
    assert_eq!(bind_sql(text).unwrap().named_parameters, names);
    for raw in [
        "SELECT : FROM t",
        "SELECT ? FROM t",
        "SELECT :2 FROM t",
        "SELECT :é FROM t",
    ] {
        let error = extract_named_parameters(raw).unwrap_err();
        assert!(matches!(bind_sql_authoritative(raw),
            Err(SqlBindErrorKind::AuthoritativeRejection(bound)) if bound == error));
    }
}

#[test]
fn token_helpers_handle_csv_binary_comparison_cte_and_single_source_shape() {
    assert_eq!(
        split_top_level_csv("a, CONCAT(b, ',', 'x''y'), arr[1, 2]").unwrap(),
        vec!["a", "CONCAT(b, ',', 'x''y')", "arr[1, 2]"]
    );

    // Binary operator selects rightmost top-level low-precedence op while skipping unary sign & scientific exponent.
    assert_eq!(
        find_top_level_binary_operator("-1.5e-3 + b - c", &['+', '-']).unwrap(),
        Some((12, '-'))
    );
    assert_eq!(
        find_top_level_binary_operator("-a", &['+', '-']).unwrap(),
        None
    );

    assert_eq!(
        find_top_level_comparison_operator("x + 1 >= 42").unwrap(),
        Some((6, ">=", shardloom_core::ComparisonOp::GtEq))
    );
    assert!(find_top_level_comparison_operator("x = 1 = 2").is_err());

    let ctes = extract_cte_definitions(
        "WITH RECURSIVE step_up(n) AS MATERIALIZED (SELECT 1 UNION ALL SELECT n + 1 FROM step_up WHERE n < 3) SELECT n FROM step_up LIMIT 5",
    )
    .unwrap();
    assert!(ctes.recursive);
    assert_eq!(ctes.definitions.len(), 1);
    assert_eq!(ctes.definitions[0].name, "step_up");
    assert_eq!(ctes.definitions[0].columns, vec!["n"]);
    assert!(ctes.definitions[0].materialized);
    assert_eq!(
        ctes.definitions[0].body_sql,
        "SELECT 1 UNION ALL SELECT n + 1 FROM step_up WHERE n < 3"
    );
    assert_eq!(ctes.tail_sql, "SELECT n FROM step_up LIMIT 5");

    let shape = extract_single_source_shape(
        "SELECT id, COUNT(*) AS n FROM 'events.vortex' WHERE id >= 10 GROUP BY id HAVING n > 1 ORDER BY id DESC LIMIT 5 OFFSET 1",
    )
    .expect("single-source shape");
    assert_eq!(shape.source_ref, "events.vortex");
    assert!(!shape.source_is_identifier);
    assert_eq!(shape.limit.as_deref(), Some("5"));
    assert_eq!(shape.offset.as_deref(), Some("1"));
}

#[test]
fn rejects_dml_ddl_positional_params_unclosed_quotes_and_excessive_nesting_deterministically() {
    for bad in [
        "DELETE FROM users WHERE id = 1",
        "CREATE TABLE x (id INT)",
        "SELECT * FROM 'a.vortex' WHERE id = ?",
        "SELECT * FROM 'a.vortex' WHERE id = $1",
        "SELECT * FROM 'unclosed",
        "SELECT * FROM 'a.vortex'; SELECT 1",
    ] {
        let err = bind_sql(bad).expect_err(bad);
        let msg = err.to_string();
        assert!(
            msg.contains("fallback"),
            "expected explicit no-fallback msg for `{bad}`: {msg}"
        );
    }

    let deep = format!("{}1{}", "(".repeat(30), ")".repeat(30));
    let err = find_top_level_keyword(&deep, "from").expect_err("depth > 24 rejected");
    assert!(err.to_string().contains("24 nesting levels"));
}

#[test]
fn inspect_sql_json_reports_source_free_generator_and_limits() {
    let values_json = inspect_sql_json("VALUES (1, 'a'), (2, 'b') LIMIT 5").unwrap();
    assert!(values_json.contains("\"statement_kind\":\"values\""));
    assert!(values_json.contains("\"is_source_free\":true"));
    assert!(values_json.contains("\"top_level_limit\":\"LIMIT 5\""));

    let gen_json =
        inspect_sql_json("SELECT value FROM generate_series(1, 5) WHERE value > 2").unwrap();
    assert!(gen_json.contains("\"is_source_free\":true"));
    assert!(gen_json.contains("\"is_generator\":true"));
}

#[test]
fn handles_single_source_shape_bounds_aliases_from_skipping_and_csv_slices() {
    assert_eq!(
        find_source_from_clause("SELECT a IS DISTINCT FROM b FROM 'x.vortex'").unwrap(),
        Some(28)
    );
    assert_eq!(
        find_source_from_clause("SELECT a IS NOT DISTINCT FROM b FROM 'x.vortex'").unwrap(),
        Some(32)
    );
    assert!(
        extract_single_source_shape("SELECT a FROM 'x.vortex' LIMIT 18446744073709551616")
            .is_none()
    );
    assert!(extract_single_source_shape("SELECT a FROM 'x.vortex' AS t").is_none());
    let zero_shape = extract_single_source_shape("SELECT a FROM 'x.vortex' LIMIT 00")
        .expect("leading zeroes normalize cleanly");
    assert_eq!(zero_shape.limit.as_deref(), Some("0"));
    assert_eq!(
        split_top_level_csv_slices("a, COALESCE(b, 'x,y'), c").unwrap(),
        vec!["a", "COALESCE(b, 'x,y')", "c"]
    );
}

#[test]
fn relational_candidate_detects_table_functions_and_nested_subqueries() {
    assert!(is_relational_sql_candidate(
        "SELECT * FROM SAMPLE((SELECT * FROM MELT((SELECT * FROM PIVOT((SELECT * FROM 'in.vortex' WHERE amount IS NOT NULL), '{}')) AS m)), '{}') AS sampled"
    ));
    assert!(is_relational_sql_candidate(
        "SELECT COALESCE((SELECT x FROM 'b.vortex'), 0) FROM 'a.vortex'"
    ));
    assert!(!is_relational_sql_candidate(
        "SELECT id, amount FROM 'in.vortex' WHERE amount > 0 LIMIT 5"
    ));
}

#[test]
fn binds_window_over_grouped_aggregate_named_window_and_exclude_frame() {
    let plan = bind_sql(
        "SELECT grp, SUM(amount) AS total, RANK() OVER (ORDER BY SUM(amount) DESC) AS rk, SUM(SUM(amount)) OVER w AS running FROM 'sales.vortex' GROUP BY grp WINDOW w AS (ORDER BY SUM(amount) DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)",
    )
    .expect("window over aggregate + named window + exclude binds");

    let LogicalRelation::Project { input, .. } = &plan.root else {
        panic!("expected Project root");
    };
    let LogicalRelation::Window {
        input: win_in,
        windows,
    } = input.as_ref()
    else {
        panic!("expected Window wrapping Aggregate");
    };
    assert!(
        matches!(win_in.as_ref(), LogicalRelation::Aggregate { aggregates, .. } if !aggregates.is_empty())
    );
    assert_eq!(windows.len(), 2);
    assert_eq!(
        windows[1]
            .1
            .frame
            .as_ref()
            .and_then(|f| f.exclusion.as_deref()),
        Some("CURRENT ROW")
    );
}

#[test]
fn handles_qualify_fetch_quantified_candidate_and_null_safe_is_truth() {
    assert!(is_relational_sql_candidate(
        "SELECT id FROM 'in.csv' WHERE amount > ALL (SELECT threshold FROM 't.csv')"
    ));
    assert!(is_relational_sql_candidate(
        "SELECT id FROM 'in.csv' WHERE amount = ANY (SELECT threshold FROM 't.csv')"
    ));

    let qualify_err = bind_sql(
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM 'in.parquet' QUALIFY rn = 1",
    )
    .expect_err("QUALIFY must fail explicitly");
    assert!(qualify_err.to_string().contains("QUALIFY"), "{qualify_err}");

    let fetch_plan =
        bind_sql("SELECT id FROM 'in.parquet' ORDER BY id OFFSET 2 ROWS FETCH NEXT 3 ROWS ONLY")
            .expect("FETCH FIRST/NEXT should lower to Limit");
    assert!(matches!(
        &fetch_plan.root,
        LogicalRelation::Limit {
            limit: Some(LogicalExpr::Literal(ScalarValue::Int64(3))),
            offset: Some(LogicalExpr::Literal(ScalarValue::Int64(2))),
            ..
        }
    ));
    for bad_fetch in [
        "SELECT id FROM 'in.parquet' ORDER BY id FETCH FIRST 1 ROW WITH TIES",
        "SELECT id FROM 'in.parquet' ORDER BY id FETCH FIRST 10 PERCENT ROWS ONLY",
        "SELECT id FROM 'in.parquet' ORDER BY id LIMIT 1 FETCH FIRST 2 ROWS ONLY",
    ] {
        assert!(bind_sql(bad_fetch).is_err(), "{bad_fetch}");
    }

    let truth_plan = bind_sql("SELECT flag IS TRUE AS t, flag IS FALSE AS f FROM 'in.parquet'")
        .expect("IS TRUE / IS FALSE must bind null-safely");
    let LogicalRelation::Project { items, .. } = &truth_plan.root else {
        panic!("expected Project");
    };
    assert!(matches!(
        &items[0],
        LogicalProjectionItem::Expr {
            expr,
            alias: Some(a),
        } if a == "t"
            && matches!(
                expr.as_ref(),
                LogicalExpr::IsDistinctFrom {
                    right,
                    negated: true,
                    ..
                } if matches!(right.as_ref(), LogicalExpr::Literal(ScalarValue::Boolean(true)))
            )
    ));
    assert!(matches!(
        &items[1],
        LogicalProjectionItem::Expr {
            expr,
            alias: Some(a),
        } if a == "f"
            && matches!(
                expr.as_ref(),
                LogicalExpr::IsDistinctFrom {
                    right,
                    negated: true,
                    ..
                } if matches!(right.as_ref(), LogicalExpr::Literal(ScalarValue::Boolean(false)))
            )
    ));
}

#[test]
fn wildcard_edits_share_admission_and_resolve_names_only_after_binding() {
    for (raw, expected) in [
        ("* EXCLUDE (id)", vec![("value".to_owned(), 2)]),
        (
            "* rename (id AS value, value AS id)",
            vec![("value".to_owned(), 1), ("id".to_owned(), 2)],
        ),
    ] {
        let bound = bind_sql(&format!("SELECT {raw} FROM 'in.parquet'")).unwrap();
        let LogicalRelation::Project { items, .. } = bound.root else {
            panic!("expected project")
        };
        let [LogicalProjectionItem::EditedWildcard(edit)] = items.as_slice() else {
            panic!("wildcard edit was lost");
        };
        assert_eq!(edit, &parse_wildcard_edit(raw).unwrap());
        let slots = vec![("id".to_owned(), 1), ("value".to_owned(), 2)];
        assert_eq!(edit.apply(slots).unwrap(), expected);
        assert!(edit.apply(vec![("other".to_owned(), 3)]).is_err());
        assert!(
            edit.apply(vec![("id".to_owned(), 1), ("id".to_owned(), 2)])
                .is_err()
        );
    }
    for raw in [
        "* RENAME (v AS k, k AS k)",
        "* EXCLUDE (v,v)",
        "* EXCLUDE (v) RENAME (k AS n)",
        "* EXCLUDE (v) LIMIT 1",
        "* RENAME (id AS x),v",
    ] {
        assert!(parse_wildcard_edit(raw).is_err(), "{raw}");
    }
}

#[test]
fn rejects_mixed_wildcard_modifiers_and_expr_qualified_wildcards() {
    for sql in [
        "SELECT * EXCLUDE (secret), ROW_NUMBER() OVER (ORDER BY id) AS rn FROM 'in.parquet'",
        "SELECT * REPLACE (id + 1 AS id), ROW_NUMBER() OVER (ORDER BY id) AS rn FROM 'in.parquet'",
        "SELECT t.* EXCLUDE (secret) FROM 'in.parquet' AS t",
        "SELECT COUNT(* EXCLUDE (secret)) FROM 'in.parquet'",
    ] {
        let err = bind_sql(sql).expect_err(sql);
        assert!(err.to_string().contains("wildcard"), "{sql}: {err}");
    }
    for sql in [
        "SELECT t.* EXCEPT (secret) FROM 'in.parquet' AS t",
        "SELECT * RENAME (id AS ident) FROM 'in.parquet' GROUP BY id",
        "SELECT * RENAME (id AS ident), id FROM 'in.parquet'",
        "SELECT * EXCLUDE (id) RENAME (k AS x) FROM 'in.parquet'",
        "SELECT * EXCLUDE (t.id) FROM 'in.parquet' AS t",
        "SELECT * EXCLUDE (id,id) FROM 'in.parquet'",
    ] {
        assert!(bind_sql(sql).is_err(), "{sql}");
    }
}

#[test]
fn derived_table_column_names_survive_until_schema_binding() {
    let plan = bind_sql("SELECT d.y FROM (SELECT * FROM 'in.parquet') AS d(y,x)").unwrap();
    let LogicalRelation::Project { input, .. } = plan.root else {
        panic!("missing projection")
    };
    let LogicalRelation::Subquery { alias, columns, .. } = *input else {
        panic!("missing derived table")
    };
    assert_eq!(alias.as_deref(), Some("d"));
    assert_eq!(columns, ["y", "x"]);
}

#[test]
fn rejects_by_name_sets_ignore_nulls_windows_and_silent_ast_modifiers() {
    for sql in [
        "SELECT a, b FROM 'left.parquet' UNION ALL BY NAME SELECT b, a FROM 'right.parquet'",
        "SELECT a, b FROM 'left.parquet' UNION BY NAME SELECT b, a FROM 'right.parquet'",
        "SELECT a, b FROM 'left.parquet' UNION DISTINCT BY NAME SELECT b, a FROM 'right.parquet'",
        "SELECT FIRST_VALUE(v) IGNORE NULLS OVER (ORDER BY id) FROM 'in.parquet'",
        "SELECT FIRST_VALUE(v IGNORE NULLS) OVER (ORDER BY id) FROM 'in.parquet'",
        "SELECT COUNT(v RESPECT NULLS) FROM 'in.parquet'",
        "SELECT * FROM 'in.parquet' TABLESAMPLE BERNOULLI (10)",
        "SELECT * FROM 'in.parquet' AS t(renamed_id)",
        "SELECT * FROM (SELECT id FROM 'in.parquet') AS t(renamed_id BIGINT)",
        "SELECT SUBSTR(str => name, pos => 1) FROM 'in.parquet'",
    ] {
        assert!(bind_sql(sql).is_err(), "{sql}");
    }
    assert!(
        bind_sql("SELECT FIRST_VALUE(v) RESPECT NULLS OVER (ORDER BY id) FROM 'in.parquet'")
            .is_ok()
    );
}

#[test]
fn resolves_named_windows_in_query_order_by_and_rejects_unknown_or_conflicting_refs() {
    let plan = bind_sql(
        "SELECT id FROM 'in.parquet' WINDOW w AS (ORDER BY id DESC) ORDER BY ROW_NUMBER() OVER w LIMIT 1",
    )
    .expect("named window in ORDER BY binds");

    let LogicalRelation::Limit {
        input: sort_rel, ..
    } = &plan.root
    else {
        panic!("expected Limit root");
    };
    let LogicalRelation::Sort {
        input: proj_rel,
        keys,
    } = sort_rel.as_ref()
    else {
        panic!("expected Sort under Limit");
    };
    let LogicalRelation::Project { input: win_rel, .. } = proj_rel.as_ref() else {
        panic!("expected Project under Sort");
    };
    let LogicalRelation::Window { windows, .. } = win_rel.as_ref() else {
        panic!("expected Window under Project");
    };
    assert_eq!(windows.len(), 1);
    assert!(windows[0].1.name.is_none());
    assert_eq!(windows[0].1.order_by.len(), 1);
    let LogicalExpr::Function {
        over: Some(spec), ..
    } = &keys[0].expr
    else {
        panic!("expected window function in ORDER BY key");
    };
    assert!(spec.name.is_none());
    assert_eq!(spec.order_by.len(), 1);

    assert!(
        bind_sql(
            "SELECT id, SUM(v) OVER w2 FROM 'in.parquet' WINDOW w1 AS (PARTITION BY grp), w2 AS (w1 ORDER BY id)"
        )
        .is_ok()
    );

    for bad_sql in [
        "SELECT ROW_NUMBER() OVER missing_w FROM 'in.parquet'",
        "SELECT id FROM 'in.parquet' ORDER BY ROW_NUMBER() OVER missing_w",
        "SELECT id FROM 'in.parquet' WINDOW w AS (ORDER BY id) ORDER BY ROW_NUMBER() OVER (w ORDER BY id DESC)",
        "SELECT id FROM 'in.parquet' WINDOW w AS (ORDER BY id), w AS (ORDER BY id DESC) ORDER BY ROW_NUMBER() OVER w",
    ] {
        assert!(bind_sql(bad_sql).is_err(), "{bad_sql}");
    }
}

#[test]
fn binds_substring_for_only_with_default_start() {
    let plan_for = bind_sql("SELECT SUBSTRING('abcdef' FOR 2) FROM 'in.parquet'").expect("binds");
    let LogicalRelation::Project { items, .. } = &plan_for.root else {
        panic!("expected Project root");
    };
    let LogicalProjectionItem::Expr { expr, .. } = &items[0] else {
        panic!("expected expression item");
    };
    assert_eq!(
        expr.as_ref(),
        &LogicalExpr::Function {
            name: "substring".to_string(),
            args: vec![
                LogicalExpr::Literal(ScalarValue::Utf8("abcdef".to_string())),
                LogicalExpr::Literal(ScalarValue::Int64(1)),
                LogicalExpr::Literal(ScalarValue::Int64(2)),
            ],
            distinct: false,
            filter: None,
            order_by: Vec::new(),
            over: None,
        }
    );

    let plan_from = bind_sql("SELECT SUBSTRING('abcdef' FROM 2) FROM 'in.parquet'").expect("binds");
    let LogicalRelation::Project { items, .. } = &plan_from.root else {
        panic!("expected Project root");
    };
    let LogicalProjectionItem::Expr { expr, .. } = &items[0] else {
        panic!("expected expression item");
    };
    assert_eq!(
        expr.as_ref(),
        &LogicalExpr::Function {
            name: "substring".to_string(),
            args: vec![
                LogicalExpr::Literal(ScalarValue::Utf8("abcdef".to_string())),
                LogicalExpr::Literal(ScalarValue::Int64(2)),
            ],
            distinct: false,
            filter: None,
            order_by: Vec::new(),
            over: None,
        }
    );
}

#[test]
fn rejects_unsupported_timestamp_precision_and_parameterized_cast_dtypes() {
    for ok_sql in [
        "SELECT CAST(ts AS TIMESTAMP) FROM 'in.parquet'",
        "SELECT CAST(ts AS TIMESTAMP(6)) FROM 'in.parquet'",
    ] {
        let bound = bind_sql(ok_sql).expect("TIMESTAMP / TIMESTAMP(6) should bind");
        let LogicalRelation::Project { items, .. } = &bound.root else {
            panic!("expected Project root");
        };
        let LogicalProjectionItem::Expr { expr, .. } = &items[0] else {
            panic!("expected expression item");
        };
        assert!(matches!(
            expr.as_ref(),
            LogicalExpr::Cast { target_dtype, .. } if target_dtype == "timestamp_micros"
        ));
    }

    for bad_sql in [
        "SELECT CAST(ts AS TIMESTAMP(0)) FROM 'in.parquet'",
        "SELECT CAST(ts AS TIMESTAMP(3)) FROM 'in.parquet'",
        "SELECT CAST(ts AS TIMESTAMP(9)) FROM 'in.parquet'",
        "SELECT CAST(v AS VARCHAR(2)) FROM 'in.parquet'",
        "SELECT CAST(v AS CHAR(4)) FROM 'in.parquet'",
        "SELECT CAST(v AS SMALLINT) FROM 'in.parquet'",
        "SELECT CAST(v AS TINYINT) FROM 'in.parquet'",
        "SELECT CAST(v AS REAL) FROM 'in.parquet'",
        "SELECT CAST(v AS FLOAT(10)) FROM 'in.parquet'",
        "SELECT CAST(v AS BINARY(4)) FROM 'in.parquet'",
        "SELECT CAST(v AS DECIMAL(39, 2)) FROM 'in.parquet'",
        "SELECT CAST(v AS DECIMAL(4, -1)) FROM 'in.parquet'",
    ] {
        assert!(bind_sql(bad_sql).is_err(), "{bad_sql}");
    }
}

#[test]
fn decodes_quoted_identifiers_in_wildcards_and_object_names() {
    let plan = bind_sql("SELECT \"t\".*, COUNT(\"t\".*) OVER () FROM 'in.parquet' AS \"t\"")
        .expect("quoted wildcard qualifier binds");
    let LogicalRelation::Project { items, .. } = &plan.root else {
        panic!("expected Project root");
    };
    assert_eq!(
        items[0],
        LogicalProjectionItem::Wildcard {
            qualifier: Some("t".to_string()),
        }
    );
    let LogicalProjectionItem::Expr { expr, .. } = &items[1] else {
        panic!("expected expression item");
    };
    let LogicalExpr::Function { args, .. } = expr.as_ref() else {
        panic!("expected COUNT window function");
    };
    assert_eq!(
        args,
        &[LogicalExpr::Wildcard {
            qualifier: Some("t".to_string()),
        }]
    );

    let cte_plan = bind_sql("WITH \"t\" AS (SELECT 1 AS id) SELECT \"t\".* FROM \"t\"")
        .expect("quoted CTE object name binds");
    let LogicalRelation::WithCte { body, .. } = &cte_plan.root else {
        panic!("expected WithCte root");
    };
    let LogicalRelation::Project { input, items, .. } = body.as_ref() else {
        panic!("expected Project body");
    };
    assert_eq!(
        items[0],
        LogicalProjectionItem::Wildcard {
            qualifier: Some("t".to_string()),
        }
    );
    assert!(matches!(
        input.as_ref(),
        LogicalRelation::Source { reference, quoted_path: false, .. } if reference == "t"
    ));

    assert!(bind_sql("SELECT a.b.* FROM 'in.parquet'").is_err());
}

#[test]
fn scopes_named_and_inline_window_exclusions_across_subqueries_and_multi_defs() {
    // 1. Multi-definition WINDOW clause preserves second window's EXCLUDE TIES.
    let multi = bind_sql(
        "SELECT id, SUM(v) OVER w1 AS s1, SUM(v) OVER w2 AS s2 FROM 'in.parquet' \
         WINDOW w1 AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
         w2 AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES)",
    )
    .expect("multi-definition WINDOW binds");
    let LogicalRelation::Project { items, .. } = &multi.root else {
        panic!("expected Project");
    };
    let extract_excl = |idx: usize| -> Option<String> {
        let LogicalProjectionItem::Expr { expr, .. } = &items[idx] else {
            return None;
        };
        let LogicalExpr::Function {
            over: Some(spec), ..
        } = expr.as_ref()
        else {
            return None;
        };
        spec.frame.as_ref().and_then(|f| f.exclusion.clone())
    };
    assert_eq!(extract_excl(1), None);
    assert_eq!(extract_excl(2), Some("TIES".to_string()));

    // 2. Derived subquery named window EXCLUDE is preserved and isolated from same-named outer `w`.
    let scoped = bind_sql(
        "WITH c AS (SELECT id, SUM(v) OVER w AS c_s FROM 'in.parquet' \
         WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW)) \
         SELECT id, SUM(v) OVER w AS o_s FROM (SELECT id, c_s AS v FROM c \
         WINDOW w AS (ORDER BY id ROWS CURRENT ROW)) AS d \
         WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
    )
    .expect("isolated same-name scopes bind");
    let LogicalRelation::WithCte { ctes, body, .. } = &scoped.root else {
        panic!("expected WithCte");
    };
    let LogicalRelation::Project { items: c_items, .. } = ctes[0].query.as_ref() else {
        panic!("expected CTE Project");
    };
    assert!(matches!(
        &c_items[1],
        LogicalProjectionItem::Expr { expr, .. }
            if matches!(expr.as_ref(), LogicalExpr::Function { over: Some(s), .. }
                if s.frame.as_ref().and_then(|f| f.exclusion.as_deref()) == Some("CURRENT ROW"))
    ));
    let LogicalRelation::Project { items: o_items, .. } = body.as_ref() else {
        panic!("expected outer Project");
    };
    assert!(matches!(
        &o_items[1],
        LogicalProjectionItem::Expr { expr, .. }
            if matches!(expr.as_ref(), LogicalExpr::Function { over: Some(s), .. }
                if s.frame.as_ref().and_then(|f| f.exclusion.as_deref()).is_none())
    ));

    // 3. Frameless EXCLUDE fails cleanly instead of silently dropping the exclusion.
    for bad_sql in [
        "SELECT SUM(v) OVER (ORDER BY id EXCLUDE CURRENT ROW) FROM 'in.parquet'",
        "SELECT SUM(v) OVER w FROM 'in.parquet' WINDOW w AS (ORDER BY id EXCLUDE TIES)",
        "SELECT SUM(v) OVER (w EXCLUDE GROUP) FROM 'in.parquet' WINDOW w AS (ORDER BY id ROWS UNBOUNDED PRECEDING)",
        "SELECT SUM(v) OVER (ORDER BY id ROWS CURRENT ROW EXCLUDE UNKNOWN) FROM 'in.parquet'",
    ] {
        assert!(
            matches!(
                bind_sql_authoritative(bad_sql),
                Err(SqlBindErrorKind::AuthoritativeRejection(_))
            ),
            "{bad_sql}"
        );
    }
}

#[test]
fn binds_aggregate_only_order_by_and_classifies_authoritative_rejections() {
    let agg_order = bind_sql("SELECT 1 AS one FROM 'in.parquet' ORDER BY SUM(v) DESC")
        .expect("aggregate-only ORDER BY binds");
    let LogicalRelation::Sort { input, keys } = &agg_order.root else {
        panic!("expected Sort root");
    };
    let LogicalRelation::Project { input: agg_rel, .. } = input.as_ref() else {
        panic!("expected Project under Sort");
    };
    assert!(matches!(
        agg_rel.as_ref(),
        LogicalRelation::Aggregate { aggregates, .. } if aggregates.len() == 1
    ));
    assert_eq!(keys.len(), 1);

    for auth_bad in [
        "SELECT a FROM 'x.parquet' UNION ALL BY NAME SELECT a FROM 'y.parquet'",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM 'x.parquet' QUALIFY rn = 1",
        "SELECT FIRST_VALUE(v) IGNORE NULLS OVER (ORDER BY id) FROM 'x.parquet'",
        "SELECT * EXCLUDE (v,v) FROM 'x.parquet'",
        "SELECT * EXCLUDE (v),k FROM 'x.parquet'",
        "SELECT * RENAME (v AS x, k AS x) FROM 'x.parquet'",
        "SELECT * FROM 'x.parquet', LATERAL (SELECT 1) AS sub",
        "SELECT * FROM 'x.parquet' TABLESAMPLE BERNOULLI (5)",
        "SELECT CAST(v AS DECIMAL(40, 2)) FROM 'x.parquet'",
        "SELECT TIMESTAMP '2026-05-19T12:34:56Z' AT TIME ZONE 'America/Chicago' FROM 'x.parquet'",
        "SELECT label COLLATE nocase FROM 'x.parquet'",
        "SELECT CAST(payload AS union) FROM 'x.parquet'",
    ] {
        assert!(
            matches!(
                bind_sql_authoritative(auth_bad),
                Err(SqlBindErrorKind::AuthoritativeRejection(_))
            ),
            "{auth_bad}"
        );
    }

    assert!(matches!(
        bind_sql_authoritative("SELECT id FROM 'x.parquet' WHERE label RLIKE '^a'"),
        Err(SqlBindErrorKind::SyntaxOrUnrecognized(_))
    ));
    let at_tz = bind_sql_authoritative(
        "SELECT TIMESTAMP '2026-05-19T12:34:56Z' AT TIME ZONE 'America/Chicago' FROM 'x.parquet'",
    )
    .err()
    .unwrap()
    .into_error()
    .to_string();
    assert!(
        at_tz.contains("timezone database semantics are not admitted"),
        "{at_tz}"
    );
    let collate = bind_sql_authoritative("SELECT label COLLATE nocase FROM 'x.parquet'")
        .err()
        .unwrap()
        .into_error()
        .to_string();
    assert!(
        collate.contains(
            "SQL COLLATE, ILIKE, and locale-aware collation/case-folding semantics are not admitted"
        ),
        "{collate}"
    );
    let union_cast = bind_sql_authoritative("SELECT CAST(payload AS union) FROM 'x.parquet'")
        .err()
        .unwrap()
        .into_error()
        .to_string();
    assert!(
        union_cast.contains("union dtype casts are not admitted"),
        "{union_cast}"
    );
}

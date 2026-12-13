//! Group aliases and physical reducer names must never affect name resolution.

use super::*;

#[test]
fn deriving_an_aggregate_name_preserves_invalid_modifier_diagnostics() {
    let source = fixture();
    for statement in [
        format!("SELECT MIN(value ORDER BY value) FROM '{source}'"),
        format!("SELECT value, MIN(value ORDER BY value) FROM '{source}' GROUP BY value"),
    ] {
        let error = try_prepare_file_sql(&statement).err().unwrap().to_string();
        assert!(error.contains("aggregate-local ORDER BY"), "{error}");
        assert!(!error.contains("supply an explicit AS alias"));
    }
}

#[test]
fn reduction_names_use_source_spelling_without_changing_the_bound_plan() {
    use sha2::{Digest as _, Sha256};

    let source = fixture();
    let name = |argument: &str| {
        format!(
            "sum_expr_{}",
            bytes_to_hex(&Sha256::digest(argument.as_bytes()))
        )
    };
    let compact = name("value+1");
    let spaced = name("value + 1");
    let raw = format!("SELECT SUM(value+1), SUM( value + 1 ) FROM '{source}'");
    assert!(canonical::parse_canonical_plan(&raw).is_some());
    verify(
        &raw,
        &json!([{(compact.as_str()):20.0,(spaced.as_str()):20.0}]),
    );

    let raw = format!(
        "WITH q AS (SELECT SUM( value + 1 ) FROM '{source}') SELECT SUM({spaced}+1) FROM q"
    );
    let outer = name(&format!("{spaced}+1"));
    assert!(canonical::parse_canonical_plan(&raw).is_some());
    verify(&raw, &json!([{(outer):21.0}]));

    for relation in [
        format!("'{source}' t"),
        format!("(SELECT * FROM '{source}') t"),
    ] {
        let raw =
            format!("SELECT SUM(value+1), SUM(value) FILTER(WHERE metric>20) FROM {relation}");
        assert!(canonical::parse_canonical_plan(&raw).is_some());
        verify(&raw, &json!([{"col_0":20.0,"col_1":12.0}]));
    }
    verify(
        &format!("SELECT SUM(value) / COUNT(value) FROM '{source}'"),
        &json!([{"col_0":3.0}]),
    );
    verify(
        &format!(
            "SELECT value,SUM(metric)/COUNT(*) FROM '{source}' GROUP BY value ORDER BY value LIMIT 1"
        ),
        &json!([{"value":1,"col_1":10.0}]),
    );
    verify(
        &format!("SELECT CAST(value AS BIGINT) FROM '{source}' LIMIT 1"),
        &json!([{"col_0":1}]),
    );
}

#[test]
fn group_keys_match_qualified_fields_and_wildcards_expand_before_reduction() {
    let source = fixture();
    for group in ["value", "t.value", "1,2", "t.value,value,t.value"] {
        let raw = format!(
            "SELECT t.value,value AS other,COUNT(*) AS n FROM '{source}' AS t GROUP BY {group} ORDER BY other LIMIT 1"
        );
        verify(&raw, &json!([{"t.value":1,"other":1,"n":1}]));
    }
    for group in ["metric,value", "1,2"] {
        let raw = format!(
            "SELECT t.*,COUNT(*) AS n FROM '{source}' AS t GROUP BY {group} ORDER BY value LIMIT 1"
        );
        verify(&raw, &json!([{"value":1,"metric":10,"n":1}]));
    }
    verify(
        &format!(
            "SELECT value AS x,SUM(metric) AS value FROM '{source}' GROUP BY value ORDER BY x LIMIT 1"
        ),
        &json!([{"x":1,"value":10.0}]),
    );
    for projection in [
        "t.*",
        "*,COUNT(*) AS n",
        "*,COUNT(*) AS metric",
        "t.metric,MAX(value) AS metric",
        "metric AS x, COUNT(*) AS metric",
        "metric+1 AS x, COUNT(*) AS metric",
        "missing AS x,COUNT(*) AS missing",
        "x.value,COUNT(*) AS n",
        "value AS x,value AS x",
    ] {
        let raw = format!("SELECT {projection} FROM '{source}' AS t GROUP BY value");
        assert!(try_prepare_file_sql(&raw).is_err(), "{raw}");
    }
}

#[test]
fn whole_row_maps_use_the_immediate_visible_schema() {
    let source = fixture();
    let input = format!(
        "(SELECT value AS id, metric AS amount FROM '{source}' ORDER BY value LIMIT 1) AS q"
    );
    for (projection, expected) in [
        ("COLUMNS(*) IS NULL", json!([{"id":false,"amount":false}])),
        ("COLUMNS(*) IS NOT NULL", json!([{"id":true,"amount":true}])),
        ("COALESCE(COLUMNS(*), 42)", json!([{"id":1,"amount":10}])),
        (
            "CAST(COLUMNS(*) AS double)",
            json!([{"id":1.0,"amount":10.0}]),
        ),
    ] {
        let sql = format!("SELECT {projection} FROM {input}");
        assert!(canonical::parse_canonical_plan(&sql).is_some(), "{sql}");
        verify(&sql, &expected);
    }
    for projection in [
        "COLUMNS(*) IS NULL AS one",
        "COLUMNS(*) IS NULL, id",
        "COALESCE(COLUMNS(*), amount)",
        "COLUMNS(q.*) IS NULL",
    ] {
        let sql = format!("SELECT {projection} FROM {input}");
        assert!(try_prepare_file_sql(&sql).is_err(), "{sql}");
    }
}

#[test]
fn wide_boolean_filters_and_membership_keep_order_precedence_and_sql_nulls() {
    let source = fixture();
    let relation = format!("FROM '{source}' AS t");
    let all = (0..64)
        .map(|n| format!("t.value <> {}", n + 10))
        .collect::<Vec<_>>()
        .join(" AND ");
    let choices = (10..74)
        .map(|n| format!("t.value = {n}"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let list = (10..74)
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join(",");
    for pred in [
        format!("{all} AND t.value BETWEEN 2 AND 2 OR {choices}"),
        format!("({choices} OR t.value = 2 OR t.value = 5) AND ({all}) AND t.value < 4"),
        format!("t.value IN ({list},2,NULL)"),
        format!("t.value NOT IN (1,{list}) AND t.value <= 2"),
    ] {
        let sql = format!("SELECT t.value AS n {relation} WHERE {pred}");
        assert!(canonical::parse_canonical_plan(&sql).is_some(), "{sql}");
        verify(&sql, &json!([{"n":2}]));
    }
    verify(
        &format!("SELECT t.value AS n {relation} WHERE t.value NOT IN ({list},NULL)"),
        &json!([]),
    );
    let invalid = format!("SELECT t.value {relation} WHERE t.value = 1 OR {choices} OR absent = 1");
    assert!(try_prepare_file_sql(&invalid).is_err());
}

#[test]
fn row_null_thresholds_bind_every_field_even_for_impossible_counts() {
    let source = fixture();
    let input = format!(
        "(SELECT value AS id, CASE WHEN value > 1 THEN metric END AS amount, value AS extra FROM '{source}') AS q"
    );
    for (condition, expected) in [
        ("NUM_NULLS(*) = 0", json!([{"id":2}])),
        ("NUM_NONNULLS(*) >= 3", json!([{"id":2}])),
        ("NUM_NONNULLS(id,amount,extra) >= 2", json!([{"id":1}])),
        ("NUM_NONNULLS(*) >= 1", json!([{"id":1}])),
        ("NUM_NONNULLS(*) >= 4", json!([])),
    ] {
        let sql = format!("SELECT id FROM {input} WHERE {condition} ORDER BY id LIMIT 1");
        assert!(canonical::parse_canonical_plan(&sql).is_some(), "{sql}");
        verify(&sql, &expected);
    }
    for condition in [
        "NUM_NONNULLS(missing) >= 0",
        "NUM_NONNULLS(missing) >= 2",
        "NUM_NONNULLS(*,id) >= 2",
        "NUM_NULLS(DISTINCT id) = 0",
    ] {
        let sql = format!("SELECT id FROM {input} WHERE {condition} LIMIT 0");
        assert!(try_prepare_file_sql(&sql).is_err(), "{sql}");
    }
}

#[test]
fn grouped_qualifiers_keep_implicit_leaf_names_but_explicit_aliases_hide_them() {
    let source = fixture();
    let read = format!("FROM '{source}' AS f GROUP BY f.metric");
    for inner in [
        format!("SELECT f.metric {read}"),
        format!("SELECT f.metric,COUNT(*) AS hits {read} ORDER BY f.metric"),
    ] {
        for sql in [
            format!("SELECT metric FROM ({inner}) AS q ORDER BY metric LIMIT 1"),
            format!("WITH q AS ({inner}) SELECT q.metric AS metric FROM q ORDER BY metric LIMIT 1"),
        ] {
            verify(&sql, &json!([{"metric":10}]));
        }
    }
    for alias in ["x", "\"f.metric\""] {
        let hidden = format!("SELECT metric FROM (SELECT f.metric AS {alias} {read}) AS q");
        assert!(try_prepare_file_sql(&hidden).is_err(), "{hidden}");
    }
}

#[test]
fn file_measure_names_apply_only_to_unnamed_outputs_before_ordering() {
    let file = fixture();
    for (projection, order, expected) in [
        (
            "SUM(value),SUM(value - 3)",
            "SUM(value-3)",
            json!([{"sum_value_0":15.0,"sum_value_1":0.0}]),
        ),
        (
            "SUM(value - 3) AS shifted,COUNT(*)",
            "shifted",
            json!([{"shifted":0.0,"count_all_1":5}]),
        ),
        (
            "SUM(value - 3),COUNT(*) AS n",
            "1",
            json!([{"col_0":0.0,"n":5}]),
        ),
        (
            "SUM(value - 3) AS \"cost.sum\",COUNT(*)",
            "1",
            json!([{"cost.sum":0.0,"col_1":5}]),
        ),
    ] {
        let sql = format!("SELECT {projection} FROM '{file}' ORDER BY {order}");
        let (_, prepared) = try_prepare_file_sql(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let rows: Vec<Value> = result
            .result_jsonl
            .value()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(Value::Array(rows), expected, "{sql}");
    }
}

#[test]
fn signed_between_bounds_do_not_reenter_scalar_predicate_parsing() {
    let source = fixture();
    verify(
        &format!("SELECT value FROM '{source}' WHERE value BETWEEN -1 AND 4 ORDER BY value"),
        &json!([{"value":1},{"value":2},{"value":3},{"value":4}]),
    );
    verify(
        &format!("SELECT value FROM '{source}' WHERE NULL"),
        &json!([]),
    );
}

#[test]
fn derived_join_preserves_implicit_leaf_names_and_exact_labels() {
    let source = fixture();
    let join = format!(
        "(SELECT value AS k,metric AS bucket FROM '{source}') AS f JOIN \
         (SELECT value AS k FROM '{source}') AS d ON f.k=d.k"
    );
    for projection in ["*", "f.bucket", "f.k,f.bucket,d.k"] {
        let inner = format!("SELECT {projection} FROM {join}");
        for query in [
            format!("SELECT bucket,COUNT(*) AS hits FROM ({inner}) AS q GROUP BY bucket"),
            format!("WITH q AS ({inner}) SELECT bucket,COUNT(*) AS hits FROM q GROUP BY q.bucket"),
            format!(
                "SELECT bucket,COUNT(*) AS hits FROM (SELECT bucket FROM ({inner}) AS q) AS p GROUP BY bucket"
            ),
        ] {
            verify(
                &format!("{query} ORDER BY bucket LIMIT 1"),
                &json!([{"bucket":10,"hits":1}]),
            );
        }
        verify(
            &format!("SELECT q.\"f.bucket\" AS b FROM ({inner}) AS q ORDER BY b LIMIT 1"),
            &json!([{"b":10}]),
        );
    }
    let inner = format!("SELECT * FROM {join}");
    for query in [
        format!("SELECT k FROM ({inner}) AS q"),
        format!("SELECT q.k FROM ({inner}) AS q"),
        format!("SELECT bucket AS k, COUNT(*) AS n FROM ({inner}) AS q GROUP BY k"),
        format!("SELECT bucket FROM (SELECT f.bucket AS \"f.bucket\" FROM {join}) AS q"),
        format!("SELECT bucket FROM (SELECT f.bucket AS x FROM {join}) AS q"),
    ] {
        assert!(try_prepare_file_sql(&query).is_err(), "{query}");
    }
    verify(
        &format!(
            "SELECT bucket FROM (SELECT f.bucket, f.k AS bucket FROM {join}) AS q ORDER BY bucket LIMIT 1"
        ),
        &json!([{"bucket":1}]),
    );
}

#[test]
fn outer_projection_preserves_qualified_wildcard_and_quoted_result_labels() {
    let source = fixture();
    for (inner, projection, label) in [
        ("f.*", "q.value", "value"),
        ("f.value AS \"f.value\"", "q.\"f.value\"", "f.value"),
    ] {
        let inner = format!("SELECT {inner} FROM '{source}' AS f");
        for sql in [
            format!("SELECT {projection} FROM ({inner}) AS q LIMIT 1"),
            format!("WITH q AS ({inner}) SELECT {projection} FROM q LIMIT 1"),
        ] {
            verify(&sql, &json!([{(label):1}]));
        }
    }
}

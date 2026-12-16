//! The same checked positions feed nullable groups and COUNT validity.

use super::*;

#[test]
fn nullable_build_groups_coalesce_stored_nulls_and_missing_matches() {
    use vortex::array::arrays::VarBinViewArray;

    // Probe order is [2, NULL, 1, 4, 1, 3]. Keys 1 and 4 have a stored
    // NULL, key 3 is missing. The unmatched build tail extends both groups.
    let [fact, _] = inputs(&PROBES, &[]);
    let keys = PrimitiveArray::from_iter([1_i64, 2, 4, 7, 8]).into_array();
    let integers = PrimitiveArray::from_option_iter([None, Some(7_i64), None, Some(7), None]);
    let text =
        VarBinViewArray::from_iter_nullable_str([None, Some("東京"), None, Some("東京"), None]);
    for (values, label) in [
        (integers.into_array(), json!(7)),
        (text.into_array(), json!("東京")),
    ] {
        let build = Fixture::new(
            StructArray::from_fields(&[("key", keys.clone()), ("name", values)])
                .unwrap()
                .into_array(),
            2,
        );
        for kind in [JoinKind::Left, JoinKind::Full] {
            let join = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
                left: fact.scan(),
                right: build.scan(),
                kind,
                condition: None,
                keys: vec![VortexRelationalJoinKey {
                    left: ColumnRef::new("id").unwrap(),
                    right: ColumnRef::new("key").unwrap(),
                }],
                columns: vec![column(Side::Right, "name", "tag")],
            }));
            let extra = usize::from(matches!(kind, JoinKind::Full));
            for counted in [false, true] {
                let mut measures = vec![measure("count", None, "rows")];
                let mut expected = vec![
                    json!({"tag":label,"rows":1+extra}),
                    json!({"tag":null,"rows":5+extra}),
                ];
                if counted {
                    measures.push(measure("count", Some("tag"), "present"));
                    expected[0]["present"] = json!(1 + extra);
                    expected[1]["present"] = json!(0);
                }
                let request = aggregate(join.clone(), &["tag"], measures);
                let prepared = prepare_relational(&request, policy()).unwrap();
                let before = prepared.snapshot().reserved_without_source_segment_cache();
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                assert_eq!(json_rows(&result), expected, "{kind:?} counted={counted}");
                let proof = &result.execution.native_io_certificate;
                assert!(proof.is_certified() && !proof.fallback_attempted);
                assert_eq!(
                    proof.join_work.direct_aggregate.match_rows,
                    PROBES.len() as u64,
                    "{kind:?} counted={counted} label={label}: {:?}",
                    proof.join_work.direct_aggregate
                );
                drop(result);
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    before
                );
            }
        }
    }
}

#[test]
fn count_only_measures_keep_nulls_empty_bytes_and_repeated_positions_distinct() {
    use vortex::array::arrays::VarBinViewArray;

    let [fact, _] = inputs(&PROBES, &[]);
    let dim = StructArray::from_fields(&[
        (
            "key",
            PrimitiveArray::from_iter([1_i64, 2, 4, 7, 8]).into_array(),
        ),
        (
            "flag",
            BoolArray::from_iter([Some(false), None, Some(true), None, Some(false)]).into_array(),
        ),
        (
            "bytes",
            VarBinViewArray::from_iter_nullable_bin([
                None,
                Some(&[][..]),
                Some(&[255_u8, 0][..]),
                None,
                Some(&[][..]),
            ])
            .into_array(),
        ),
        (
            "absent",
            BoolArray::from_iter([None::<bool>; 5]).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let build = Fixture::new(dim, 2);
    for (kind, rows, matched, extra) in [
        (JoinKind::Inner, 4, 4, 0),
        (JoinKind::Left, 6, 6, 0),
        (JoinKind::Right, 6, 4, 1),
        (JoinKind::Full, 8, 6, 1),
    ] {
        let columns = ["flag", "bytes", "absent"];
        let join = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            left: fact.scan(),
            right: build.scan(),
            kind,
            condition: None,
            keys: vec![VortexRelationalJoinKey {
                left: ColumnRef::new("id").unwrap(),
                right: ColumnRef::new("key").unwrap(),
            }],
            columns: columns
                .iter()
                .map(|name| column(Side::Right, name, name))
                .collect(),
        }));
        let mut measures = vec![measure("count", None, "rows")];
        measures.extend(
            columns
                .iter()
                .map(|name| measure("count", Some(name), name)),
        );
        let request = aggregate(join, &[], measures);
        let prepared = prepare_relational(&request, policy()).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            vec![json!({
                "rows":rows, "flag":3+extra, "bytes":2+extra, "absent":0
            })],
            "{kind:?}"
        );
        let proof = &result.execution.native_io_certificate;
        assert!(proof.is_certified() && !proof.fallback_attempted);
        let work = &proof.join_work.direct_aggregate;
        assert_eq!(work.match_rows, matched, "{kind:?}");
        assert_eq!(work.validated_cells, 3 * matched);
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

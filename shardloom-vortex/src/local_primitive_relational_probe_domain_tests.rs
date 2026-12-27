//! Test the actual pre-build predicate, replay and original probe order.
use super::*;

fn col(side: Side, name: &str, alias: &str) -> VortexRelationalJoinColumn {
    VortexRelationalJoinColumn {
        side,
        column: ColumnRef::new(name).unwrap(),
        output_column: alias.into(),
    }
}

fn query(
    probe: VortexRelationalPlan,
    child: VortexRelationalPlan,
    build: VortexRelationalPlan,
) -> VortexRelationalPlan {
    let VortexRelationalPlan::Join(mut inner) = join_scans(child, build, JoinKind::Inner) else {
        unreachable!()
    };
    inner.columns = vec![
        col(Side::Left, "other", "from_first"),
        col(Side::Right, "other", "target"),
        col(Side::Right, "text", "payload"),
    ];
    let VortexRelationalPlan::Join(mut outer) =
        join_scans(probe, VortexRelationalPlan::Join(inner), JoinKind::Inner)
    else {
        unreachable!()
    };
    outer.keys[0].right = ColumnRef::new("target").unwrap();
    outer.columns = vec![
        col(Side::Left, "other", "position"),
        col(Side::Right, "from_first", "child"),
        col(Side::Right, "payload", "value"),
    ];
    VortexRelationalPlan::Join(outer)
}

fn admitted(plan: &PreparedVortexRelational) -> Option<u64> {
    let PreparedRoot::Bound(root) = &plan.root else {
        panic!("expected bound join")
    };
    let NodeKind::Join { left, right, spec } = &root.kind else {
        panic!("expected join")
    };
    probe_domain::eligible(plan, left, right, spec)
}

#[test]
fn filtered_probe_lends_membership_without_reordering_or_deduplicating() {
    let probe = key_fixture(&[Some(5), Some(3), None, Some(3)]);
    let child = key_fixture(&[Some(7), Some(1), None, Some(7)]);
    let build = key_fixture(&[
        Some(9),
        Some(7),
        None,
        Some(7),
        None,
        Some(7),
        Some(8),
        Some(1),
        Some(7),
    ]);
    let plan = query(
        probe.scan(&["n", "other"], Some(equal("n", 3))),
        child.scan(&["n", "other"], None),
        build.scan(&["n", "other", "text"], None),
    );
    let prepared = prepare(&[&probe, &child, &build], &plan);
    assert!(admitted(&prepared).is_some());
    let start = prepared.snapshot().memory.reserved_bytes;
    for _ in 0..2 {
        #[cfg(debug_assertions)]
        let obs = Observation::start();
        let out = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&out),
            [(1, 0), (1, 3), (3, 0), (3, 3)]
                .map(|(position, child)| json!({"position":position,"child":child,"value":"λ-3"}))
        );
        let report = out.execution.input.as_ref().unwrap();
        assert!(report.end_of_input_observed && report.output_ownership_detached);
        assert!(out.execution.native_io_certificate.is_certified());
        #[cfg(debug_assertions)]
        {
            let obs = obs.finish();
            assert_eq!(
                (obs.captured_probe_rows, obs.captured_probe_filters),
                (2, 1)
            );
        }
        drop(out);
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, start);
    }
}

#[test]
fn proven_build_filter_keeps_the_requested_lanes_and_source_order() {
    // Both the filtered probe and the other child have one tiny batch.
    // Only the filtered build can supply multiple workers.
    let probe = key_fixture(&[Some(3), None, Some(3), Some(8)]);
    let child = key_fixture(&[Some(7), Some(7), Some(-2)]);
    let keys: Vec<_> = (0..32768)
        .map(|i| {
            if i % 7 == 0 {
                None
            } else {
                Some((i * 2 + 1) % 131)
            }
        })
        .collect();
    let build = grouped_key_fixture(&keys, 4096);
    let files = [&probe, &child, &build];
    let plan = query(
        probe.scan(&["n", "other"], Some(equal("n", 3))),
        child.scan(&["n", "other"], None),
        build.scan(&["n", "other", "text"], None),
    );
    for lanes in [1, 4, 2] {
        let prepared = prepare_with_resources(
            &files,
            &plan,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap(),
        );
        assert_eq!(admitted(&prepared), Some(4));
        let start = prepared.snapshot().memory.reserved_bytes;
        let token = CancellationToken::default();
        let result = prepared.for_each_batch(&token, |_, ctx| {
            token.cancel();
            ctx.check_cancelled()
        });
        assert!(result.is_err() && token.is_cancelled());
        assert_eq!(prepared.snapshot().completed_executions, 0);
        #[cfg(debug_assertions)]
        let obs = Observation::start();
        let out = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&out),
            [(0, 0), (0, 1), (2, 0), (2, 1)]
                .map(|(position, child)| json!({"position":position,"child":child,"value":"λ-3"}))
        );
        assert!(out.execution.native_io_certificate.is_certified());
        let input = out.execution.input.as_ref().unwrap();
        assert!(input.end_of_input_observed && input.output_ownership_detached);
        assert_eq!(input.join_build_rows_detached, 3);
        #[cfg(debug_assertions)]
        assert_eq!(obs.finish().captured_probe_filters, 1);
        assert_eq!(out.execution.operator_workers, lanes as u64);
        drop(out);
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, start);
    }
}

#[test]
fn probe_domain_declines_outer_join_wrong_origin_and_unrestricted_scan() {
    let probe = key_fixture(&[Some(3), Some(3)]);
    let child = key_fixture(&[Some(7), Some(1), Some(7)]);
    let build = key_fixture(&[Some(7), None, Some(1), Some(7), None, Some(7)]);
    let make = |predicate| {
        query(
            probe.scan(&["n", "other"], predicate),
            child.scan(&["n", "other"], None),
            build.scan(&["n", "other", "text"], None),
        )
    };
    let bind = |plan: &_| prepare(&[&probe, &child, &build], plan);
    assert!(admitted(&bind(&make(None))).is_none());
    let plain = make(Some(equal("n", 3)));
    assert!(admitted(&bind(&plain)).is_some());
    for variant in 0..3 {
        let VortexRelationalPlan::Join(mut outer) = plain.clone() else {
            unreachable!()
        };
        let VortexRelationalPlan::Join(inner) = &mut outer.right else {
            unreachable!()
        };
        match variant {
            0 => outer.kind = JoinKind::Left,
            1 => inner.kind = JoinKind::Left,
            _ => outer.keys[0].right = ColumnRef::new("from_first").unwrap(),
        }
        let prepared = bind(&VortexRelationalPlan::Join(outer));
        assert!(admitted(&prepared).is_none());
        prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
    }
}

#[test]
fn indexed_probe_keeps_its_extent_and_releases_the_replay_on_cancellation() {
    use super::super::indexed::Indexed;
    let files = [Indexed::new(), Indexed::new(), Indexed::new()];
    let probe = key_batch(&[Some(3), Some(2), Some(3), None]);
    let child = key_batch(&[Some(2), Some(5), Some(2)]);
    let build = key_batch(&[
        Some(2),
        Some(5),
        Some(1),
        Some(2),
        Some(5),
        None,
        Some(2),
        Some(1),
    ]);
    for (file, batch) in files.iter().zip([probe, child, build]) {
        file.write(
            "group.arrow",
            &[batch.slice(0, 2), batch.slice(2, batch.num_rows() - 2)],
            None,
        );
    }
    let prepared = prepare_relational_with_schema(policy(), |p| {
        let VortexRelationalPlan::Scan(mut scan) = files[0].scan(p)? else {
            unreachable!()
        };
        scan.predicate = Some(equal("n", 3));
        Ok(query(
            VortexRelationalPlan::Scan(scan),
            files[1].scan(p)?,
            files[2].scan(p)?,
        ))
    })
    .unwrap();
    assert_eq!(admitted(&prepared), Some(4));
    let before = prepared.snapshot().memory.reserved_bytes;
    let token = CancellationToken::default();
    let error = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("cancelled"), "{error}");
    assert_eq!(prepared.snapshot().completed_executions, 0);
    for _ in 0..2 {
        #[cfg(debug_assertions)]
        let obs = Observation::start();
        let out = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&out),
            [(0, 0), (0, 2), (2, 0), (2, 2)]
                .map(|(position, child)| json!({"position":position,"child":child,"value":"λ-3"}))
        );
        let report = out.execution.input.as_ref().unwrap();
        assert_eq!(report.columnar_sources, 3);
        assert!(report.end_of_input_observed && out.execution.native_io_certificate.is_certified());
        #[cfg(debug_assertions)]
        assert_eq!(obs.finish().captured_probe_filters, 1);
        drop(out);
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
    }
}

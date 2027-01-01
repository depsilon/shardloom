//! A small probe forces all parallel work to come from the retained build.
//! Input ranges must join their equal boundary without losing a duplicate.

use super::*;

fn records(keys: impl Iterator<Item = Option<i64>>, start: i64) -> ArrayRef {
    let keys = PrimitiveArray::from_option_iter(keys).into_array();
    let stop = start + i64::try_from(keys.len()).unwrap();
    StructArray::from_fields(&[
        ("entity", keys),
        (
            "amount",
            PrimitiveArray::from_iter(start..stop).into_array(),
        ),
    ])
    .unwrap()
    .into_array()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Build {
    Ordered,
    Hash,
    Positions,
}

fn check(key: impl Fn(usize) -> Option<i64>, probe: &[Option<i64>], kind: JoinKind, build: Build) {
    let left = Fixture::new(records(probe.iter().copied(), 100), 5);
    let right = Fixture::new(records((0..ROWS).map(key), 0), HALF / 2);
    let request = join(&left, &right, kind);
    let mut baseline = None;
    for lanes in [1, 4] {
        let prepared = prepare_relational(&request, with_lanes(lanes)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let observer = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        #[cfg(debug_assertions)]
        {
            let observed = observer.finish();
            let hashed = observed.join_build_hash_rows;
            let combined = build == Build::Ordered && lanes > 1;
            let replayed = build == Build::Ordered && lanes == 1;
            assert_eq!(
                observed.join_ordered_combined_rows,
                u64::from(combined) * ROWS as u64
            );
            assert_eq!(
                observed.join_ordered_replayed_rows,
                u64::from(replayed) * ROWS as u64
            );
            if build != Build::Ordered {
                assert_eq!(hashed == 0, lanes > 1 && build == Build::Positions);
            }
        }
        let execution = &result.execution;
        let cert = &execution.native_io_certificate;
        assert!(cert.is_certified() && !cert.fallback_attempted);
        #[cfg(feature = "native-plan-observation")]
        {
            let completed: serde_json::Value = serde_json::from_str(
                cert.source_pushdown_report
                    .proof_basis
                    .split_ascii_whitespace()
                    .find_map(|token| token.strip_prefix("native_completed_v1="))
                    .unwrap(),
            )
            .unwrap();
            // The coordinator seals once, whether workers supplied ordered
            // marks, mixed positions or records requiring a serial index.
            let counts = &completed["counts"];
            assert_eq!(counts["sealed_builds"], 1, "lanes={lanes}");
            assert_eq!(counts["retained_build_rows"], ROWS as u64, "lanes={lanes}");
        }
        assert_eq!(execution.operator_workers, lanes.min(2) as u64);
        assert_eq!(
            cert.join_work.runtime_filter.ordered_range_builds,
            u64::from(build == Build::Ordered)
        );
        let rows = json_rows(&result);
        assert!(rows.len() >= probe.len());
        if let Some(expected) = &baseline {
            assert_eq!(&rows, expected);
        } else {
            baseline = Some(rows);
        }
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn build_ranges_keep_ascending_and_descending_duplicates_in_probe_order() {
    for sign in [1, -1] {
        let mid = sign * (i64::try_from(HALF).unwrap() / 3);
        check(
            |row| Some(sign * (i64::try_from(row).unwrap() / 3)),
            &[Some(mid), Some(0), None, Some(mid), Some(i64::MAX)],
            JoinKind::Left,
            Build::Ordered,
        );
    }
}

#[test]
fn build_ranges_reject_an_inversion_at_the_seam_or_a_late_null() {
    // Both halves ascend, but the second reuses keys from the first.
    check(
        |i| Some(i64::try_from(i % HALF).unwrap()),
        &[Some(0), Some(19), None],
        JoinKind::Inner,
        Build::Hash,
    );
    check(
        |i| (i != ROWS - 1).then_some(i64::try_from(i).unwrap()),
        &[Some(5), None],
        JoinKind::Full,
        Build::Hash,
    );
}

#[test]
fn mixed_build_keys_link_ranges_without_a_serial_hash_rebuild() {
    for kind in [
        JoinKind::Inner,
        JoinKind::Left,
        JoinKind::Right,
        JoinKind::Full,
    ] {
        check(
            |i| (i % 331 != 0).then_some(i64::try_from((i * 383) % 1031).unwrap() - 500),
            &[Some(-500), None, Some(123), Some(123), Some(532)],
            kind,
            Build::Positions,
        );
    }
}

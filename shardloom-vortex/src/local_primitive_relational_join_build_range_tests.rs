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

fn check(key: impl Fn(usize) -> Option<i64>, probe: &[Option<i64>], kind: JoinKind, ordered: bool) {
    let left = Fixture::new(records(probe.iter().copied(), 100), 5);
    let right = Fixture::new(records((0..ROWS).map(key), 0), HALF / 2);
    let request = join(&left, &right, kind);
    let mut baseline = None;
    for lanes in [1, 4] {
        let prepared = prepare_relational(&request, with_lanes(lanes)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let execution = &result.execution;
        let cert = &execution.native_io_certificate;
        assert!(cert.is_certified() && !cert.fallback_attempted);
        assert_eq!(execution.operator_workers, lanes.min(2) as u64);
        assert_eq!(
            cert.join_work.runtime_filter.ordered_range_builds,
            u64::from(ordered)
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
            true,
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
        false,
    );
    check(
        |i| (i != ROWS - 1).then_some(i64::try_from(i).unwrap()),
        &[Some(5), None],
        JoinKind::Full,
        false,
    );
}

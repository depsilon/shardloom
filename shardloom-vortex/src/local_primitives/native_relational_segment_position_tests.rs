use super::*;

fn check(positions: &SegmentPositions, starts: &[usize], row: usize) {
    let expected = starts.partition_point(|&start| start <= row);
    assert_eq!(
        positions.partition(starts, row, |&start| start),
        expected,
        "segments={} row={row}",
        starts.len()
    );
}

#[test]
fn segment_bounds_preserve_every_prefix_equal_starts_and_large_jumps() {
    let mut positions = SegmentPositions::default();
    let mut starts = Vec::new();
    let mut end = 0usize;
    for index in 0..144 {
        let length = match index % 11 {
            0..=2 => 0,
            6 => 513,
            _ => index % 5 + 1,
        };
        starts.push(end);
        positions.observe(index, end, length);
        end += length;
        for row in 0..=end {
            check(&positions, &starts, row);
        }
        check(&positions, &starts, usize::MAX);
    }
    for start in [
        1usize << (usize::BITS - 2),
        usize::MAX - 1,
        usize::MAX - 1,
        usize::MAX,
    ] {
        positions.observe(starts.len(), start, 0);
        starts.push(start);
        for &value in &starts {
            check(&positions, &starts, value.saturating_sub(1));
            check(&positions, &starts, value);
            check(&positions, &starts, value.saturating_add(1));
        }
    }
    starts.clear();
    for index in 0..64 {
        let start = index * 17;
        positions.observe(index, start, 17);
        starts.push(start);
        check(&positions, &starts, start + 16);
        assert_eq!(positions.locate(start + 16), Some((index, 16)));
    }
}

#[test]
fn segment_bounds_decline_wider_segment_numbers_and_restart_cleanly() {
    let mut positions = SegmentPositions::default();
    let mut starts = Vec::new();
    for index in 0..=usize::from(u16::MAX) + 2 {
        let start = index * 5 / 3;
        positions.observe(index, start, 1);
        starts.push(start);
        if index >= usize::from(u16::MAX) - 1 {
            for row in [0, 1, start / 2, start - 1, start, start + 1, usize::MAX] {
                check(&positions, &starts, row);
            }
            assert_eq!(positions.bounds.covered == 0, index > usize::from(u16::MAX));
        }
    }
    positions.observe(0, 0, 7);
    assert_eq!(positions.locate(6), Some((0, 6)));
    positions.observe(1, 7, 3);
    positions.observe(2, 10, 14);
    assert!(positions.locate(10).is_none());
    check(&positions, &[0, 7, 10], 10);
}

#[test]
fn segment_bounds_shorten_irregular_searches_without_row_or_segment_storage() {
    assert_eq!(size_of::<StartBounds>(), 32);
    let mut positions = SegmentPositions::default();
    let mut starts = Vec::new();
    let mut total = 0;
    for index in 0..611 {
        let length = 32 + (index * 73) % 113;
        positions.observe(index, total, length);
        starts.push(total);
        total += length;
    }
    let (mut full, mut bounded) = (0usize, 0usize);
    for row in 0..total {
        let expected = starts.partition_point(|&start| {
            full += 1;
            start <= row
        });
        let actual = positions.partition(&starts, row, |&start| {
            bounded += 1;
            start
        });
        assert_eq!(actual, expected);
    }
    assert!(
        4 * bounded < 3 * full,
        "{total} positions, {bounded} bounded and {full} full comparisons"
    );
}

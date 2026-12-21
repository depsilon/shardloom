//! A bounded observation of successful ordered joins. The job marker precedes
//! pool publication. Receipt credit starts at join and ends at permit release.
//! Intervals on different results can overlap, including on a single worker.

use std::{
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Default, serde::Serialize)]
pub(super) struct Summary {
    pub(super) joined: u64,
    ready_before_join: u64,
    ready_before_join_nanos: u128,
    waiting_for_job_nanos: u128,
    handoff_nanos: u128,
    pub(super) taken_for_merge: u64,
    pub(super) dropped_without_merge: u64,
    joined_to_merge_nanos: u128,
    merge_to_release_nanos: u128,
    joined_to_drop_nanos: u128,
    joined_bytes: u128,
    peak_held_bytes: u64,
    pub(super) held_bytes: u64,
}

impl Summary {
    pub(super) fn check_complete(&self, joined: u64, wait_nanos: u128) {
        assert_eq!(self.joined, joined);
        assert!(self.ready_before_join <= joined);
        assert_eq!(self.waiting_for_job_nanos + self.handoff_nanos, wait_nanos);
        assert_eq!(self.taken_for_merge + self.dropped_without_merge, joined);
        assert_eq!(self.held_bytes, 0);
    }
}

/// One shared summary per stage, plus at most one sample per live window slot.
/// Worker completion never takes the summary lock.
#[derive(Clone, Default)]
pub(super) struct Tracker(Arc<Mutex<Summary>>);

impl Tracker {
    pub(super) fn start(&self) -> Arc<Sample> {
        Arc::new(Sample {
            tracker: self.clone(),
            returned: OnceLock::new(),
            receipt: OnceLock::new(),
            merge: OnceLock::new(),
        })
    }

    pub(super) fn snapshot(&self) -> Summary {
        self.0.lock().unwrap().clone()
    }
}

pub(super) struct Sample {
    tracker: Tracker,
    returned: OnceLock<Instant>,
    receipt: OnceLock<(Instant, u64)>,
    merge: OnceLock<Instant>,
}

impl Sample {
    pub(super) fn returned(&self) {
        self.returned.set(Instant::now()).unwrap();
    }

    pub(super) fn joined(&self, started: Instant, elapsed: Duration, bytes: u64) {
        let returned = *self.returned.get().expect("joined before job returned");
        self.receipt.set((started + elapsed, bytes)).unwrap();
        let waiting = returned.saturating_duration_since(started).min(elapsed);
        let mut totals = self.tracker.0.lock().unwrap();
        totals.joined += 1;
        totals.ready_before_join += u64::from(returned <= started);
        totals.ready_before_join_nanos += started.saturating_duration_since(returned).as_nanos();
        totals.waiting_for_job_nanos += waiting.as_nanos();
        totals.handoff_nanos += elapsed.saturating_sub(waiting).as_nanos();
        totals.joined_bytes += u128::from(bytes);
        totals.held_bytes += bytes;
        totals.peak_held_bytes = totals.peak_held_bytes.max(totals.held_bytes);
    }

    pub(super) fn take_for_merge(&self) {
        self.merge.set(Instant::now()).unwrap();
    }

    pub(super) fn release(&self, end: Instant) {
        // Failed submissions and a cancellation drain have no joined receipt.
        let Some(&(joined, bytes)) = self.receipt.get() else {
            return;
        };
        let mut totals = self.tracker.0.lock().unwrap();
        totals.held_bytes -= bytes;
        if let Some(&merge) = self.merge.get() {
            totals.taken_for_merge += 1;
            totals.joined_to_merge_nanos += merge.duration_since(joined).as_nanos();
            totals.merge_to_release_nanos += end.duration_since(merge).as_nanos();
        } else {
            totals.dropped_without_merge += 1;
            totals.joined_to_drop_nanos += end.duration_since(joined).as_nanos();
        }
    }
}

#[test]
fn joins_split_only_their_own_wait_and_track_overlapping_credits() {
    let tracker = Tracker::default();
    let base = Instant::now();
    let at = |nanos| base + Duration::from_nanos(nanos);
    let first = tracker.start();
    let second = tracker.start();
    first.returned.set(at(15)).unwrap();
    second.returned.set(at(3)).unwrap();
    first.joined(at(5), Duration::from_nanos(12), 160);
    second.joined(at(20), Duration::from_nanos(1), 40);
    assert_eq!(tracker.snapshot().held_bytes, 200);
    first.merge.set(at(30)).unwrap();
    first.release(at(42));
    assert_eq!(tracker.snapshot().held_bytes, 40);
    second.release(at(46));
    let totals = tracker.snapshot();
    totals.check_complete(2, 13);
    assert_eq!(totals.ready_before_join, 1);
    assert_eq!(totals.ready_before_join_nanos, 17);
    assert_eq!(totals.waiting_for_job_nanos, 10);
    assert_eq!(totals.handoff_nanos, 3);
    assert_eq!(totals.joined_to_merge_nanos, 13);
    assert_eq!(totals.merge_to_release_nanos, 12);
    assert_eq!(totals.joined_to_drop_nanos, 25);
    assert_eq!(totals.peak_held_bytes, 200);
}

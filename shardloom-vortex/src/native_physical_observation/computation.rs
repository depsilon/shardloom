//! Request-local observations for hot accessors without a context argument.
//! Captured only by successful workers and consumers. Worker deltas remain
//! the sole bridge to their caller (including when a pool reuses the thread).
use std::{cell::RefCell, marker::PhantomData, rc::Rc};

use super::{ArrayRef, Computation, Layout, LiveMemoryPool, Probe, Work, describe};

#[derive(Default)]
struct Local {
    counts: Computation,
    probes: Probe,
    short_keys: Layout,
}

thread_local! {
    static ACTIVE: RefCell<Option<Local>> = const { RefCell::new(None) };
}

// The scope must end on its originating thread. No storage is allocated.
pub(crate) struct Scope {
    previous: Option<Local>,
    thread: PhantomData<Rc<()>>,
}

impl Scope {
    pub(crate) fn enter() -> Self {
        Self {
            previous: ACTIVE.replace(Some(Local::default())),
            thread: PhantomData,
        }
    }

    pub(crate) fn complete(self, report: &mut Work) {
        if let Some(local) = ACTIVE.take() {
            report.computation.merge(local.counts);
            report.probes.merge(local.probes);
            report.short_group_input.merge(local.short_keys);
        }
        drop(self); // Restore the caller before it accepts this contribution.
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        ACTIVE.set(self.previous.take());
    }
}

#[inline]
pub(crate) fn record(change: impl FnOnce(&mut Computation)) {
    ACTIVE.with_borrow_mut(|active| {
        if let Some(work) = active {
            change(&mut work.counts);
        }
    });
}

/// Physical index operations are independent of logical probe rows. Count
/// only in the current request or worker, never on the shared index.
#[inline]
pub(crate) fn record_probe(change: impl FnOnce(&mut Probe)) {
    ACTIVE.with_borrow_mut(|active| {
        if let Some(work) = active {
            change(&mut work.probes);
        }
    });
}

/// Describe the field at the actual preparation boundary without repeating
/// field resolution or taking a request lock for every tiny delivery.
pub(crate) fn short_input(column: &ArrayRef, memory: &LiveMemoryPool) {
    ACTIVE.with_borrow_mut(|active| {
        if let Some(work) = active {
            work.short_keys.merge(describe(column, memory));
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computation_scopes_merge_completed_workers_and_restore_the_caller() {
        let caller = Scope::enter();
        record(|work| work.group_ordinal_rows = 17);
        record_probe(|p| p.directory_lookups = 5);
        let mut report = Work::default();
        let child = Scope::enter();
        record(|work| work.group_ordinal_rows = 8);
        record_probe(|p| p.directory_lookups = 2);
        let mut delta = Work::default();
        child.complete(&mut delta);
        report.merge(delta);
        {
            let _aborted = Scope::enter();
            record(|work| work.group_ordinal_rows = 999);
            record_probe(|p| p.directory_lookups = 999);
        }
        record(|work| work.aggregate_value_preparations = 3);
        caller.complete(&mut report);
        assert_eq!(report.counts.workers_completed, 1);
        assert_eq!(report.computation.group_ordinal_rows, 25);
        assert_eq!(report.probes.directory_lookups, 7);
        assert_eq!(report.computation.aggregate_value_preparations, 3);

        // A new request on this same thread starts empty.
        let mut next = Work::default();
        Scope::enter().complete(&mut next);
        assert_eq!(next.computation.group_ordinal_rows, 0);
        assert_eq!(next.probes.directory_lookups, 0);
        assert_eq!(next.computation.aggregate_value_preparations, 0);
    }
}

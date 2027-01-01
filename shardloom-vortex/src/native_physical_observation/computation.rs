//! Request-local observations for hot accessors without a context argument.
//! Captured only by successful workers and consumers. Worker deltas remain
//! the sole bridge to their caller (including when a pool reuses the thread).
use std::{cell::RefCell, marker::PhantomData, rc::Rc};

use super::{Computation, Work};

thread_local! {
    static ACTIVE: RefCell<Option<Computation>> = const { RefCell::new(None) };
}

// The scope must end on its originating thread. No storage is allocated.
pub(crate) struct Scope {
    previous: Option<Computation>,
    thread: PhantomData<Rc<()>>,
}

impl Scope {
    pub(crate) fn enter() -> Self {
        Self {
            previous: ACTIVE.replace(Some(Computation::default())),
            thread: PhantomData,
        }
    }

    pub(crate) fn complete(self, report: &mut Work) {
        if let Some(local) = ACTIVE.take() {
            report.computation.merge(local);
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
            change(work);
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
        let mut report = Work::default();
        let child = Scope::enter();
        record(|work| work.group_ordinal_rows = 8);
        let mut delta = Work::default();
        child.complete(&mut delta);
        report.merge(delta);
        {
            let _aborted = Scope::enter();
            record(|work| work.group_ordinal_rows = 999);
        }
        record(|work| work.aggregate_value_preparations = 3);
        caller.complete(&mut report);
        assert_eq!(report.counts.workers_completed, 1);
        assert_eq!(report.computation.group_ordinal_rows, 25);
        assert_eq!(report.computation.aggregate_value_preparations, 3);

        // A new request on this same thread starts empty.
        let mut next = Work::default();
        Scope::enter().complete(&mut next);
        assert_eq!(next.computation.group_ordinal_rows, 0);
        assert_eq!(next.computation.aggregate_value_preparations, 0);
    }
}

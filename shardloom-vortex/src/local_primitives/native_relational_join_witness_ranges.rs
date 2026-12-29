//! Each range owns only exact signed-key contributions. Keys, counts and
//! ordered existence bounds use the same first-occurrence directory. Never
//! concatenate hash positions or publish an index before all ranges finish.

use super::super::{
    native_capacity::{bytes, has_headroom},
    native_relational_index::UniqueMarks,
};
use super::{
    ArrayRef, CountTarget, Join, LiveMemoryPool, NativeExecutionContext, ReservedVec, Result,
    RowIndex, Spec, Summary,
    counts::Counts,
    extrema::{Extrema, Layout},
    failed,
    witnesses::Witnesses,
};

enum Payload {
    Membership,
    Ordered(Layout),
    Counts(CountTarget),
}

pub(in crate::local_primitives) struct WitnessBuild {
    spec: Spec,
    payload: Payload,
}

enum Partial {
    Membership(Witnesses<()>),
    Ordered(Extrema),
    Counts(Counts),
}

pub(in crate::local_primitives) struct WitnessRange {
    partial: Partial,
    index: RowIndex,
    marks: Option<UniqueMarks>,
}

impl WitnessRange {
    /// Local key order is final only after this worker has seen all pages.
    /// No input rows or payload values escape through the marks.
    pub(in crate::local_primitives) fn complete(
        mut self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        self.marks = match &self.partial {
            Partial::Membership(keys) => keys.mark(context)?,
            Partial::Ordered(bounds) => bounds.mark(context)?,
            Partial::Counts(counts) => counts.keys.mark(context)?,
        };
        Ok(self)
    }

    fn is_empty(&self) -> bool {
        match &self.partial {
            Partial::Membership(keys) => keys.len() == 0,
            Partial::Ordered(bounds) => bounds.len() == 0,
            Partial::Counts(counts) => counts.keys.len() == 0,
        }
    }
}

/// One optional contribution per nonempty range, in the same order as
/// the checked payload merge. Never publish a prefix or infer a hit from
/// an incomplete set. Unordered ranges keep the original exact directory.
pub(in crate::local_primitives) struct WitnessPages<'a, 'p> {
    join: &'a mut Join<'p>,
    marks: Option<ReservedVec<UniqueMarks>>,
}

impl<'a, 'p> WitnessPages<'a, 'p> {
    pub(in crate::local_primitives) fn new(
        join: &'a mut Join<'p>,
        count: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        if join.build_finished
            || !matches!(
                join.summary,
                Some(Summary::Signed(_) | Summary::Ordered(_) | Summary::Counts(_))
            )
        {
            return Err(failed("join no longer accepts signed witnesses"));
        }
        let marks = if count > 1 && has_headroom(context.memory(), bytes::<UniqueMarks>(count)?) {
            ReservedVec::try_with_capacity(context.memory(), count)?
        } else {
            None
        };
        Ok(Self { join, marks })
    }

    pub(in crate::local_primitives) fn merge(
        &mut self,
        mut range: WitnessRange,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if !range.is_empty()
            && let Some(pages) = self.marks.as_mut()
        {
            if let Some(page) = range.marks.take()
                && pages.values.len() < pages.values.capacity()
            {
                pages.values.push(page);
            } else {
                self.marks = None;
            }
        }
        self.join.merge_witnesses(range, context)
    }

    pub(in crate::local_primitives) fn seal(
        self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.join.seal_build(None, self.marks, context)
    }
}

impl Join<'_> {
    pub(in crate::local_primitives) fn witness_build(&self) -> Option<WitnessBuild> {
        if self.build_finished {
            return None;
        }
        let payload = match self.summary.as_ref()? {
            Summary::Signed(_) => Payload::Membership,
            Summary::Ordered(state) => Payload::Ordered(state.layout()),
            Summary::Counts(state) => Payload::Counts(state.target()),
            Summary::Keys(_) => return None,
        };
        Some(WitnessBuild {
            spec: (*self.spec).clone(),
            payload,
        })
    }

    pub(in crate::local_primitives) fn merge_witnesses(
        &mut self,
        range: WitnessRange,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        if self.build_finished {
            return Err(failed("join witness index already sealed"));
        }
        let WitnessRange { partial, index, .. } = range;
        // Move the first directory together with its own index. Later
        // directories contribute only distinct keys in encounter order.
        let retained = match (&mut self.summary, partial) {
            (Some(Summary::Signed(state)), Partial::Membership(other)) => {
                let before = state.len();
                if before == 0 {
                    self.index = index;
                    *state = other;
                } else {
                    drop(index);
                    state.merge(&mut self.index, &other, |(), ()| {}, context)?;
                }
                state.len() - before
            }
            (Some(Summary::Ordered(state)), Partial::Ordered(other)) => {
                if state.len() == 0 {
                    self.index = index;
                    *state = other;
                } else {
                    drop(index);
                    state.merge(&mut self.index, &other, context)?;
                }
                return Ok(());
            }
            (Some(Summary::Counts(state)), Partial::Counts(other))
                if state.target() == other.target() =>
            {
                let before = state.keys.len();
                state.append(&mut self.index, other, index, context)?;
                state.keys.len() - before
            }
            _ => return Err(failed("join witness representation changed")),
        };
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.join_retained_right_rows += retained as u64;
        });
        let _ = retained;
        Ok(())
    }
}

/// Allow a directory per input row, one hash slot, the merged
/// directory and growth. All allocations debit the execution pool.
pub(super) fn directory_bytes(rows: u64, value: usize) -> u64 {
    let entry = size_of::<i64>() + size_of::<usize>() + value;
    rows.saturating_mul(entry as u64).saturating_mul(4)
}

impl WitnessBuild {
    pub(in crate::local_primitives) fn directory_bytes(&self, rows: u64) -> u64 {
        let value = match &self.payload {
            Payload::Membership => 0,
            Payload::Ordered(layout) => layout.value_bytes(),
            Payload::Counts(_) => size_of::<u64>(),
        };
        directory_bytes(rows, value)
    }

    pub(in crate::local_primitives) fn begin(
        &self,
        memory: &LiveMemoryPool,
    ) -> Result<WitnessRange> {
        let partial = match &self.payload {
            Payload::Membership => Partial::Membership(Witnesses::new(memory)?),
            Payload::Ordered(layout) => Partial::Ordered(layout.begin(memory)?),
            Payload::Counts(target) => Partial::Counts(Counts::new(*target, memory)?),
        };
        Ok(WitnessRange {
            partial,
            marks: None,
            index: RowIndex::for_set(memory)?,
        })
    }

    pub(in crate::local_primitives) fn consume(
        &self,
        state: &mut WitnessRange,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        state.marks = None;
        match &mut state.partial {
            Partial::Membership(keys) => {
                keys.build(&self.spec.right_keys, &mut state.index, array, context)?;
            }
            Partial::Ordered(bounds) => {
                bounds.build(&self.spec, &mut state.index, array, context)?;
            }
            Partial::Counts(counts) => {
                counts.build(&self.spec, &mut state.index, array, context)?;
            }
        }
        Ok(())
    }
}

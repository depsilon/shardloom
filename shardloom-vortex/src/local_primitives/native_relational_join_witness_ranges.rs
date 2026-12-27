//! Each range owns only exact signed-key contributions. Keys, counts and
//! ordered existence bounds use the same first-occurrence directory. Never
//! concatenate hash positions or publish an index before all ranges finish.

use super::{
    ArrayRef, CountTarget, Join, LiveMemoryPool, NativeExecutionContext, Result, RowIndex, Spec,
    Summary,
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
        let WitnessRange { partial, index } = range;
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
                // NULL keys do not create entries, but an all-NULL range
                // still contributes to the checked cardinality bound.
                if state.empty() {
                    self.index = index;
                    *state = other;
                } else {
                    drop(index);
                    state.merge(&mut self.index, &other, context)?;
                }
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

impl WitnessBuild {
    /// Allow a directory per input row, one hash slot, the merged
    /// directory and growth. All allocations debit the execution pool.
    pub(in crate::local_primitives) fn directory_bytes(&self, rows: u64) -> u64 {
        let value = match &self.payload {
            Payload::Membership => 0,
            Payload::Ordered(layout) => layout.value_bytes(),
            Payload::Counts(_) => size_of::<u64>(),
        };
        let entry = size_of::<i64>() + size_of::<usize>() + value;
        rows.saturating_mul(entry as u64).saturating_mul(4)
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

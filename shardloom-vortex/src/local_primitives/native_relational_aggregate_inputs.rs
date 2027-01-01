//! A physical column can outlive an intervening measure, never its input
//! delivery. Links describe potential uses. Only the actual immutable input
//! and the live filter selection authorize sharing a prepared value owner.
use super::{Function, Measure, PreparedColumn, Result};
use crate::{
    local_primitives::native_capacity::{ReservedVec, bytes, has_headroom},
    resident_session::NativeExecutionContext,
};
use std::sync::Arc;
use vortex::array::dtype::DType;

fn value_input(m: &Measure) -> bool {
    matches!(
        m.function,
        Function::Sum
            | Function::Avg
            | Function::SumExact
            | Function::AvgExact
            | Function::Min
            | Function::Max
    ) && m.column.is_some()
        && m.secondary_column.is_none()
        && m.selection.is_none()
        && m.distinct_fields.is_empty()
}

/// A link always points forward to the next use in measure order. The
/// indices are shared by all states of the same bound program.
/// The usual one-use binding needs no additional vector or execution owner.
#[derive(Clone, Default)]
pub(super) struct Uses(Option<Arc<[usize]>>);

impl Uses {
    pub(super) fn bind(
        measures: &[Measure],
        canonical: Option<&[usize]>,
        same_projection: impl Fn(&str, &str) -> bool,
    ) -> Self {
        if measures.len() < 3 {
            return Self::default();
        }
        let eligible =
            |i: usize| canonical.is_none_or(|slots| slots[i] == i) && value_input(&measures[i]);
        let mut uses: Option<Vec<usize>> = None;
        for (i, m) in measures.iter().enumerate() {
            if !eligible(i) {
                continue;
            }
            let name = m.column.as_deref().expect("named value");
            for j in (0..i).rev() {
                let prior = &measures[j];
                // The selection owner ends when the filter changes.
                if canonical.is_some_and(|slots| slots[j] != j) {
                    continue;
                }
                if prior.filter_column != m.filter_column {
                    break;
                }
                if !eligible(j) {
                    continue;
                }
                let other = prior.column.as_deref().expect("named value");
                if prior.decimal_source != m.decimal_source
                    || prior.input_ptype != m.input_ptype
                    || (name != other && !same_projection(name, other))
                {
                    continue;
                }
                if i > j + 1 {
                    uses.get_or_insert_with(|| vec![0; measures.len()])[j] = i;
                }
                break;
            }
        }
        Self(uses.map(Arc::from))
    }

    pub(super) fn start(&self) -> Option<Delivery<'_>> {
        Some(Delivery {
            next: self.0.as_deref()?,
            due: 0,
            retained: None,
        })
    }
}

type Pending<'a> = (usize, PreparedColumn<'a>);

pub(super) struct Delivery<'a> {
    next: &'a [usize],
    due: usize,
    retained: Option<ReservedVec<Pending<'a>>>,
}

impl<'a> Delivery<'a> {
    /// Called at the next live measure, after any completed kernel or
    /// canonical followers. No future expression or field is evaluated.
    pub(super) fn advance(
        &mut self,
        index: usize,
        prepared: &mut Option<PreparedColumn<'a>>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let due = std::mem::take(&mut self.due);
        let ready = self.retained.as_mut().and_then(|held| {
            held.values.retain(|(next, _)| *next >= index);
            let slot = held.values.iter().position(|(next, _)| *next == index)?;
            Some(held.values.swap_remove(slot).1)
        });
        if due > index
            && let Some(prior) = prepared.take()
        {
            self.keep(due, prior, context)?;
        }
        if ready.is_some() {
            *prepared = ready;
        }
        if self.retained.as_ref().is_some_and(|v| v.values.is_empty()) {
            self.retained = None;
        }
        Ok(())
    }

    fn keep(
        &mut self,
        due: usize,
        prior: PreparedColumn<'a>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        // The source array is still owned by this delivery. Newly executed
        // buffers and masks keep their existing allocation leases. Only the
        // descriptors require fresh credit. Leave workspace for the next
        // typed value, including the widest supported decimal and validity.
        let margin = (prior.source.len() as u64).saturating_mul(33);
        let memory = context.memory();
        if !has_headroom(memory, margin.saturating_add(bytes::<Pending<'_>>(1)?)) {
            observe_computation!(aggregate_input_credit_declines += 1);
            return Ok(());
        }
        let held = match &mut self.retained {
            Some(held) => held,
            None => self.retained.insert(ReservedVec::new(memory)?),
        };
        if held.try_push((due, prior))? {
            observe_computation!(aggregate_inputs_retained += 1);
        } else {
            observe_computation!(aggregate_input_credit_declines += 1);
        }
        Ok(())
    }

    pub(super) fn completed(&mut self, index: usize, prepared: Option<&PreparedColumn<'_>>) {
        // Never carry a validity-only COUNT or a sidecar for a different
        // hash contract through another operation.
        if self.next[index] != 0
            && let Some(input) = prepared
            && input.values.is_some()
            && !input.hashable
            && matches!(
                input.source.dtype(),
                DType::Decimal(..) | DType::Primitive(..)
            )
        {
            self.due = self.next[index];
        }
    }
}

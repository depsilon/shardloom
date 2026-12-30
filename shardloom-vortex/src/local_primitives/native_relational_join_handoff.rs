//! Carry a checked page only across adjacent, synchronous join callbacks.

use super::{
    ArrayRef, Batch, DType, Join, LiveMemoryPool, NativeExecutionContext, Pairs, Result,
    TakeIndices, failed,
};

/// The producer has finished all selected-value checks and charged the retained
/// columns to this grant. A reader, projection or arbitrary array cannot issue
/// this proof. A following stage may still change the page before probing.
pub(in crate::local_primitives) struct CheckedOutput<'a> {
    page: &'a ArrayRef,
    grant: &'a LiveMemoryPool,
}

impl CheckedOutput<'_> {
    pub(in crate::local_primitives) fn page(&self) -> &ArrayRef {
        self.page
    }

    fn covers(&self, page: &ArrayRef, context: &NativeExecutionContext<'_>) -> bool {
        ArrayRef::ptr_eq(self.page, page) && std::ptr::eq(self.grant, context.memory())
    }
}

impl Join<'_> {
    pub(in crate::local_primitives) fn consume_shared(
        &self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<u64> {
        self.probe_shared(array, None, context, batch_rows, consume)
    }

    pub(in crate::local_primitives) fn consume_chain(
        &self,
        array: ArrayRef,
        previous: Option<&CheckedOutput<'_>>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(CheckedOutput<'_>) -> Result<()>,
    ) -> Result<u64> {
        self.probe_shared(array, previous, context, batch_rows, &mut |page| {
            consume(CheckedOutput {
                page: &page,
                grant: context.memory(),
            })
        })
    }

    fn probe_shared(
        &self,
        array: ArrayRef,
        previous: Option<&CheckedOutput<'_>>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<u64> {
        if !self.build_finished || batch_rows == 0 {
            return Err(failed(
                "shared join requires a sealed build and positive batch rows",
            ));
        }
        let checked = previous.is_some_and(|prior| prior.covers(&array, context));
        let left = Batch::new(array, &self.spec.left_keys, context)?;
        self.probe(&left, checked, context, batch_rows, consume)
    }
}

impl Pairs {
    /// The checked take generator has already compared every output ordinal
    /// with its source. The only implicit mapping is a whole ordered prefix.
    pub(super) fn inherits_probe(
        &self,
        left: Option<&ArrayRef>,
        indices: Option<&TakeIndices>,
    ) -> Result<bool> {
        if !self.checked_probe || left.is_none_or(|array| array.len() != self.len()) {
            return Ok(false);
        }
        match indices {
            Some(indices) => Ok(indices.checked(self.len())?.1),
            None => Ok(self.probe_prefix == Some(self.len())),
        }
    }
}

/// Keep the exact physical owner, including its validity and dictionary. Only
/// already validated leaves with no observation-dependent conversions qualify.
fn can_lend(source: &ArrayRef, dtype: &DType, rows: usize) -> bool {
    source.len() == rows
        && source.dtype() == dtype
        && (dtype.is_int()
            || matches!(
                dtype,
                DType::Decimal(..) | DType::Utf8(_) | DType::Binary(_)
            )
            || crate::native_temporal::accepts_all_storage_values(dtype))
}

pub(super) fn payload(
    source: ArrayRef,
    indices: Option<&TakeIndices>,
    dtype: &DType,
    rows: usize,
    inherited: bool,
    retained: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    if inherited && can_lend(&source, dtype, rows) {
        context.check_cancelled()?;
        #[cfg(all(test, debug_assertions))]
        record(rows, dtype, retained);
        return Ok(retained.then_some(source));
    }
    let selection = super::IndexInput::optional(indices);
    if retained {
        super::probe_column(&source, selection, dtype, context).map(Some)
    } else {
        super::super::native_payload::validate_selection(&source, selection, dtype, context)?;
        Ok(None)
    }
}

#[cfg(all(test, debug_assertions))]
fn record(rows: usize, dtype: &DType, retained: bool) {
    super::super::native_relational_observation::record(|counts| {
        counts.join_inherited_cells += rows as u64;
        if matches!(dtype, DType::Decimal(..)) {
            counts.join_inherited_decimal_cells += rows as u64;
        }
        if !retained {
            counts.join_inherited_hidden_cells += rows as u64;
        }
    });
}

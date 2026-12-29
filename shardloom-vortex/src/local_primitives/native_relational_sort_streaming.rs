//! A stable bounded prefix owns its payload before the next source batch.

use super::{
    ArrayRef, CopyPolicy, NativeExecutionContext, ReservedVec, Result, Rows, SharedRef, Sort, Spec,
    Table, cutoff::Cutoff, failed, output,
};
use crate::local_primitives::{
    native_local_selection::{LocalSelection, Take},
    native_order, native_payload,
};
use std::sync::Arc;

pub(in crate::local_primitives) struct CopyReport {
    pub(in crate::local_primitives) rows: usize,
    pub(in crate::local_primitives) buffer_bytes: u64,
    pub(in crate::local_primitives) retained_buffer_bytes: u64,
}

/// Every range uses the same bound comparator, stable tie rule and validation page size.
pub(in crate::local_primitives) struct PrefixProgram {
    spec: Arc<Spec>,
    cutoff: Option<Arc<Cutoff>>,
    cap: usize,
    validation_rows: usize,
}

impl PrefixProgram {
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(in crate::local_primitives) fn fields(&self) -> &[(String, super::DType)] {
        &self.spec.fields
    }

    pub(in crate::local_primitives) fn start(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<StreamingPrefix<'static>> {
        Ok(StreamingPrefix {
            cap: self.cap,
            cutoff: self.cutoff.clone(),
            validation_rows: self.validation_rows,
            sort: Sort {
                spec: SharedRef::Shared(Arc::clone(&self.spec)),
                table: Arc::new(Table::new(context.memory())?),
            },
            positions: ReservedVec::new(context.memory())?,
            retained_buffer_bytes: 0,
        })
    }
}

pub(in crate::local_primitives) struct StreamingPrefix<'a> {
    cap: usize,
    validation_rows: usize,
    sort: Sort<'a>,
    cutoff: Option<Arc<Cutoff>>,
    positions: ReservedVec<usize>,
    retained_buffer_bytes: u64,
}

impl Spec {
    pub(in crate::local_primitives) fn permits_streaming_prefix(&self, cap: usize) -> bool {
        cap <= native_order::MAX_PREFIX
            && self.copy_policy == CopyPolicy::ValidateValues
            && self.unobserved_fields.is_empty()
    }
}

impl<'a> StreamingPrefix<'a> {
    pub(in crate::local_primitives) fn try_new(
        spec: &'a Spec,
        cap: Option<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let Some(cap) = cap.filter(|cap| spec.permits_streaming_prefix(*cap)) else {
            return Ok(None);
        };
        Ok(Some(Self {
            cap,
            validation_rows: usize::MAX,
            cutoff: None,
            sort: Sort::new(spec, context.memory())?,
            positions: ReservedVec::new(context.memory())?,
            retained_buffer_bytes: 0,
        }))
    }

    /// A held scan can lend a larger owner than a single validation page.
    /// Keep each page's payload/key error order and compact only at the end
    /// of that owner's lifetime. No page survives the source callback.
    pub(in crate::local_primitives) fn admit_scan_batch(
        &mut self,
        page_rows: usize,
        scan_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> usize {
        if page_rows >= scan_rows || self.cap * 4 >= page_rows {
            return page_rows;
        }
        // A speculative sizing reservation must not deny a smaller page.
        let Ok(cost) = crate::native_work_sizing::fields_cost(&self.sort.spec.fields, 2, context)
        else {
            return page_rows;
        };
        let bytes = cost
            .fixed_bytes
            .saturating_add(cost.bytes_per_unit.saturating_mul(scan_rows as u64));
        if !crate::local_primitives::native_capacity::has_headroom(context.memory(), bytes) {
            return page_rows;
        }
        self.validation_rows = page_rows;
        scan_rows
    }

    /// Key-only ranking returns a single bounded state per range. A
    /// carried string has no fixed size and needs an early handoff instead.
    pub(in crate::local_primitives) fn range_cost(
        &self,
        batch_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<u64>> {
        self.prefix_cost(batch_rows, false, context)
    }

    pub(in crate::local_primitives) fn retained_bytes(&self) -> u64 {
        self.retained_buffer_bytes
    }

    pub(in crate::local_primitives) fn prefix_cost(
        &self,
        batch_rows: usize,
        allow_variable_payload: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<u64>> {
        if self.cap == 0 || self.cap.saturating_mul(4) >= batch_rows {
            return Ok(None);
        }
        for (name, ty) in &self.sort.spec.fields {
            match ty {
                super::DType::Primitive(ptype, _) if ptype.is_int() => {}
                super::DType::Utf8(_) | super::DType::Binary(_)
                    if allow_variable_payload && !self.sort.spec.names.contains(name) => {}
                _ => return Ok(None),
            }
        }
        let cost = output::cost(&self.sort.spec.fields, context)?;
        // Local state owns at most 4*K pending rows. Compaction can construct
        // K replacements before releasing them. The coordinator needs the
        // same state during merge. Reader and task credit are separate.
        Ok(Some(
            cost.fixed_bytes.saturating_add(
                cost.bytes_per_unit
                    .saturating_mul(self.cap as u64)
                    .saturating_mul(5),
            ),
        ))
    }

    pub(in crate::local_primitives) fn share(
        &mut self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<PrefixProgram> {
        let spec = match &self.sort.spec {
            SharedRef::Borrowed(spec) => Arc::new((*spec).clone()),
            SharedRef::Shared(spec) => Arc::clone(spec),
        };
        self.sort.spec = SharedRef::Shared(Arc::clone(&spec));
        Ok(PrefixProgram {
            cutoff: Cutoff::bind(&spec, self.cap, context)?,
            spec,
            cap: self.cap,
            validation_rows: self.validation_rows,
        })
    }

    /// Keep source order when combining range winners. Equal keys retain
    /// their original order within each partial and across range boundaries.
    /// No discarded row can enter the global first K. An owned partial
    /// transfers its already validated keys without another lookup or copy.
    pub(in crate::local_primitives) fn merge_range(
        &mut self,
        partial: StreamingPrefix<'static>,
        handoff: Option<u64>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<CopyReport> {
        if self.cap != partial.cap
            || !matches!((&self.sort.spec, &partial.sort.spec),
            (SharedRef::Shared(a), SharedRef::Shared(b)) if Arc::ptr_eq(a, b))
        {
            return Err(failed("ordering range changed its bound prefix"));
        }
        let partial_table = Arc::try_unwrap(partial.sort.table)
            .map_err(|_| failed("ordering partial is still in use by a worker"))?;
        self.sort
            .build_table()?
            .append_owned(partial_table, None, context)?;
        let retained = self
            .retained_buffer_bytes
            .checked_add(partial.retained_buffer_bytes)
            .ok_or_else(|| failed("ordering range retained buffer byte count overflow"))?;
        // One set of genuine winners can exceed the estimate. Avoid also
        // keeping displaced wide payloads until the usual 4*K row cutoff.
        let pending = self.sort.table.rows();
        let (rows, buffer_bytes) = if pending > self.cap * 4
            || (pending > self.cap && handoff.is_some_and(|limit| retained > limit))
        {
            self.compact(context, None)?
        } else {
            self.retained_buffer_bytes = retained;
            (0, 0)
        };
        Ok(CopyReport {
            rows,
            buffer_bytes,
            retained_buffer_bytes: self.retained_buffer_bytes,
        })
    }

    /// A short page may be the only one in its range. Keep the ordinary
    /// payload-before-key error order even when another range has a bound.
    /// No source view or temporary positions can outlive this call.
    fn pending(
        &mut self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(usize, u64)> {
        let rows = array.len();
        let owned = if let Some(cutoff) = &self.cutoff
            && cutoff.admits_pending(rows, context)
        {
            native_payload::validate_selection(array, None, array.dtype(), context)?;
            let checked = self.sort.checked_batch(array.clone(), context)?;
            let kept = cutoff.pending(&checked, context)?;
            drop(checked);
            if kept.is_empty() {
                return Ok((0, 0));
            }
            let take = Take::bind(rows, kept.rows(), context)?;
            drop(kept);
            let (input, indices) = take.parts(array, context)?;
            native_payload::take_record(&input, indices, array.dtype(), context)?
        } else {
            native_payload::detach(array, context)?
        };
        let copied = owned.len();
        let bytes = owned.nbytes();
        self.sort.build(owned, context)?;
        if copied != 0 {
            self.retained_buffer_bytes = self
                .retained_buffer_bytes
                .checked_add(bytes)
                .ok_or_else(|| failed("ordering retained buffer byte count overflow"))?;
        }
        Ok((copied, bytes))
    }

    /// Validate the complete incoming payload before observing ordering keys,
    /// matching streaming detachment. Previous ties precede current ties even
    /// after compaction, so the existing stable ordinal comparator is sufficient.
    pub(in crate::local_primitives) fn build(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<CopyReport> {
        context.check_cancelled()?;
        let input_rows = array.len();
        let prior = self.sort.table.rows();
        let next_rows = prior
            .checked_add(input_rows)
            .ok_or_else(|| failed("streaming ordering row count overflow"))?;
        let (copied, buffer_bytes) = if next_rows <= self.cap * 4 {
            // Retain at most 4*K pending rows before the usual compaction.
            self.pending(&array, context)?
        } else {
            let spec = self.sort.spec.clone();
            let fields = &spec.fields;
            // Only compaction establishes K winners in one sorted batch.
            // A set of tiny owned inputs can have K rows in arbitrary order.
            let settled = self.cap != 0 && self.positions.values.len() == self.cap;
            // Only an exact record with checked values can cross validation
            // pages as a unit. Keep ordinary key checks and the same lifetime
            // for payloads. All other pages still fail in source order.
            let covered = input_rows > self.validation_rows
                && native_payload::prove_resident_record(&array, fields, context)?;
            #[cfg(all(test, debug_assertions))]
            if covered {
                crate::local_primitives::native_relational_observation::record(|counts| {
                    counts.sort_covered_batches += 1;
                    counts.sort_covered_pages += input_rows.div_ceil(self.validation_rows) as u64;
                });
            }
            let mut check_page = |page: ArrayRef| {
                if !covered {
                    native_payload::validate_record(&page, fields, context)?;
                }
                let batch = self.sort.checked_batch(page, context)?;
                if let Some(cutoff) = &self.cutoff
                    && cutoff.excludes(&batch, context)?
                {
                    return Ok(());
                }
                if settled && super::numeric::outside_prefix(&self.sort, &batch, context)? {
                    return Ok(());
                }
                self.sort.build_table()?.push(batch)?;
                Ok(())
            };
            if !covered && input_rows > self.validation_rows {
                LocalSelection::all(input_rows).for_each_batch(
                    &array,
                    fields,
                    self.validation_rows,
                    context,
                    &mut check_page,
                )?;
            } else {
                check_page(array)?;
            }
            if self.sort.table.rows() == prior {
                (0, 0)
            } else {
                self.compact(context, Some(prior))?
            }
        };
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.sort_streaming_prefix_rows_validated += input_rows as u64;
            counts.sort_streaming_prefix_batches += 1;
            counts.sort_streaming_prefix_rows_copied += copied as u64;
            counts.sort_streaming_prefix_buffer_bytes_copied += buffer_bytes;
            counts.sort_streaming_prefix_peak_buffer_bytes = counts
                .sort_streaming_prefix_peak_buffer_bytes
                .max(self.retained_buffer_bytes);
            counts.sort_streaming_prefix_peak_rows = counts
                .sort_streaming_prefix_peak_rows
                .max(self.sort.table.rows() as u64);
        });
        // Only independently copied prefix/pending buffers survive this callback.
        context.check_cancelled()?;
        Ok(CopyReport {
            rows: copied,
            buffer_bytes,
            retained_buffer_bytes: self.retained_buffer_bytes,
        })
    }

    fn compact(
        &mut self,
        context: &NativeExecutionContext<'_>,
        first_new: Option<usize>,
    ) -> Result<(usize, u64)> {
        self.sort
            .select_prefix_into(context, self.cap, &mut self.positions)?;
        if let (Some(cutoff), Some(first_new)) = (&self.cutoff, first_new) {
            cutoff.refine(
                &self.sort.table,
                &mut self.positions.values,
                first_new,
                context,
            )?;
        }
        let ordinals = &self.positions.values;
        // Payload and keys have already been validated, even for losers.
        // Drop the incoming owner before requesting the next batch.
        if let Some(bytes) = self.sort.build_table()?.retain_first_if_unchanged(ordinals) {
            self.retained_buffer_bytes = bytes;
            return Ok((0, 0));
        }
        let copied = ordinals.len();
        let retained = (copied != 0)
            .then(|| self.sort.gather_rows(Rows::Positions(ordinals), context))
            .transpose()?;
        let bytes = retained.as_ref().map_or(0, ArrayRef::nbytes);
        self.sort.table = Arc::new(Table::new(context.memory())?);
        self.retained_buffer_bytes = bytes;
        if let Some(retained) = retained {
            self.sort.build(retained, context)?;
        }
        Ok((copied, bytes))
    }

    pub(in crate::local_primitives) fn finish(
        mut self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if self.positions.values.is_empty() {
            return self
                .sort
                .finish_prefix(context, batch_rows, Some(self.cap), true, consume);
        }
        if batch_rows == 0 {
            return Err(failed("sort output batch rows must be positive"));
        }
        // A compaction leaves at most K rows in stable order. Tiny later
        // batches may still need comparison against that prefix. Finish in
        // the same K slots even when the final table contains fewer than 4*K.
        let rows = if self.sort.table.rows() == self.positions.values.len() {
            Rows::all(self.positions.values.len())
        } else {
            self.sort
                .select_prefix_into(context, self.cap, &mut self.positions)?;
            Rows::Positions(&self.positions.values)
        };
        output::finish(&self.sort, rows, batch_rows, context, consume)
    }
}

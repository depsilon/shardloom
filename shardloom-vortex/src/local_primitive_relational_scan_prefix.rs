//! One local prefix per independently readable range. The coordinator
//! accepts owned partials in input order through the shared range owner.

use super::super::{
    OrderingMetrics,
    join_aggregate::Probe,
    join_stage::{Execution, SealedProbe},
    native_relational_sort::{PrefixProgram, StreamingPrefix},
    source_path::Input,
};
use super::{
    ArrayRef, Metrics, NativeExecutionContext, Node, Operator, Ordered, PreparedVortexRelational,
    Result, ScanBatch, ScanPath,
};
use std::sync::Arc;

pub(in crate::local_primitives) struct Partial {
    sort: StreamingPrefix<'static>,
    metrics: OrderingMetrics,
}

impl Partial {
    pub(in crate::local_primitives::prepared_relational) fn begin(
        program: &PrefixProgram,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Ok(Self {
            sort: program.start(context)?,
            metrics: OrderingMetrics::default(),
        })
    }

    pub(in crate::local_primitives::prepared_relational) fn consume(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.metrics
            .build_ordering_prefix(&mut self.sort, array, context)
    }

    pub(in crate::local_primitives::prepared_relational) fn merge_into(
        self,
        sort: &mut StreamingPrefix<'_>,
        metrics: &OrderingMetrics,
        handoff: Option<u64>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        metrics.merge(&self.metrics)?;
        let copied = sort.merge_range(self.sort, handoff, context)?;
        metrics.record_prefix_copy(&copied)
    }
}

/// The probe owns its inputs until the next operator consumes the
/// matched page. Only the next operator's output crosses the channel.
/// An assembled result is no longer a borrowed resident source page.
struct Probed<O> {
    probe: Arc<Probe>,
    next: O,
}

impl<O> Probed<O> {
    fn new(probe: &Arc<Probe>, next: O) -> Self {
        Self {
            probe: Arc::clone(probe),
            next,
        }
    }
}

impl<B, O: Operator<B>> Operator<B> for Probed<O> {
    type State = O::State;

    fn begin(&self, context: &NativeExecutionContext<'_>) -> Result<Self::State> {
        self.next.begin(context)
    }

    fn seal(
        &self,
        state: Self::State,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<Self::State> {
        self.next.seal(state, context, batch_rows)
    }

    fn consume(
        &self,
        state: &mut Self::State,
        ScanBatch { array, .. }: ScanBatch,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        emit: &mut dyn FnMut(B) -> Result<()>,
    ) -> Result<()> {
        self.probe
            .consume_values(array, context, batch_rows, &mut |array| {
                self.next.consume(
                    state,
                    ScanBatch {
                        array,
                        resident: None,
                    },
                    context,
                    batch_rows,
                    emit,
                )
            })
    }
}

struct Ranking {
    program: PrefixProgram,
    // Payload bytes above the initial per-range estimate are sent directly
    // to the coordinator. Each retained allocation still needs live credit.
    handoff: Option<u64>,
}

impl Operator<Partial> for Ranking {
    type State = Partial;

    fn begin(&self, context: &NativeExecutionContext<'_>) -> Result<Partial> {
        Partial::begin(&self.program, context)
    }

    fn consume(
        &self,
        partial: &mut Partial,
        ScanBatch { array, .. }: ScanBatch,
        context: &NativeExecutionContext<'_>,
        _: usize,
        emit: &mut dyn FnMut(Partial) -> Result<()>,
    ) -> Result<()> {
        partial.consume(array, context)?;
        if self
            .handoff
            .is_some_and(|limit| partial.sort.retained_bytes() > limit)
        {
            let next = self.begin(context)?;
            emit(std::mem::replace(partial, next))?;
        }
        Ok(())
    }
}

pub(in crate::local_primitives::prepared_relational) fn try_prefix(
    prepared: &PreparedVortexRelational,
    input: &Node,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    batch_rows: usize,
    sort: &mut StreamingPrefix<'_>,
) -> Result<bool> {
    if context.cpu_lanes() <= 1 {
        return Ok(false);
    }
    let stage = Execution {
        prepared,
        context,
        metrics,
        batch_rows,
        parameter: None,
    };
    if let Some(chain) = ScanPath::build(prepared, input, &[]) {
        return try_ranges(&stage, &chain, None, sort);
    }

    let Some(SealedProbe {
        fact,
        filters,
        capture,
        execution,
    }) = stage.seal_probe(input, false)?
    else {
        return Ok(false);
    };
    let probe = Arc::new(execution);
    let input = Input::resolve(prepared, fact, &filters, capture.is_none());
    // From this point a second attempt would repeat an already consumed
    // build. Reuse the same indexes even on a captured or serial input.
    let parallel = if capture.is_none()
        && let Some(chain) = &input.scan
    {
        try_ranges(&stage, chain, Some(&probe), sort)?
    } else {
        false
    };
    let mut accept = |array| metrics.ordering.build_ordering_prefix(sort, array, context);
    if !parallel {
        let mut consume = |array| probe.consume_values(array, context, batch_rows, &mut accept);
        if let Some(captured) = capture {
            captured.run(metrics, context, &mut consume)?;
        } else {
            prepared.run_input(&input, context, metrics, batch_rows, None, &mut consume)?;
        }
    }
    probe.finish_values(context, batch_rows, &mut accept)?;
    Ok(true)
}

fn page_cost(
    chain: &ScanPath<'_, '_>,
    probe: Option<&Probe>,
    batch_rows: usize,
    context: &NativeExecutionContext<'_>,
) -> Option<u64> {
    // A reduction holds its scan page at the same time as the local
    // winners. Include validity and projection metadata even if the
    // provider's physical read estimate is smaller.
    let Ok(scan_cost) = crate::native_work_sizing::fields_cost(chain.fields, 2, context) else {
        return None;
    };
    let page = scan_cost.fixed_bytes.saturating_add(
        scan_cost
            .bytes_per_unit
            .saturating_mul(super::scan::SCAN_ROWS as u64),
    );
    // The scan and one output page from every active join can overlap.
    let extra = if let Some(probe) = probe {
        probe.page_cost(batch_rows, context)?
    } else {
        0
    };
    Some(page.saturating_add(extra))
}

fn try_ranges(
    stage: &Execution<'_, '_, '_>,
    chain: &ScanPath<'_, '_>,
    probe: Option<&Arc<Probe>>,
    sort: &mut StreamingPrefix<'_>,
) -> Result<bool> {
    let Execution {
        prepared,
        context,
        metrics,
        batch_rows,
        ..
    } = *stage;
    let prefix = if let Some(bytes) = sort.range_cost(batch_rows, context)? {
        Some((bytes, None))
    } else {
        sort.prefix_cost(batch_rows, true, context)?
            .map(|bytes| (bytes, Some(bytes)))
    };
    if prefix.is_none() && probe.is_none() {
        return Ok(false);
    }
    let Some(page) = page_cost(chain, probe.map(Arc::as_ref), batch_rows, context) else {
        return Ok(false);
    };
    let Some(mut admitted) =
        chain.admit_ranges(prepared, context, metrics, super::RangeSink::Blocking)?
    else {
        return Ok(false);
    };
    let Some((_, handoff)) = prefix.filter(|(bytes, handoff)| {
        let state = bytes.saturating_add(page);
        if handoff.is_some() {
            admitted.ranges.fit_yielding_reduction(state, context)
        } else {
            admitted.ranges.fit_reduction(state, context)
        }
    }) else {
        // Rich keys keep their original ordered comparison and error
        // order. The sealed chain can still probe on the reader lanes.
        let Some(probe) = probe else {
            return Ok(false);
        };
        if !admitted.ranges.fit_retained(0, page, context) {
            return Ok(false);
        }
        let mut build = |array| {
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|work| {
                work.sort_probe_ordered_batches += 1;
            });
            metrics.ordering.build_ordering_prefix(sort, array, context)
        };
        admitted.execute(
            chain,
            prepared,
            context,
            metrics,
            batch_rows,
            Probed::new(probe, Ordered),
            Some(&mut build),
            |(), _| Ok(()),
        )?;
        return Ok(true);
    };
    if handoff.is_none() {
        admitted.share_tail(prepared, context);
    }
    let ranking = Ranking {
        program: sort.share(context)?,
        handoff,
    };
    // The same caller receives both early and final partials in source
    // order. Only the bounded channel crosses a thread boundary.
    let sort = std::cell::RefCell::new(sort);
    let merge = |partial: Partial| {
        #[cfg(all(test, debug_assertions))]
        if probe.is_some() {
            crate::local_primitives::native_relational_observation::record(|work| {
                work.sort_probe_range_merges += 1;
            });
        }
        partial.merge_into(&mut sort.borrow_mut(), &metrics.ordering, handoff, context)
    };
    let mut publish = merge;
    let receiver: Option<&mut dyn FnMut(Partial) -> Result<()>> =
        handoff.map(|_| &mut publish as _);
    let finish = |partial, _: &mut super::Totals| merge(partial);
    if let Some(probe) = probe {
        admitted.execute(
            chain,
            prepared,
            context,
            metrics,
            batch_rows,
            Probed::new(probe, ranking),
            receiver,
            finish,
        )?;
    } else {
        admitted.execute(
            chain, prepared, context, metrics, batch_rows, ranking, receiver, finish,
        )?;
    }
    Ok(true)
}

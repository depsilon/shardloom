//! One local prefix per independently readable range. The coordinator
//! accepts owned partials in input order through the shared range owner.

use super::super::{
    OrderingMetrics,
    native_relational_sort::{PrefixProgram, StreamingPrefix},
};
use super::{
    ArrayRef, Metrics, NativeExecutionContext, Node, Operator, PreparedVortexRelational, Result,
    ScanBatch, ScanPath,
};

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
    let Some(chain) = ScanPath::build(prepared, input, &[]) else {
        return Ok(false);
    };
    let (bytes, handoff) = if let Some(bytes) = sort.range_cost(batch_rows, context)? {
        (bytes, None)
    } else if let Some(bytes) = sort.prefix_cost(batch_rows, true, context)? {
        (bytes, Some(bytes))
    } else {
        return Ok(false);
    };
    // A reduction holds its scan page at the same time as the local
    // winners. Include validity and projection metadata even if the
    // provider's physical read estimate is smaller.
    let Ok(scan_cost) = crate::native_work_sizing::fields_cost(chain.fields, 2, context) else {
        return Ok(false);
    };
    let page = scan_cost.fixed_bytes.saturating_add(
        scan_cost
            .bytes_per_unit
            .saturating_mul(super::scan::SCAN_ROWS as u64),
    );
    let Some(mut admitted) =
        chain.admit_ranges(prepared, context, metrics, super::RangeSink::Blocking)?
    else {
        return Ok(false);
    };
    let state = bytes.saturating_add(page);
    let fits = if handoff.is_some() {
        admitted.ranges.fit_yielding_reduction(state, context)
    } else {
        admitted.ranges.fit_reduction(state, context)
    };
    if !fits {
        return Ok(false);
    }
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
        partial.merge_into(&mut sort.borrow_mut(), &metrics.ordering, handoff, context)
    };
    let mut publish = merge;
    let receiver: Option<&mut dyn FnMut(Partial) -> Result<()>> =
        handoff.map(|_| &mut publish as _);
    admitted.execute(
        &chain,
        prepared,
        context,
        metrics,
        batch_rows,
        ranking,
        receiver,
        |partial, _| merge(partial),
    )?;
    Ok(true)
}

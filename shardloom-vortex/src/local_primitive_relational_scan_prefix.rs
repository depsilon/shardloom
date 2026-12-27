//! One local prefix per independently readable range. The coordinator
//! accepts owned partials in input order through the shared range owner.

use super::super::{
    OrderingMetrics,
    native_relational_sort::{PrefixProgram, StreamingPrefix},
};
use super::{
    ArrayRef, Metrics, NativeExecutionContext, Node, Operator, PreparedVortexRelational, Result,
    ScanPath,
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
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        metrics.merge(&self.metrics)?;
        let copied = sort.merge_range(self.sort, context)?;
        metrics.record_prefix_copy(&copied)
    }
}

impl Operator for PrefixProgram {
    type State = Partial;

    fn begin(&self, context: &NativeExecutionContext<'_>) -> Result<Partial> {
        Partial::begin(self, context)
    }

    fn consume(
        &self,
        partial: &mut Partial,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        _: usize,
        _: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        partial.consume(array, context)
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
    let Some(bytes) = sort.range_cost(batch_rows, context)? else {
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
    let Some(mut admitted) = chain.admit(prepared, context, metrics)? else {
        return Ok(false);
    };
    if !admitted
        .ranges
        .fit_reduction(bytes.saturating_add(page), context)
    {
        return Ok(false);
    }
    let program = sort.share();
    admitted.execute(
        &chain,
        prepared,
        context,
        metrics,
        batch_rows,
        program,
        None,
        |partial, _| partial.merge_into(sort, &metrics.ordering, context),
    )?;
    Ok(true)
}
